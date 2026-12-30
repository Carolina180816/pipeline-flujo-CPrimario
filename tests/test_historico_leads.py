"""Tests del histórico de leads: canal, método del DMK, lectura del DMK y validación."""

from datetime import date, datetime

import openpyxl
import pandas as pd
import polars as pl
import pytest

from historico_leads import (
    armar_base,
    asignar_canal,
    cargar_cascada,
    comparar,
    emparejar_programas,
    guardar_excel,
    leads_de_contactos,
    leads_de_conversion,
    leer_contactos,
    leer_dmk,
    leer_fecha,
    valor_unico_por,
)

ANTES_SEP_2023 = date(2023, 5, 10)
DESDE_SEP_2023 = date(2023, 10, 10)


@pytest.fixture(scope="module")
def cascada():
    return cargar_cascada()


@pytest.mark.parametrize(
    ("origen", "fecha", "esperado"),
    [
        ("FACEBOOK", ANTES_SEP_2023, "Facebook"),
        ("Leads Rezagados", ANTES_SEP_2023, "Facebook"),
        ("RRSS/FACEBOOK/MAESTRIAS", ANTES_SEP_2023, "Facebook"),
        # Cambio de sep-2023: este origen pasa de Orgánico RR-SS a Facebook.
        ("PROGRAMAS_GENERAL_ORGANICOS_RRSS", ANTES_SEP_2023, "Orgánico RR-SS"),
        ("PROGRAMAS_GENERAL_ORGANICOS_RRSS", DESDE_SEP_2023, "Facebook"),
        # RR-SS/FACEBOOK (con guion) es orgánico, no Facebook pauta.
        ("RR-SS/FACEBOOK", ANTES_SEP_2023, "Orgánico RR-SS"),
        ("FORMULARIO_LEAD_PAGINA_WEB_UMV", ANTES_SEP_2023, "Orgánico Página Web"),
        ("CHARLA_INGSOFTWARE", ANTES_SEP_2023, "Charlas"),
        ("CLEVER", ANTES_SEP_2023, "Clever"),
        ("ORGANICOSUMV", ANTES_SEP_2023, "Orgánico Uniminuto"),
        ("GENERAL/TIKTOK", ANTES_SEP_2023, "Tiktok"),
        ("338TC", ANTES_SEP_2023, "Orgánico Inbound"),
        ("EDUCACION_INCLUSIVA_GOOGLE", ANTES_SEP_2023, "Google"),
        # Nombre de programa a secas: Google, si coincide con un programa.
        ("ADMINISTRACION_EMPRESAS", ANTES_SEP_2023, "Google"),
    ],
)
def test_asignar_canal(cascada, origen, fecha, esperado):
    df = pl.DataFrame(
        {
            "origen": [origen],
            "campana": [""],
            "fecha": [fecha],
            "Programa": [ADM],
        }
    )
    assert asignar_canal(df, "origen", "campana", "fecha", cascada)[0] == esperado


ADM = "Administración de Empresas"


def _contactos(origenes, fechas, campanas=None, programas=None, ids=None):
    """ContactDetail mínimo con datos completos. fechas y campanas: una por fila o una para todas."""
    n = len(origenes)

    def por_fila(valor, defecto):
        return valor if isinstance(valor, list) else [defecto if valor is None else valor] * n

    return pl.DataFrame(
        {
            "Id": ids or [str(i) for i in range(n)],
            "ID de origen": origenes,
            "ID de campaña": por_fila(campanas, ""),
            "_fecha": por_fila(fechas, None),
            "Programa": por_fila(programas, ADM),
            "Numero_de_identidad": ["1"] * n,
            "Email": ["a@x.co"] * n,
            "Teléfono": ["300"] * n,
        }
    )


def test_inbound_solo_asesores(cascada):
    """Sin origen o con un código corto no cuenta como Inbound; nombre.apellido y 338TC sí."""
    dia = date(2023, 2, 10)
    contactos = _contactos(["", "YI748", "jenny.monroy", "338TC"], dia)
    canales = leads_de_contactos(contactos, dia, dia, cascada)["Canal"].to_list()
    assert canales == [
        "Inbound Vacio",
        "Inbound Vacio",
        "Orgánico Inbound",
        "Orgánico Inbound",
    ]


def test_facebook_un_lead_por_contacto_canal_y_mes(cascada):
    """
    Método del DMK: el contacto cuenta una vez por canal y mes, el día de su
    primera conversión del mes, aunque se haya creado antes.
    """
    conversiones = pl.DataFrame(
        {
            "contactId": ["A", "A", "A", "A", "B"],
            "_momento": [
                datetime(2023, 3, 10, 9),
                datetime(2023, 3, 3, 8),  # primera de marzo
                datetime(2023, 4, 2, 8),  # otro mes: cuenta otra vez
                datetime(2023, 3, 4, 8),  # mismo mes pero Google: cuenta aparte
                datetime(2023, 3, 5, 8),
            ],
            "sourceId": [
                "FACEBOOK",
                "FACEBOOK",
                "FACEBOOK",
                "ADMINISTRACION_EMPRESAS",
                "ADMINISTRACION_EMPRESAS",
            ],
            "Campaña": ["fb_adm", "fb_adm", "fb_adm", "g_adm", "g_adm"],
        }
    )
    contactos = pl.DataFrame(
        {
            "Id": ["A", "B"],
            "Programa": [ADM] * 2,
            "_fecha": [date(2022, 11, 1)] * 2,
        }
    )
    campanas = pl.DataFrame({"Campaña": ["fb_adm", "g_adm"], "Programa": [ADM] * 2})
    leads = leads_de_conversion(conversiones, contactos, campanas, date(2023, 3, 1), date(2023, 4, 30), cascada)
    obtenido = sorted(leads.select("Id", "Canal", "_dia_lead").rows())
    assert obtenido == [
        ("A", "Facebook", date(2023, 3, 3)),
        ("A", "Facebook", date(2023, 4, 2)),
        ("A", "Google", date(2023, 3, 4)),
        ("B", "Google", date(2023, 3, 5)),
    ]


def test_valor_unico_por_se_detiene_si_hay_dos_valores():
    contactos = pl.DataFrame({"_fecha": [date(2023, 2, 1)] * 2, "CH": ["2023-03-01", "2023-05-01"]})
    with pytest.raises(ValueError):
        valor_unico_por(contactos, "_fecha", "CH")


def test_leer_dmk(tmp_path):
    """Hoja mínima con la forma del DMK: tabla diaria por canal y un bloque por programa."""
    filas = [
        [
            None,
            None,
            " Total General",
            None,
            "Facebook Total",
            "Administración de empresas",
            None,
        ],
        [None, "2026-12-28", "FACEBOOK ", "GOOGLE ", "Meta ", "FB", "TOTAL "],
        [None, "2023-02-01 00:00:00", 10, 5, 1, 9, 8],
        [None, "2023-02-02 00:00:00", 12, 6, 1, 9, 7],
        [None, "Total Plataforma", 22, 11, 2, 18, 15],
    ]
    ruta = tmp_path / "dmk.xlsx"
    pd.DataFrame(filas).to_excel(ruta, sheet_name="Totalizado e integraciones Lead", header=False, index=False)

    por_canal, por_programa = leer_dmk(ruta)

    assert por_canal.sort("Canal", "Día").rows() == [
        (date(2023, 2, 1), "Facebook", 10),
        (date(2023, 2, 2), "Facebook", 12),
        (date(2023, 2, 1), "Google", 5),
        (date(2023, 2, 2), "Google", 6),
    ]
    assert por_programa["DMK"].to_list() == [8, 7]
    assert por_programa["Canal"].unique().to_list() == ["Facebook"]


def test_comparar_marca_el_estado():
    dmk = pl.DataFrame({"Canal": ["A", "B", "C"], "DMK": [100, 100, 100]})
    nuestro = pl.DataFrame({"Canal": ["A", "B", "C"], "Reconstruido": [100, 102, 150]})
    estados = comparar(dmk, nuestro, ["Canal"])["Estado"].to_list()
    assert estados == ["Exacto", "En tolerancia", "Revisar"]


def test_reglas_del_dmk_en_contact_detail(cascada):
    dia = date(2023, 4, 10)
    contactos = _contactos(
        [
            "OTROS-PROGRAMAS",
            "PROGRAMAS_GENERAL_ORGANICOS_RRSS",
            "PROGRAMAS_GENERAL_ORGANICOS_RRSS",
            "Validación_FB_10_Abril_2023",
        ],
        dia,
        programas=[ADM, "No existe codigo", None, "Otro Programa"],
    )
    canales = leads_de_contactos(contactos, dia, dia, cascada)["Canal"].to_list()
    # sin programa no cuenta, pero el rezagado de Facebook sí
    assert canales == ["Orgánico RR-SS", "Sin Clasificar", "Sin Clasificar", "Facebook"]


def test_leer_contactos_quita_repetidos_pero_no_las_filas_sin_id(tmp_path):
    """Un Id repetido queda una vez (la última); las filas sin Id no se juntan en una sola."""
    viejo, nuevo = tmp_path / "2022.xlsx", tmp_path / "2023.xlsx"
    pd.DataFrame({"Id": ["1", None], "Etapa": ["vieja", "a"], "Fecha de creación": ["2022-12-31"] * 2}).to_excel(
        viejo, index=False
    )
    pd.DataFrame(
        {"Id": ["1", None, None], "Etapa": ["nueva", "b", "c"], "Fecha de creación": ["2023-01-01"] * 3}
    ).to_excel(nuevo, index=False)
    contactos = leer_contactos([viejo, nuevo])
    assert contactos.filter(pl.col("Id") == "1")["Etapa"].to_list() == ["nueva"]
    assert sorted(contactos.filter(pl.col("Id").is_null())["Etapa"]) == ["a", "b", "c"]


def test_leer_fecha_con_formatos_mezclados():
    """Las fechas sin hora al principio no deben dejar vacías las que traen hora."""
    df = pl.DataFrame({"f": ["2023-02-03", "2023-12-07 23:58:07", "2023-12-07 23:58:07.250", None]})
    fechas = df.select(leer_fecha("f"))["f"].to_list()
    assert fechas[:3] == [
        datetime(2023, 2, 3),
        datetime(2023, 12, 7, 23, 58, 7),
        datetime(2023, 12, 7, 23, 58, 7, 250000),
    ]
    assert fechas[3] is None


def test_antes_del_7_de_febrero_solo_contactos_nuevos(cascada):
    conversiones = pl.DataFrame(
        {
            "contactId": ["VIEJO", "NUEVO"],
            "_momento": [datetime(2023, 1, 10, 8), datetime(2023, 1, 10, 9)],
            "sourceId": ["FACEBOOK", "FACEBOOK"],
            "Campaña": ["fb", "fb"],
        }
    )
    contactos = pl.DataFrame(
        {
            "Id": ["VIEJO", "NUEVO"],
            "Programa": [ADM] * 2,
            "_fecha": [date(2022, 12, 20), date(2023, 1, 5)],
        }
    )
    campanas = pl.DataFrame({"Campaña": ["fb"], "Programa": [ADM]})
    leads = leads_de_conversion(conversiones, contactos, campanas, date(2023, 1, 1), date(2023, 1, 31), cascada)
    assert leads["Id"].to_list() == ["NUEVO"]


def test_desde_septiembre_facebook_y_google_salen_de_los_contactos(cascada):
    # Agosto: Facebook sale de las conversiones. Septiembre: las conversiones ya
    # no cuentan; Facebook y Google salen de los contactos creados ese día, con
    # su programa, y sin programa válido no cuentan.
    conversiones = pl.DataFrame(
        {
            "contactId": ["VIEJO", "VIEJO"],
            "_momento": [datetime(2023, 8, 10, 8), datetime(2023, 9, 10, 8)],
            "sourceId": ["FACEBOOK", "FACEBOOK"],
            "Campaña": ["fb", "fb"],
        }
    )
    campanas = pl.DataFrame({"Campaña": ["fb"], "Programa": [ADM]})
    contactos_conv = pl.DataFrame({"Id": ["VIEJO"], "Programa": [ADM], "_fecha": [date(2023, 3, 1)]})
    leads = leads_de_conversion(conversiones, contactos_conv, campanas, date(2023, 8, 1), date(2023, 9, 30), cascada)
    assert leads["_dia_lead"].to_list() == [date(2023, 8, 10)]

    sep = date(2023, 9, 10)
    contactos = _contactos(
        ["FACEBOOK", "GOOGLE", "GOOGLE", "FACEBOOK"],
        [sep, sep, sep, date(2023, 8, 10)],
        campanas=["fb", "g", "g", "fb"],
        programas=["Maestría en Educación", "Ingeniería de Sistemas", "Otro Programa", "Maestría en Educación"],
    )
    salida = leads_de_contactos(contactos, date(2023, 8, 1), date(2023, 9, 30), cascada)
    contados = salida.filter(~pl.col("Canal").is_in(["Sin Clasificar"]))
    assert sorted(zip(contados["Canal"].to_list(), contados["Programa"].to_list())) == [
        ("Facebook", "Maestría en Educación"),
        ("Google", "Ingeniería de Sistemas"),
    ]


def test_desde_noviembre_solo_contactos_con_datos_completos(cascada):
    octubre, noviembre = date(2023, 10, 10), date(2023, 11, 10)
    contactos = _contactos(["338TC"] * 3, [octubre, noviembre, noviembre])
    contactos = contactos.with_columns(pl.Series("Numero_de_identidad", ["", "", "123"]))
    salida = leads_de_contactos(contactos, octubre, noviembre, cascada)
    assert salida["_fecha"].to_list() == [octubre, noviembre]


def test_programa_por_contacto_solo_para_los_de_la_lista(cascada):
    """Sin programa válido no cuenta, salvo los contactos que el DMK sí contó."""
    dia = date(2023, 10, 10)
    contactos = _contactos(["RR-SS/FACEBOOK"] * 2, dia, programas="FALSE", ids=["914674", "1"])
    leads = leads_de_contactos(contactos, dia, dia, cascada)
    assert leads.select("Id", "Canal", "Programa").rows() == [
        ("914674", "Orgánico RR-SS", "Ingeniería de Sistemas"),
        ("1", "Sin Clasificar", "FALSE"),
    ]


def test_feria_virtual_cuenta_en_google_desde_septiembre(cascada):
    julio, septiembre = date(2023, 7, 10), date(2023, 9, 10)
    contactos = _contactos(["ADMINISTRACION_EMPRESAS_EXPO"] * 2, [julio, septiembre], campanas="Feria_virtual")
    salida = leads_de_contactos(contactos, julio, septiembre, cascada).sort("_fecha")
    assert salida["Canal"].to_list() == ["Orgánico Página Web", "Google"]


def test_campana_de_charla_cuenta_en_charlas_desde_septiembre(cascada):
    marzo, octubre = date(2023, 3, 10), date(2023, 10, 10)
    contactos = _contactos(
        ["LIDERAZGO-PARA-EL-EXITO-DE-LAS-INSTITUCIONES-DE-SALUD"] * 2, [marzo, octubre], campanas="Charla_2022"
    )
    salida = leads_de_contactos(contactos, marzo, octubre, cascada).sort("_fecha")
    assert salida["Canal"].to_list()[1] == "Charlas"
    assert salida["Canal"].to_list()[0] != "Charlas"


def test_ebooks_dejan_de_contar_desde_septiembre(cascada):
    octubre = date(2023, 10, 10)
    contactos = _contactos(["EBOOK-BIENESTAR", "GOOGLE"], octubre, campanas=["Centro_de_Contenidos", "g"])
    salida = leads_de_contactos(contactos, octubre, octubre, cascada)
    assert sorted(salida["Canal"].to_list()) == ["Google", "Sin Clasificar"]


def test_mismo_mes_de_anos_distintos_cuenta_dos_veces(cascada):
    conversiones = pl.DataFrame(
        {
            "contactId": ["A", "A"],
            "_momento": [datetime(2022, 7, 10, 8), datetime(2023, 7, 10, 8)],
            "sourceId": ["GOOGLE", "GOOGLE"],
            "Campaña": ["fb", "fb"],
        }
    )
    contactos = pl.DataFrame(
        {
            "Id": ["A"],
            "Programa": [ADM],
            "_fecha": [date(2022, 7, 1)],
        }
    )
    campanas = pl.DataFrame({"Campaña": ["fb"], "Programa": [ADM]})
    leads = leads_de_conversion(conversiones, contactos, campanas, date(2022, 1, 1), date(2023, 12, 31), cascada)
    assert leads.height == 2


def test_canal_segun_dmk(cascada):
    """RR-SS/FACEBOOK cuenta como Facebook y Discovery como Google, como en el DMK de 2023."""
    conversiones = pl.DataFrame(
        {
            "contactId": ["A", "B"],
            "_momento": [datetime(2023, 8, 2, 8), datetime(2023, 8, 2, 9)],
            "sourceId": ["RR-SS/FACEBOOK", "ESP_PSICOSOCIAL_DISCOVERY"],
            "Campaña": ["Leads_organicos_RRSS", "Leads_Google_Esp_Gestion_Psicosocial"],
        }
    )
    contactos = pl.DataFrame(
        {
            "Id": ["A", "B"],
            "Programa": [ADM] * 2,
            "_fecha": [date(2023, 8, 2)] * 2,
        }
    )
    campanas = pl.DataFrame({"Campaña": ["x"], "Programa": [ADM]})
    leads = leads_de_conversion(conversiones, contactos, campanas, date(2023, 8, 1), date(2023, 8, 31), cascada)
    assert sorted(leads.select("Id", "Canal").rows()) == [
        ("A", "Facebook"),
        ("B", "Google"),
    ]


def test_emparejar_programas_con_errores_del_dmk():
    nuestros = ["MAESTRIA EN ADMINISTRACION DE EMPRESAS", "MAESTRIA EN EDUCACION", "INGENIERIA DE SOFTWARE"]
    parejas = emparejar_programas(
        ["MAESTRIA EN ADMINSITRACION DE EMPRESAS", "NIVEL DE FORMACION MAESTRIAS EN EDUCACION", "OTRA COSA"],
        nuestros,
    )
    assert parejas == {
        "MAESTRIA EN ADMINSITRACION DE EMPRESAS": "MAESTRIA EN ADMINISTRACION DE EMPRESAS",
        "NIVEL DE FORMACION MAESTRIAS EN EDUCACION": "MAESTRIA EN EDUCACION",
        "OTRA COSA": "OTRA COSA",
    }


def _contactos_para_base():
    """Dos contactos con datos propios distintos a los de su lead, para ver qué gana."""
    return pl.DataFrame(
        {
            "Id": ["A", "B", "C"],
            "Email": ["a@x.co", "b@x.co", "c@x.co"],
            "Teléfono": ["3001", "3002", "3003"],
            "Numero_de_identidad": ["1", "2", "3"],
            "Fecha de creación": ["2022-11-01 10:00:00", "2023-03-07 11:30:00", "2023-03-08 09:00:00"],
            "Fecha de última conversión": [None, None, None],
            "ID de campaña": ["campana_del_contacto", "", ""],
            "ID de origen": ["ORIGEN_DEL_CONTACTO", "338TC", "FORMULARIO_LEAD_PAGINA_WEB_UMV"],
            "Programa": [ADM] * 3,
            "Nivel Academico": ["Pregrado"] * 3,
            "CH": ["CH 1", "CH 2", "CH 2"],
            "Dia": [None, None, None],
            "Mes": [None, None, None],
            "Año": [None, None, None],
            "Canal Seguimiento": ["viejo", "viejo", "viejo"],
            "Canal": ["viejo", "viejo", "viejo"],
            "_fecha": [date(2022, 11, 1), date(2023, 3, 7), date(2023, 3, 8)],
        }
    )


def _conversiones_para_base():
    return pl.DataFrame(
        {
            "contactId": ["A", "A"],
            "_momento": [datetime(2023, 3, 3, 8, 15), datetime(2023, 3, 20, 9)],
            "sourceId": ["FACEBOOK", "FACEBOOK"],
            "Campaña": ["fb_adm", "fb_adm"],
        }
    )


CAMPANAS_PARA_BASE = pl.DataFrame({"Campaña": ["fb_adm"], "Programa": [ADM]})


def test_lead_de_conversion_lleva_fecha_campana_y_origen_de_la_conversion(cascada):
    """
    Como en los Excel de seguimiento del equipo: en Facebook y Google la fila
    lleva la fecha, la campaña y el origen de la conversión, no los del contacto.
    Consolidado Leads ubica el lead por "Fecha de creación".
    """
    leads = leads_de_conversion(
        _conversiones_para_base(),
        _contactos_para_base(),
        CAMPANAS_PARA_BASE,
        date(2023, 3, 1),
        date(2023, 3, 31),
        cascada,
    )
    fila = leads.select("Id", "Fecha de creación", "ID de campaña", "ID de origen").row(0)
    assert leads.height == 1
    assert fila == ("A", "2023-03-03 08:15:00", "fb_adm", "FACEBOOK")


def test_base_con_fechas_y_canal_seguimiento_del_equipo(cascada):
    """Dia/Mes/Año salen de Fecha de creación y Canal Seguimiento sigue la regla del Silver."""
    base = armar_base(
        _conversiones_para_base(),
        _contactos_para_base(),
        None,
        CAMPANAS_PARA_BASE,
        date(2023, 3, 1),
        date(2023, 3, 31),
        cascada,
    )
    fc = pl.col("Fecha de creación")
    assert base.filter(fc.is_null()).height == 0
    assert base.filter(fc.dt.day() != pl.col("Dia")).height == 0
    assert base.filter(fc.dt.year() != pl.col("Año")).height == 0
    assert base.filter(pl.col("Mes") != "Marzo").height == 0
    obtenido = sorted(base.select("Id", "Canal", "Canal Seguimiento").rows())
    assert obtenido == [
        ("A", "Facebook", "Facebook"),
        ("B", "Orgánico Inbound", "Organico Inbound"),
        ("C", "Orgánico Página Web", "Orgánico Página Web"),
    ]


def test_base_sale_igual_aunque_cambie_el_orden_de_entrada(cascada):
    """Dos ejecuciones dan el mismo archivo: la salida va ordenada."""
    argumentos = (None, CAMPANAS_PARA_BASE, date(2023, 3, 1), date(2023, 3, 31), cascada)
    una = armar_base(_conversiones_para_base(), _contactos_para_base(), *argumentos)
    otra = armar_base(_conversiones_para_base().reverse(), _contactos_para_base().reverse(), *argumentos)
    assert una.equals(otra)


def test_excel_de_salida_con_fecha_sin_hora_y_encabezado_fijo(tmp_path):
    ruta = tmp_path / "resumen.xlsx"
    guardar_excel({"Resumen": pl.DataFrame({"Día": [date(2023, 3, 1)], "Canal": ["Facebook"], "Leads": [5]})}, ruta)
    hoja = openpyxl.load_workbook(ruta)["Resumen"]
    assert hoja.freeze_panes == "A2"
    assert hoja.auto_filter.ref == "A1:C2"
    assert hoja["A2"].number_format == "DD/MM/YYYY"
    assert hoja["A1"].font.bold
