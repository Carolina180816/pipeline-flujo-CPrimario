"""
Reconstrucción del histórico de leads (proyecto OneData).

Arma la base de leads de un periodo viejo con las MISMAS columnas y tipos del
Historico_Leads (esquema en vendor/Bronze/contact_details_bronze.py), para que
Caro la pueda unir al histórico sin romper el join. Si se le pasan los DMK del
periodo, compara el conteo contra ellos y deja el detalle de cada diferencia.

Reglas: las de Caro ("Reglas_Negocio_Leads", Anexo B), ajustadas a como se
contaba de verdad en el DMK y validadas contra los 12 DMK de 2023. Cada regla
está explicada junto a su constante, más abajo. En resumen:
  - Hasta agosto de 2023, Facebook y Google salen del ConversionDetail: un
    contacto que convirtió por ese canal en el mes, una vez, el día de su
    primera conversión del mes.
  - Desde septiembre de 2023 todos los canales salen del ContactDetail
    (contactos creados ese día), y desde noviembre solo con datos completos.
  - Clever sale de su base externa (Clever.xlsx). Referidos solo existe como
    conteo por día y programa (Referidos.xlsx): va al resumen, no a la base.
  - No cuentan los contactos sin ID de origen, sin programa, ni el Inbound que
    no creó un asesor (nombre.apellido) o la línea 338TC.

El canal NO se calcula con reglas propias: se usa la misma cascada del
pipeline unificado (vendor/Silver/contact_details_silver.py, expr_canal), para
que el histórico y lo actual se clasifiquen con el mismo criterio.

En la base, Dia / Mes / Año y CH (cohorte) van por la fecha en que cuenta el
lead (la conversión para Facebook y Google, la creación para el resto).
"Fecha de creación" es la fecha del lead, como en los Excel de seguimiento
del equipo (Dia siempre es el día de esa fecha y Consolidado Leads fecha por
ella): en Facebook y Google, la fecha y hora de la conversión; en el resto, la
creación del contacto. "Canal Seguimiento" sigue la regla del Silver (el Canal,
con "Organico Inbound" sin tilde). En Facebook y Google el programa es el de la
campaña, y el nivel académico sale del programa.
Ojo: el Id no es único. Un contacto puede ser lead en varios meses, o en
Facebook y Google el mismo mes, igual que en el DMK. También dos veces en
Facebook el mismo mes, si convirtió y además vino en una carga de rezagados.

Uso:
    python historico_leads.py \
        --contact ContactDetails_2022.xlsx ContactDetails_2023.xlsx \
        --conversion "ConversionsDatails Acumulado 2023.xlsx" \
        --clever Clever.xlsx --referidos Referidos.xlsx \
        --dmk "01 - Seguimiento DMK_Enero 2023.xlsx" ... \
        --desde 2023-01-01 --hasta 2023-12-31

Salida (fuera de Git, va a SharePoint):
    leads_<desde>_<hasta>.parquet      base de leads, esquema del Historico_Leads
    resumen_<desde>_<hasta>.xlsx       conteo por día, canal y programa
    validacion_<desde>_<hasta>.xlsx    comparación contra el DMK (si hay --dmk)
"""

import argparse
import difflib
import sys
import types
from datetime import date, time
from pathlib import Path

import pandas as pd
import polars as pl
from openpyxl.styles import Alignment, Border, Font, Side
from openpyxl.utils import get_column_letter

RAIZ = Path(__file__).resolve().parent
CANALES_DESDE_CONVERSION = ["Facebook", "Google"]

# Canales que el conteo oficial excluye ("Consolidado Leads.py", EXCLUIR_CANALES)
# más "Otros", que es lo que la cascada devuelve cuando ninguna regla aplica.
CANALES_QUE_NO_CUENTAN = [
    "Otros",
    "Sin Clasificar",
    "prueba",
    "Inbound Vacio",
    "Verificar",
]

# Cargas manuales de leads de Facebook que llegaban tarde ("Validación FB ...",
# "Leads Rezagados ..."). Entran por el ContactDetail y el DMK las sumaba a
# Facebook el día de la carga (en jul y ago Dana las marcó "Validación FB").
ORIGEN_REZAGADOS_FB = r"(?i)validaci|rezagad"

# Hasta el 6 de febrero de 2023 el DMK contaba en Facebook y Google solo los
# contactos nuevos (contactIsNew = Sí). El acumulado no trae esa columna; lo más
# cercano es que el contacto se haya creado en el mismo mes del lead. Desde el
# 7 de febrero se cuenta cada contacto del mes (en los datos diarios del DMK el
# cambio se ve ese día).
SOLO_CONTACTOS_NUEVOS_HASTA = date(2023, 2, 6)
# Desde septiembre de 2023 el DMK cuenta Facebook y Google como los demás
# canales: contactos creados ese día, con el programa del contacto y sin
# programas inválidos (Otro Programa, FALSE). Los que vuelven a convertir van
# aparte en el DMK ("RECONSULTANTES") y no suman. Comprobado día por día contra
# la hoja Contact Detail de los DMK de septiembre a diciembre.
LEADS_POR_CONTACTO_DESDE = date(2023, 9, 1)
# Desde noviembre de 2023 el DMK cuenta solo contactos con datos completos
# (documento, email y teléfono), en todos los canales que salen del
# ContactDetail. Es la marca "Datos completos/incompletos" de la hoja de Dana.
SOLO_COMPLETOS_DESDE = date(2023, 11, 1)
CAMPOS_DATOS_COMPLETOS = ["Numero_de_identidad", "Email", "Teléfono"]
# Con el método nuevo (desde septiembre de 2023) el DMK cuenta en Google los
# contactos de la feria virtual que la cascada deja en Página Web (orígenes
# *_EXPO); antes el DMK los dejaba en Página Web.
CAMPANA_FERIA_VIRTUAL = "Feria_virtual"
# Con el método nuevo, los contactos de campañas de charla ("Charla_2022") que la
# cascada no reconoce (el origen es el nombre de cada charla) cuentan en Charlas.
CAMPANA_CHARLAS = r"(?i)^charla"
# Con el método nuevo los ebooks (Centro de Contenidos) ya no cuentan; antes
# del 1 de septiembre de 2023 iban en Google (ver CANAL_SEGUN_DMK_CONTACTOS).
ORIGEN_EBOOK = r"(?i)^EBOOK"

# El DMK no contaba los leads del ContactDetail sin programa: Dana los marcaba
# "Sin Clasificar". Con esto Inbound, Página Web, RR-SS, Uniminuto y Charlas
# dan exacto al DMK en jul y ago 2023.
# En el acumulado ese programa vacío aparece como "false".
PROGRAMAS_SIN_CLASIFICAR = ["", "FALSE", "OTRO PROGRAMA", "NO EXISTE CODIGO"]

# Contactos que llegan sin programa válido en el ContactDetail y que el DMK sí
# contó, con este programa (Id del contacto -> programa). Son dos de Orgánico
# RR-SS del 10 de octubre de 2023; con ellos ese canal da exacto en octubre.
PROGRAMA_POR_CONTACTO = {
    "914674": "Ingeniería de Sistemas",
    "915130": "Ingeniería Industrial",
}

# Orígenes de conversiones que el DMK contaba en un canal distinto al de la
# cascada. Validado con la columna CANAL de las bases de jul y ago 2023. En el
# ContactDetail no aplica: ahí Dana dejaba RR-SS/FACEBOOK en Orgánico RR-SS.
CANAL_SEGUN_DMK = {
    "RR-SS/FACEBOOK": "Facebook",  # la cascada lo deja en Orgánico RR-SS
    "DISCOVERY": "Google",  # campañas Google Discovery; la cascada las deja en Otros
    "^EBOOK": "Google",  # la cascada los deja en Orgánico RR-SS
}

# Lo mismo para el ContactDetail (columna CANAL de Dana, jul y ago 2023). Los
# que quedan en Google salen del conteo, porque Google se cuenta en conversiones.
CANAL_SEGUN_DMK_CONTACTOS = {
    "LEAD_FORMULARIO_BLOG_UMV": "Orgánico RR-SS",  # la cascada lo deja en Página Web
    "^EBOOK": "Google",
    "CONTACTANOS-EXPO": "Sin Clasificar",
}

# En 2023 el DMK solo contaba como Inbound a los leads creados por un asesor
# (usuario nombre.apellido) o por la línea 338TC. Los códigos cortos que la
# cascada también toma como asesor (YI748, h5433...) no se contaban.
ORIGEN_INBOUND_VALIDO = r"338TC|^[A-Za-z]+\.[A-Za-z]+"

# Tipos del Historico_Leads. Lo que no está aquí queda como texto.
# Canal Seguimiento = Canal, con las mismas excepciones del Silver
# (vendor/Silver/contact_details_silver.py, CANAL_SEGUIMIENTO).
CANAL_SEGUIMIENTO = {"Orgánico Inbound": "Organico Inbound"}

TIPOS_HISTORICO = {
    "Fecha de última conversión": pl.Date,
    "Fecha de creación": pl.Datetime("us"),
    "Dia": pl.Int64,
    "Año": pl.Int64,
}

MESES = [
    "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio",
    "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre",
]  # fmt: skip

# Columnas de la tabla diaria del DMK (hoja "Totalizado e integraciones Lead"),
# por cómo empieza el encabezado ("ORGANICO PAGINA WEB/SUGAR" en 2023).
CANALES_DMK = {
    "FACEBOOK": "Facebook",
    "GOOGLE": "Google",
    "TIKTOK": "Tiktok",
    "PORTALES VERTICALES": "Clever",
    "ORGANICO RRSS": "Orgánico RR-SS",
    "ORGANICO UNIMINUTO": "Orgánico Uniminuto",
    "ORGANICO INBOUND": "Orgánico Inbound",
    "ORGANICO PAGINA WEB": "Orgánico Página Web",
    "REFERIDOS": "Referidos",
    "CHARLAS": "Charlas",
    "ORGANICO MK DIRECTO": "Orgánico MK Directo",
}
# Bloques por programa de la misma hoja: palabra del encabezado del bloque ->
# (canal, columna que trae el total del programa). Página Web no se valida por
# programa: en 2023 salía de SugarCRM y los nombres vienen abreviados.
BLOQUES_DMK = {
    "FACEBOOK": ("Facebook", "TOTAL"),
    "GOOGLE": ("Google", "TOTAL"),
    "CLEVER": ("Clever", "VALIDACION TOTAL"),
}
TOLERANCIA = 0.03

# Valores de "Programa" en el ContactDetail que no son un programa.
PROGRAMAS_NO_VALIDOS = ["OTRO PROGRAMA", "FALSE"]
# Palabras que se ignoran al emparejar nombres de programa del DMK con los
# nuestros ("Especialización Comunicación Digital" = "... en Comunicación Digital").
PALABRAS_VACIAS = {"EN", "DE", "LA", "LAS", "DEL", "LOS", "EL", "Y", "E"}


# ---------------------------------------------------------------- reglas


def cargar_cascada():
    """
    Importa la cascada de canal del pipeline unificado.

    Ese módulo importa la configuración de AWS al cargarse y se detiene si no
    hay credenciales. Aquí no se usa S3 (solo funciones de reglas), así que se
    le entrega una configuración vacía en lugar de credenciales.
    """
    sys.path.insert(0, str(RAIZ / "vendor"))
    sys.path.insert(0, str(RAIZ / "vendor" / "Silver"))
    aws_vacio = types.ModuleType("Common.aws_config")
    aws_vacio.GUARDAR_LOCAL = False
    aws_vacio.HACER_BACKUP = False
    aws_vacio.RUTA_LOCAL_BASE = ""
    aws_vacio.S3_BUCKET = ""
    aws_vacio.cliente_s3 = lambda *_: None
    aws_vacio.ruta_local = lambda *_: ""
    aws_vacio.s3_key_exists = lambda *_: False
    sys.modules["Common.aws_config"] = aws_vacio
    import contact_details_silver as cascada

    return cascada


def asignar_canal(df: pl.DataFrame, col_origen: str, col_campana: str, col_fecha: str, cascada) -> pl.Series:
    """Canal de cada fila con la cascada del pipeline unificado."""
    aux = df.select(
        cascada._norm(col_origen).alias("_idn"),
        cascada._norm(col_campana).alias("_camp"),
        pl.col(col_fecha).alias("_f"),
        cascada.clave_programa(col_origen).alias("_idn_prog"),
        pl.lit(False).alias("_blog"),
    )
    # Regla de Google "Nombre Programa a secas": se compara contra los
    # programas estandarizados de los contactos (en el pipeline salen de
    # Dim_Programas en S3, que aquí no se usa).
    programas = df.select(cascada.clave_programa("Programa").alias("k"))["k"].unique().to_list()
    google_keys = cascada.keys_de_programa(aux["_idn_prog"].unique().to_list(), programas)
    return aux.select(cascada.expr_canal(google_keys).alias("Canal"))["Canal"]


# Formatos en que vienen las fechas en los Excel de InConcert, Clever y Referidos.
FORMATOS_FECHA = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"]


def leer_fecha(columna: str) -> pl.Expr:
    """
    Texto -> fecha y hora con formatos fijos. No se deja que polars adivine el
    formato: si las primeras filas traen solo fecha, adivina mal y deja vacías
    las que traen fecha y hora.
    """
    texto = pl.col(columna).cast(pl.Utf8).str.strip_chars()
    return pl.coalesce(texto.str.to_datetime(formato, strict=False) for formato in FORMATOS_FECHA)


def ajustar_canal_dmk(canal: pl.Expr, origen: str, reglas: dict[str, str]) -> pl.Expr:
    """Cambia el canal de la cascada con las reglas origen (regex) -> canal."""
    texto = pl.col(origen).cast(pl.Utf8).fill_null("").str.to_uppercase()
    for patron, nuevo in reglas.items():
        canal = pl.when(texto.str.contains(patron)).then(pl.lit(nuevo)).otherwise(canal)
    return canal


def normalizar(texto: pl.Expr) -> pl.Expr:
    """Mayúsculas, sin tildes ni espacios de sobra: para comparar nombres."""
    return (
        texto.cast(pl.Utf8)
        .fill_null("")
        .str.to_uppercase()
        .str.normalize("NFKD")
        .str.replace_all(r"[\u0300-\u036f]", "")
        .str.replace_all(r"RR-SS", "RRSS")
        .str.replace_all(r"\s+", " ")
        .str.strip_chars()
    )


# ---------------------------------------------------------------- fuentes


def leer_contactos(rutas: list[Path]) -> pl.DataFrame:
    """
    ContactDetail de uno o varios años. Los años anteriores al periodo sirven
    para completar los datos de contactos viejos que convirtieron en el periodo.
    Los repetidos se quitan por Id; las filas sin Id se dejan todas, porque no se
    puede saber si son la misma persona.
    """
    partes = [pl.read_excel(r, sheet_id=1, infer_schema_length=0) for r in rutas]
    contactos = pl.concat(partes, how="diagonal_relaxed")
    sin_id = contactos.filter(pl.col("Id").is_null())
    contactos = pl.concat([contactos.filter(pl.col("Id").is_not_null()).unique("Id", keep="last"), sin_id])
    return contactos.with_columns(leer_fecha("Fecha de creación").dt.date().alias("_fecha"))


def leer_conversiones(ruta: Path) -> pl.DataFrame:
    conversiones = pl.read_excel(ruta, sheet_id=1, infer_schema_length=0)
    return conversiones.with_columns(leer_fecha("conversionDate").alias("_momento"))


def leer_clever(ruta: Path, desde: date, hasta: date) -> pl.DataFrame:
    """
    Leads de Clever de la base externa, llevados a las columnas del
    ContactDetail. No traen Id de InConcert: esa columna queda vacía.
    """
    clever = pl.read_excel(ruta, sheet_name="Leads Clever", infer_schema_length=0)
    fecha = leer_fecha("Fecha")
    hora = leer_fecha("Hora").dt.time().fill_null(time(0))
    return (
        clever.with_columns(fecha.dt.combine(hora).alias("_momento"))
        .filter(pl.col("_momento").dt.date().is_between(desde, hasta))
        .with_columns(
            pl.col("_momento").dt.strftime("%Y-%m-%d %H:%M:%S").alias("Fecha de creación"),
            pl.col("Celular").alias("Teléfono"),
        )
    )


def leer_referidos(ruta: Path, desde: date, hasta: date) -> pl.DataFrame:
    """Conteo de referidos por día y programa, con las columnas del resumen."""
    referidos = pl.read_excel(ruta, sheet_name="Leads Referidos", infer_schema_length=0)
    return referidos.select(
        leer_fecha("Fecha").dt.date().alias("Día"),
        pl.lit("Referidos").alias("Canal"),
        "Programa",
        pl.col("Leads Referidos").cast(pl.Float64, strict=False).cast(pl.UInt32).alias("Leads"),
    ).filter(pl.col("Día").is_between(desde, hasta) & (pl.col("Leads") > 0))


# ---------------------------------------------------------------- base


def programa_por_campana(conversiones: pl.DataFrame, contactos: pl.DataFrame) -> pl.DataFrame:
    """
    Programa de cada campaña: el más común entre los contactos que llegaron por
    ella en todo el archivo (no solo el periodo, porque en un mes con pocos
    datos puede ganar el programa equivocado). El DMK cuenta Facebook y Google
    por el programa de la campaña, que no siempre es el que quedó en el contacto.
    Se devuelve con el conteo y el porcentaje para que se pueda revisar.
    """
    datos = conversiones.join(contactos.select("Id", "Programa"), left_on="contactId", right_on="Id")
    datos = datos.filter(~normalizar(pl.col("Programa")).is_in(["", *PROGRAMAS_NO_VALIDOS]))
    conteo = datos.group_by("Campaña", "Programa").agg(pl.col("contactId").n_unique().alias("Contactos"))
    return (
        conteo.with_columns((pl.col("Contactos") / pl.col("Contactos").sum().over("Campaña")).round(3).alias("Peso"))
        .sort("Contactos", "Programa", descending=[True, False])
        .unique("Campaña", keep="first")
        .sort("Campaña")
    )


def leads_de_conversion(
    conversiones: pl.DataFrame,
    contactos: pl.DataFrame,
    programas_campana: pl.DataFrame,
    desde: date,
    hasta: date,
    cascada,
) -> pl.DataFrame:
    """
    Leads de Facebook y Google: cada contacto que convirtió por el canal en el
    mes, una sola vez, el día de su primera conversión del mes. Hasta
    SOLO_CONTACTOS_NUEVOS_HASTA, solo los contactos creados en ese mes.
    Desde LEADS_POR_CONTACTO_DESDE ya no salen de aquí (ver leads_de_contactos).
    """
    datos = conversiones.filter(pl.col("_momento").dt.date().is_between(desde, hasta))
    datos = datos.join(contactos, left_on="contactId", right_on="Id", how="left")
    datos = datos.with_columns(
        pl.col("_momento").dt.date().alias("_dia_lead"),
        asignar_canal(
            datos.with_columns(pl.col("_momento").dt.date().alias("_d")),
            "sourceId",
            "Campaña",
            "_d",
            cascada,
        ).alias("Canal"),
    )
    datos = datos.with_columns(ajustar_canal_dmk(pl.col("Canal"), "sourceId", CANAL_SEGUN_DMK).alias("Canal"))
    campana = programas_campana.select("Campaña", pl.col("Programa").alias("_programa_campana"))
    datos = datos.join(campana, on="Campaña", how="left").with_columns(
        pl.coalesce("_programa_campana", "Programa").alias("Programa")
    )
    # Mes con año: si el periodo pasa de un año, enero de 2022 y de 2023 son meses distintos.
    mes = pl.col("_dia_lead").dt.truncate("1mo").alias("_mes")
    return (
        datos.filter(pl.col("Canal").is_in(CANALES_DESDE_CONVERSION))
        .filter(
            (pl.col("_dia_lead") > SOLO_CONTACTOS_NUEVOS_HASTA)
            | (pl.col("_fecha").dt.truncate("1mo") == pl.col("_dia_lead").dt.truncate("1mo"))
        )
        .filter(pl.col("_dia_lead") < LEADS_POR_CONTACTO_DESDE)
        .sort("_momento")
        .unique(["contactId", "Canal", mes], keep="first")
        .with_columns(
            pl.col("contactId").alias("Id"),
            pl.col("_dia_lead").alias("Fecha de última conversión"),
            # Campaña y origen de la conversión, no los del contacto (así vienen
            # en los Excel de seguimiento del equipo).
            pl.col("Campaña").alias("ID de campaña"),
            pl.col("sourceId").alias("ID de origen"),
            pl.col("_momento").dt.strftime("%Y-%m-%d %H:%M:%S").alias("Fecha de creación"),
        )
    )


def leads_de_contactos(contactos: pl.DataFrame, desde: date, hasta: date, cascada) -> pl.DataFrame:
    """
    Leads que salen del ContactDetail: todos los canales menos Facebook y Google,
    que entran desde LEADS_POR_CONTACTO_DESDE (antes salen de las conversiones).
    """
    datos = contactos.filter(pl.col("_fecha").is_between(desde, hasta))
    datos = datos.with_columns(
        pl.col("Id").replace_strict(PROGRAMA_POR_CONTACTO, default=pl.col("Programa")).alias("Programa")
    )
    datos = datos.with_columns(
        pl.col("_fecha").alias("_dia_lead"),
        asignar_canal(datos, "ID de origen", "ID de campaña", "_fecha", cascada).alias("Canal"),
    )
    datos = datos.with_columns(
        ajustar_canal_dmk(pl.col("Canal"), "ID de origen", CANAL_SEGUN_DMK_CONTACTOS).alias("Canal")
    )
    origen = pl.col("ID de origen").fill_null("")
    rezagado = origen.str.contains(ORIGEN_REZAGADOS_FB)
    sin_origen = normalizar(pl.col("ID de origen")) == ""
    inbound_no_valido = (pl.col("Canal") == "Orgánico Inbound") & ~origen.str.contains(ORIGEN_INBOUND_VALIDO)
    sin_programa = normalizar(pl.col("Programa")).is_in(PROGRAMAS_SIN_CLASIFICAR)
    por_contacto = pl.col("_fecha") >= LEADS_POR_CONTACTO_DESDE
    datos = datos.with_columns(
        pl.when(
            por_contacto
            & (pl.col("Canal") == "Orgánico Página Web")
            & (pl.col("ID de campaña").fill_null("") == CAMPANA_FERIA_VIRTUAL)
        )
        .then(pl.lit("Google"))
        .when(
            por_contacto
            & (pl.col("Canal").is_null() | pl.col("Canal").is_in(CANALES_QUE_NO_CUENTAN))
            & pl.col("ID de campaña").fill_null("").str.contains(CAMPANA_CHARLAS)
        )
        .then(pl.lit("Charlas"))
        .when(por_contacto & pl.col("ID de origen").fill_null("").str.contains(ORIGEN_EBOOK))
        .then(pl.lit("Sin Clasificar"))
        .otherwise(pl.col("Canal"))
        .alias("Canal")
    )
    completo = pl.all_horizontal([normalizar(pl.col(c).cast(pl.Utf8)) != "" for c in CAMPOS_DATOS_COMPLETOS])
    cuenta_por_datos = (pl.col("_fecha") < SOLO_COMPLETOS_DESDE) | completo
    return datos.with_columns(
        pl.when(rezagado & ~(sin_programa & por_contacto))
        .then(pl.lit("Facebook"))
        .when(sin_origen | inbound_no_valido)
        .then(pl.lit("Inbound Vacio"))
        .when(sin_programa)
        .then(pl.lit("Sin Clasificar"))
        .otherwise(pl.col("Canal"))
        .alias("Canal"),
    ).filter((~pl.col("Canal").is_in(CANALES_DESDE_CONVERSION) | rezagado | por_contacto) & cuenta_por_datos)


def valor_unico_por(contactos: pl.DataFrame, llave: str, columna: str) -> pl.DataFrame:
    """
    Tabla llave -> columna sacada de los contactos (fecha -> CH, programa ->
    nivel). En 2023 cada llave tiene un solo valor; si aparece una con dos, se
    detiene en vez de escoger uno a ciegas.
    """
    con_valor = contactos.filter(normalizar(pl.col(columna)) != "")
    tabla = con_valor.group_by(llave).agg(pl.col(columna).unique().alias("_valores"))
    ambiguas = tabla.filter(pl.col("_valores").list.len() > 1)
    if ambiguas.height:
        ejemplo = ambiguas.row(0)
        raise ValueError(f"'{llave}' con más de un '{columna}': {ejemplo[0]} -> {ejemplo[1]}")
    return tabla.select(llave, pl.col("_valores").list.first().alias(f"_{columna}"))


def armar_base(
    conversiones: pl.DataFrame,
    contactos: pl.DataFrame,
    clever: pl.DataFrame | None,
    programas_campana: pl.DataFrame,
    desde: date,
    hasta: date,
    cascada,
) -> pl.DataFrame:
    """Junta los leads de todas las fuentes con las columnas y tipos del Historico_Leads."""
    columnas = [c for c in contactos.columns if not c.startswith("_")]
    base = pl.concat(
        [
            leads_de_conversion(conversiones, contactos, programas_campana, desde, hasta, cascada),
            leads_de_contactos(contactos, desde, hasta, cascada),
        ],
        how="diagonal_relaxed",
    )
    base = base.filter(pl.col("Canal").is_not_null() & ~pl.col("Canal").is_in(CANALES_QUE_NO_CUENTAN))

    # Clever se toma de su base externa y reemplaza al del ContactDetail.
    if clever is not None:
        clever = clever.with_columns(pl.col("_momento").dt.date().alias("_dia_lead"))
        base = pl.concat([base.filter(pl.col("Canal") != "Clever"), clever], how="diagonal_relaxed")

    base = base.with_columns(pl.col("Canal").replace(CANAL_SEGUIMIENTO).alias("Canal Seguimiento"))

    # Dia / Mes / Año y la cohorte (CH) van por la fecha en que cuenta el lead,
    # no por la creación del contacto. El nivel sale del programa del lead
    # (en Facebook y Google el programa es el de la campaña).
    dia = pl.col("_dia_lead")
    base = base.with_columns(
        dia.dt.day().cast(pl.Utf8).alias("Dia"),
        dia.dt.month().replace_strict(list(range(1, 13)), MESES).alias("Mes"),
        dia.dt.year().cast(pl.Utf8).alias("Año"),
    )
    ch_por_dia = valor_unico_por(contactos, "_fecha", "CH")
    nivel_por_programa = valor_unico_por(contactos, "Programa", "Nivel Academico")
    base = (
        base.join(ch_por_dia, left_on="_dia_lead", right_on="_fecha", how="left")
        .join(nivel_por_programa, on="Programa", how="left")
        .with_columns(
            pl.coalesce("_CH", "CH").alias("CH"),
            pl.coalesce("_Nivel Academico", "Nivel Academico").alias("Nivel Academico"),
        )
    )
    base = base.select(columnas).with_columns(
        leer_fecha(nombre).cast(tipo)
        if tipo != pl.Int64
        else pl.col(nombre).cast(pl.Float64, strict=False).cast(pl.Int64)
        for nombre, tipo in TIPOS_HISTORICO.items()
        if nombre in columnas
    )
    # Orden fijo: dos ejecuciones dan el mismo archivo, fila por fila.
    return base.sort(base.columns, nulls_last=True)


def contar(base: pl.DataFrame, referidos: pl.DataFrame | None) -> pl.DataFrame:
    """Conteo por día, canal y programa: es lo que se compara contra el DMK."""
    mes = pl.col("Mes").replace_strict(MESES, list(range(1, 13)), default=None)
    dia = pl.date(pl.col("Año"), mes, pl.col("Dia")).alias("Día")
    conteo = base.group_by(dia, "Canal", "Programa").len("Leads")
    if referidos is not None:
        conteo = pl.concat([conteo, referidos])
    return conteo.group_by("Día", "Canal", "Programa").agg(pl.col("Leads").sum()).sort("Día", "Canal", "Programa")


# ---------------------------------------------------------------- validación


def leer_dmk(ruta: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Lee la hoja "Totalizado e integraciones Lead" de un DMK mensual.
    Devuelve (día x canal, día x canal x programa). Busca las columnas por su
    encabezado, no por posición, porque cada mes el archivo cambia un poco.
    """
    hoja = pl.read_excel(
        ruta,
        sheet_name="Totalizado e integraciones Lead",
        has_header=False,
        infer_schema_length=0,
    )
    celdas = hoja.with_columns(normalizar(pl.col(c)).alias(c) for c in hoja.columns)

    # La fila de encabezados es la que tiene "FACEBOOK" y "GOOGLE" seguidos
    # (la palabra FACEBOOK suelta aparece en otras celdas de la hoja).
    fila_canales, col_facebook = next(
        (i, j)
        for i, fila in enumerate(celdas.iter_rows())
        for j in range(len(fila) - 1)
        if fila[j] == "FACEBOOK" and fila[j + 1] == "GOOGLE"
    )
    encabezados, programas = celdas.row(fila_canales), celdas.row(fila_canales - 1)
    # Las fechas van en la columna justo a la izquierda de "FACEBOOK" (en enero
    # la tabla está corrida una columna).
    col_fechas = col_facebook - 1
    fechas = hoja.get_column(hoja.columns[col_fechas]).str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
    # Los días van seguidos debajo de los encabezados; la tabla acaba en la
    # primera fila sin fecha ("Total Plataforma").
    filas_dia = []
    fila = fila_canales + 1
    while fila < hoja.height and fechas[fila] is not None:
        filas_dia.append(fila)
        fila += 1

    def valores(col: int) -> list[int]:
        return [int(float(hoja.row(i)[col] or 0)) for i in filas_dia]

    dias = [fechas[i] for i in filas_dia]
    por_canal = []
    for col, texto in enumerate(encabezados):
        canal = next((c for k, c in CANALES_DMK.items() if texto.startswith(k)), None)
        if canal and canal not in {c for c, _ in por_canal}:
            por_canal.append((canal, col))
    canal_dia = pl.concat(pl.DataFrame({"Día": dias, "Canal": canal, "DMK": valores(col)}) for canal, col in por_canal)

    # Bloques por programa: empiezan en "Facebook Total", "Total Google"...
    # En cada programa vale la columna del total de su bloque.
    detalle, bloque = [], None
    for col, texto in enumerate(programas):
        if not texto:
            continue
        if "TOTAL" in texto:
            bloque = next((v for k, v in BLOQUES_DMK.items() if k in texto), None)
            continue
        if bloque is None:
            continue
        canal_bloque, nombre_total = bloque
        col_total = next(
            (j for j in range(col + 1, len(encabezados)) if encabezados[j] == nombre_total),
            None,
        )
        if col_total is not None:
            fila_programa = {
                "Día": dias,
                "Canal": canal_bloque,
                "Programa DMK": texto,
                "DMK": valores(col_total),
            }
            detalle.append(pl.DataFrame(fila_programa))
    return canal_dia, pl.concat(detalle) if detalle else pl.DataFrame()


# Columnas del DMK con otro nombre para el mismo programa (enero de 2023).
PROGRAMA_SEGUN_DMK = {"NIVEL DE FORMACION MAESTRIAS EN EDUCACION": "MAESTRIA EN EDUCACION"}


def clave_programa(nombre: str) -> str:
    nombre = PROGRAMA_SEGUN_DMK.get(nombre, nombre)
    palabras = nombre.replace("RRHH", "RECURSOS HUMANOS").split()
    return " ".join(p for p in palabras if p not in PALABRAS_VACIAS)


def emparejar_programas(nombres_dmk: list[str], nombres_nuestros: list[str]) -> dict[str, str]:
    """
    Nombre de programa del DMK -> nombre nuestro: el que es igual, o si no el
    único que lo contiene (el DMK a veces recorta: "Gestión Psicosocial"), o
    si no el casi igual (errores de digitación: "ADMINSITRACION", "SAUD").
    Si no hay pareja clara se deja el nombre del DMK y sale como diferencia.
    """
    nuestros = {clave_programa(n): n for n in nombres_nuestros}
    parejas = {}
    for nombre in nombres_dmk:
        clave = clave_programa(nombre)
        candidatos = (
            [n for k, n in nuestros.items() if k == clave]
            or [n for k, n in nuestros.items() if clave in k]
            or [nuestros[k] for k in difflib.get_close_matches(clave, list(nuestros), n=1, cutoff=0.9)]
        )
        parejas[nombre] = candidatos[0] if len(candidatos) == 1 else nombre
    return parejas


def comparar(dmk: pl.DataFrame, nuestro: pl.DataFrame, llaves: list[str]) -> pl.DataFrame:
    """Une DMK y conteo propio, y marca cada fila como Exacto, En tolerancia o Revisar."""
    tabla = dmk.join(nuestro, on=llaves, how="full", coalesce=True)
    tabla = tabla.with_columns(pl.col("DMK", "Reconstruido").fill_null(0))
    diferencia = pl.col("Reconstruido") - pl.col("DMK")
    porcentaje = pl.when(pl.col("DMK") > 0).then(diferencia / pl.col("DMK"))
    return tabla.with_columns(
        diferencia.alias("Diferencia"),
        (porcentaje * 100).round(1).alias("Diferencia %"),
        pl.when(diferencia == 0)
        .then(pl.lit("Exacto"))
        .when(porcentaje.abs() <= TOLERANCIA)
        .then(pl.lit("En tolerancia"))
        .otherwise(pl.lit("Revisar"))
        .alias("Estado"),
    ).sort(llaves)


def validar(resumen: pl.DataFrame, rutas_dmk: list[Path]) -> dict[str, pl.DataFrame]:
    """Compara el conteo reconstruido contra los DMK, por mes, por día y por programa."""
    leidos = [leer_dmk(r) for r in rutas_dmk]
    dmk_dia = pl.concat([d for d, _ in leidos])
    dmk_prog = pl.concat([p for _, p in leidos if p.height])
    meses = dmk_dia.select(pl.col("Día").dt.truncate("1mo")).unique()
    nuestro = resumen.filter(pl.col("Día").dt.truncate("1mo").is_in(meses["Día"].to_list()))

    nuestro_dia = nuestro.group_by("Día", "Canal").agg(pl.col("Leads").sum().alias("Reconstruido"))
    mes = pl.col("Día").dt.strftime("%Y-%m").alias("Mes")
    por_mes = comparar(
        dmk_dia.group_by(mes, "Canal").agg(pl.col("DMK").sum()),
        nuestro_dia.group_by(mes, "Canal").agg(pl.col("Reconstruido").sum()),
        ["Mes", "Canal"],
    )

    # Programa: se compara por nombre normalizado, sin el canal al inicio.
    nombre_dmk = normalizar(pl.col("Programa DMK")).str.replace(r"^(FACEBOOK|GOOGLE|CLEVER|PREGRADO) ", "")
    dmk_prog = dmk_prog.with_columns(nombre_dmk.alias("Programa"))
    nuestro_prog = (
        nuestro.with_columns(normalizar(pl.col("Programa")).alias("Programa"))
        .group_by("Día", "Canal", "Programa")
        .agg(pl.col("Leads").sum().alias("Reconstruido"))
    )
    parejas = emparejar_programas(
        dmk_prog["Programa"].unique().to_list(),
        nuestro_prog["Programa"].drop_nulls().unique().to_list(),
    )
    dmk_prog = dmk_prog.with_columns(pl.col("Programa").replace(parejas))
    nuestro_prog = nuestro_prog.filter(pl.col("Canal").is_in(dmk_prog["Canal"].unique().to_list()))
    por_programa = comparar(
        dmk_prog.group_by(mes, "Canal", "Programa").agg(pl.col("DMK").sum()),
        nuestro_prog.group_by(mes, "Canal", "Programa").agg(pl.col("Reconstruido").sum()),
        ["Mes", "Canal", "Programa"],
    )
    return {
        "Por mes y canal": por_mes,
        "Por día y canal": comparar(dmk_dia, nuestro_dia, ["Día", "Canal"]),
        "Por mes, canal y programa": por_programa,
    }


def ancho_columna(serie: pl.Series) -> int:
    """Ancho en caracteres: el largo que cubre el 95 % de los valores (unos pocos valores muy largos no
    ensanchan toda la columna) o la palabra más larga del encabezado, más espacio para la flecha del filtro."""
    largo = int(serie.cast(pl.Utf8).str.len_chars().quantile(0.95) or 0)
    palabra = max(len(p) for p in serie.name.split())
    return min(max(largo, palabra) + 3, 90)


def guardar_excel(hojas: dict[str, pl.DataFrame], ruta: Path) -> None:
    """Excel para revisar a mano: encabezado en negrilla con filtros y fijo, fechas sin hora y cada columna a su ancho."""
    letra = Font(name="Calibri", size=10)
    encabezado = Font(name="Calibri", size=10, bold=True)
    linea = Border(bottom=Side(style="medium", color="BFBFBF"))
    with pd.ExcelWriter(ruta, engine="openpyxl") as excel:
        for nombre, tabla in hojas.items():
            tabla.to_pandas().to_excel(excel, sheet_name=nombre, index=False)
            hoja = excel.sheets[nombre]
            hoja.freeze_panes = "A2"
            hoja.auto_filter.ref = hoja.dimensions
            hoja.row_dimensions[1].height = 30
            for celda in hoja[1]:
                celda.font, celda.border = encabezado, linea
                celda.alignment = Alignment(wrap_text=True, vertical="top")
            for fila in hoja.iter_rows(min_row=2):
                for celda in fila:
                    celda.font = letra
            for i, (columna, tipo) in enumerate(tabla.schema.items(), start=1):
                ancho = ancho_columna(tabla[columna])
                formato = "#,##0" if tipo.is_integer() else "0.0" if tipo.is_float() else None
                hoja.column_dimensions[get_column_letter(i)].width = max(ancho, 10) if formato else ancho
                if formato:
                    for (celda,) in hoja.iter_rows(min_row=2, min_col=i, max_col=i):
                        celda.number_format = formato
                if tipo == pl.Date:
                    for (celda,) in hoja.iter_rows(min_row=2, min_col=i, max_col=i):
                        celda.number_format = "DD/MM/YYYY"


# ---------------------------------------------------------------- main


def main():
    ap = argparse.ArgumentParser(description="Reconstrucción del histórico de leads.")
    ap.add_argument(
        "--contact",
        required=True,
        nargs="+",
        type=Path,
        help="ContactDetails_<año>.xlsx (uno o varios)",
    )
    ap.add_argument(
        "--conversion",
        required=True,
        type=Path,
        help="ConversionsDatails Acumulado <año>.xlsx",
    )
    ap.add_argument("--clever", type=Path, help="Clever.xlsx (base externa)")
    ap.add_argument("--referidos", type=Path, help="Referidos.xlsx (conteo diario)")
    ap.add_argument("--dmk", nargs="*", type=Path, default=[], help="DMK mensuales para validar")
    ap.add_argument("--desde", required=True, type=date.fromisoformat)
    ap.add_argument("--hasta", required=True, type=date.fromisoformat)
    ap.add_argument("--salida", type=Path, default=RAIZ / "_historico_leads")
    args = ap.parse_args()

    cascada = cargar_cascada()
    print("Leyendo fuentes...")
    contactos = leer_contactos(args.contact)
    conversiones = leer_conversiones(args.conversion)
    clever = leer_clever(args.clever, args.desde, args.hasta) if args.clever else None
    referidos = leer_referidos(args.referidos, args.desde, args.hasta) if args.referidos else None

    programas_campana = programa_por_campana(conversiones, contactos)
    base = armar_base(
        conversiones,
        contactos,
        clever,
        programas_campana,
        args.desde,
        args.hasta,
        cascada,
    )
    resumen = contar(base, referidos)

    args.salida.mkdir(parents=True, exist_ok=True)
    sufijo = f"{args.desde:%Y%m%d}_{args.hasta:%Y%m%d}"
    base.write_parquet(args.salida / f"leads_{sufijo}.parquet", compression="zstd")
    guardar_excel(
        {"Resumen": resumen, "Programa por campaña": programas_campana},
        args.salida / f"resumen_{sufijo}.xlsx",
    )
    print(f"  leads en la base: {base.height:,}")
    if referidos is not None:
        print(f"  referidos (solo en el resumen): {referidos['Leads'].sum():,}")

    if args.dmk:
        hojas = validar(resumen, args.dmk)
        guardar_excel(hojas, args.salida / f"validacion_{sufijo}.xlsx")
        for nombre, tabla in hojas.items():
            conteo = dict(tabla.group_by("Estado").len().iter_rows())
            print(f"  {nombre}: {conteo}")


if __name__ == "__main__":
    main()
