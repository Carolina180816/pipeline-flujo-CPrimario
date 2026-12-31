"""
matriculas_silver_common.py
=====================
Lógica compartida entre matriculas_silver.py (Matrículas Cohorte) y
matriculas_mes_silver.py (Matrículas Mes): ambos Bronze traen el MISMO
esquema de columnas (ver Bronze/matriculas_utils.py) y se procesan con la
MISMA regla de negocio -- replica el documento "Proceso de Matrículas por
Canal, Mes y Cohorte": cruce con Recibos para N_Cedula/Email, cruce con
Contact Details POR CÉDULA Y POR EMAIL, conteos independientes (Veces_Cedula
/ Veces_Email), ventana de 90 días, Fecha de Validación de Ingreso con sus 4
desenlaces, "mejor lead" por OUTER APPLY para Canal_Final y demás campos
finales, Programa estandarizado (Dim_Programas) y Estado (Historico Metas,
hoja Cohorte). Solo cambia el Bronze de origen y la clave de salida en S3 --
eso lo decide cada script llamando a ejecutar_silver_matriculas().

No es un script ejecutable: lo importan los dos scripts de arriba.
"""

from __future__ import annotations

import io
import os
import re
import sys
import unicodedata
from datetime import datetime, date
from pathlib import Path

import polars as pl

# Credenciales / región / bucket de AWS y homologación de Canal/Programa: archivos generales
# compartidos por todas las etapas (Pipeline Orquestado/Common/).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common import homologacion as hom  # noqa: E402
from Common.aws_config import (  # noqa: E402
    GUARDAR_LOCAL, HACER_BACKUP, S3_BUCKET, cliente_s3, ruta_local,
    s3_key_exists,
)

# ============================ CONFIG ============================
# S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE vienen del archivo general
# Common/aws_config.py. Acá solo lo propio de esta etapa.

# --- Entradas comunes (Bronze/Silver/Dim, en S3) ---
KEY_RECIBOS = os.getenv("KEY_RECIBOS", "Marketing_y_Ventas/UMV/Bronze/Recibos/Recibos.parquet")
KEY_CONTACT = os.getenv("KEY_CONTACT", "Marketing_y_Ventas/UMV/Silver/Contact Details/Contact_Details_Consolidado.parquet")
KEY_CONTACT_HISTORICO = os.getenv("KEY_CONTACT_HISTORICO", "Marketing_y_Ventas/UMV/Silver/Contact Details/Historico_Leads.parquet")
INICIO_CONTACT_MODERNO = date.fromisoformat(os.getenv("INICIO_CONTACT_MODERNO", "2024-01-01"))

# Calendario: mismo parquet que usa el resto del pipeline (Fecha -> Cohorte_Fecha).
KEY_CALENDARIO = os.getenv("KEY_CALENDARIO", "Marketing_y_Ventas/UMV/Dim/Calendario/Calendario.parquet")

# Dim_Programas: ya no se configura acá. El catálogo canónico de programas (llave ->
# escritura oficial + Orden_Programa + Nivel_Academico) lo arma Common/homologacion.py a
# partir de Dim_Programas + Dim_Programas_Matriculas + ALIAS_PROGRAMAS, y es el MISMO que
# usan Contact Details Silver y Metas -- así "Programa" sale escrito igual en todas las
# tablas. Antes esta clave venía vacía por defecto, o sea que Programa = Programa_Base y la
# estandarización no se aplicaba nunca salvo que alguien exportara la variable a mano.

# Programa activo/inactivo: sale de Historico Metas.xlsx, hoja "Cohorte",
# donde Growth ya calcula esto por programa+cohorte en la columna "ACTIVO
# LEADS" (ACTIVO | NO ACTIVO | vacío). NO está en S3 -- es un Excel local.
# Ajustá la ruta al entorno donde corre este script (default: dos niveles
# arriba de Silver/, ../../metas/, como corre vía main.py).
RUTA_HISTORICO_METAS = os.getenv(
    "RUTA_HISTORICO_METAS", "../../metas/Historico Metas.xlsx"
)
HOJA_HISTORICO_METAS = "Cohorte"
COL_HM_COHORTE  = "Cohorte Fecha"
COL_HM_PROGRAMA = "Programa"
COL_HM_ACTIVO   = "ACTIVO LEADS"

# GUARDAR_LOCAL (la enciende main.py con --local) hace que subir_a_silver() escriba en
# Local/<misma ruta que en S3> en vez de hacer put_object. Las lecturas de entrada (recibos,
# contact details, calendario, dim_programas) siguen viniendo de S3 igual que siempre -- solo
# cambia dónde se guarda el resultado final.

# --- Cruce con recibos ---
JOIN_LEFT  = "Interlocutor"     # llave en las matrículas
JOIN_RIGHT = "Cliente"          # llave equivalente en recibos
REC_CEDULA = "NIF"              # cédula en recibos -> N_Cedula
REC_EMAIL  = "Correo"           # correo en recibos -> Email_Recibos
REC_ORDER_BY = "Creado_El"      # recibo más reciente por cliente

# --- Contact_Details / leads ---
# Nombres tal como salen de Contact_Details_Consolidado.parquet (unir_excels_parquet.py),
# que conserva los ENCABEZADOS DEL EXCEL, no el snake_case anterior.
# Obligatorias: si falta alguna, el script falla (son la base del cruce).
CD_CEDULA         = "Numero_de_identidad"  # cruce con N_Cedula
CD_FECHA_CREACION = "Fecha de creación"
CD_ORIGEN         = "ID de origen"
CD_CAMPANA        = "ID de campaña"
CD_CANAL          = "Canal"                # canal final de la matrícula
# Opcionales: si no están en el parquet, la columna sale en null y se avisa.
CD_EMAIL           = "Email"               # cruce con Email_Recibos
CD_TELEFONO        = "Teléfono"
CD_ID              = "Id"                  # id de contacto Inconcert
CD_ORIGEN_REFERIDO = "Origen_de_Referido"  # nueva columna desde junio 2026
CD_OPCIONALES = {
    "Telefono":        CD_TELEFONO,
    "Id_Contacto":     CD_ID,
    "Origen_Referido": CD_ORIGEN_REFERIDO,
}

# --- Dedup de matrículas (igual que el view; no-op si ya viene limpio) ---
# OJO: un mismo Num_Factura puede cubrir DOS matrículas reales y distintas del
# mismo Interlocutor el mismo día (ítems facturados juntos) -- confirmado en
# Bronze Cohorte: Interlocutor 381039, Fecha_Contabilizacion 2022-11-30,
# Num_Factura 104000000, dos Num_Pedido distintos (54958924 / 54958331). Sin
# Num_Pedido en la llave, ese caso se trataba como duplicado y perdía una
# matrícula real (cohorte enero 2023 quedaba en 3.650 en vez de 3.651).
# (Interlocutor, Num_Pedido) ya es 100% único en todo Bronze Cohorte/Mes, así
# que agregarlo acá no descarta nada que antes sí se conservara.
DEDUP_MATRICULAS = True
DEDUP_KEYS = ["Interlocutor", "Fecha_Contabilizacion", "Num_Factura", "Num_Pedido"]

# --- Etiquetas de Estado_Validacion (sección 6 del documento) ---
EV_SIN_COINCIDENCIA = "Sin Coincidencia"                    # 0 coincidencias -> fecha vacía
EV_OK               = "OK"                                  # se pudo resolver la fecha
EV_REVISAR          = "Revisar Fecha Creación Inconcert"    # caso 3.3
EV_VERIFICAR        = "Verificar"                           # caso 4

# --- Programa activo/inactivo ---
# Mismas reglas de normalización que consolidar_leads.py / exportar_aperturas.py:
# si cambian allá, replicá el cambio acá (no se importa nada entre estos scripts,
# cada uno corre en su propio entorno de ejecución).
#
# Cohortes <= mayo 2025 se consideran Activo SIEMPRE, sin mirar Historico
# Metas (ese campo nació para controlar aperturas nuevas hacia adelante; no
# aplica retroactivamente a cohortes ya cerradas). Desde junio 2025 en
# adelante rige "ACTIVO LEADS" tal cual (ver procesar(), paso 11).
CORTE_ACTIVO_OBLIGATORIO = date(2025, 5, 1)

MESES_NOMBRE = {1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo",
                6: "Junio", 7: "Julio", 8: "Agosto", 9: "Septiembre",
                10: "Octubre", 11: "Noviembre", 12: "Diciembre"}
# La llave de programa y el mapa de alias son los compartidos (Common/homologacion.py):
# antes este archivo tenía su propia copia con un solo alias, y Metas otra con 35.
PALABRAS_IGNORADAS_PROG = hom.PALABRAS_IGNORADAS_PROG
ALIAS_PROGRAMAS         = hom.ALIAS_PROGRAMAS

# Encabezados del Excel -> nombres del view.
# Ojo: algunos encabezados llegan con y sin tilde según la exportación; los
# alias extra apuntan al mismo destino y solo se aplica el que exista.
RENAME_MATRICULAS = {
    "Interlocutor": "Interlocutor",
    "Código Centro Costo": "Codigo_Centro_Costo",
    "Nombres": "Nombres",
    "Apellidos": "Apellidos",
    "Crédito": "Credito",
    "Matr. Académica": "Matr_Academica",
    "Matr. Financiera": "Matr_Financiera",
    "Rectoría/Vicerrectoría": "Rectoria",
    "Sede": "Sede",
    "Periodo Académico": "Periodo_Academico",
    "Categoria": "Categoria",
    "Nivel Académico": "Nivel_Academico",
    "Nivel Formación": "Nivel_Formacion",
    "Descripción Metodología": "Descripcion_Metodologia",
    "Snies": "Snies",
    "Código programa SAP": "Codigo_SAP",
    "Cod. programa Banner": "Codigo_Banner",
    "Programa Base": "Programa_Base",
    "Financiación": "Financiacion",
    "Icetex": "Icetex",
    "Crédito convenio": "Credito_Convenio",
    "Modo Pago": "Modo_Pago",
    "Tipo estudiante": "Tipo_Estudiante",
    "# Factura": "Num_Factura",
    "Concepto Matrícula": "Concepto_Matricula",
    "# Pedido": "Num_Pedido",
    "Cant matricula": "Cant_Matricula",
    "Cant matrícula": "Cant_Matricula",   # variante con tilde
    "Ingreso bruto": "Ingreso_Bruto",
    "Beca": "Beca",
    "Descuento": "Descuento",
    "Descuento (Convenio)": "Descuento_Convenio",
    "Valor - Dcto (Convenio)": "Valor_Dcto_Convenio",
    "Vr Alivio": "Vr_Alivio",
    "Desc. Pronto pago": "Desc_Pronto_Pago",
    "Patrocinio": "Patrocinio",
    "Recargo": "Recargo",
    "Subsidio": "Subsidio",
    "Crédito convenio 2": "Credito_Convenio_Val",
    "Crédito icetex": "Credito_Icetex_Val",
    "Ingreso neto": "Ingreso_Neto",
    "Fecha Contabilización de Factura": "Fecha_Contabilizacion",
    "Observaciones Financieras": "Observaciones",
    "Periodo CCP": "Periodo_CCP",
    "Categoría Periodo": "Categoria_Periodo",
}

# Columnas que se RECALCULAN aquí (se descartan del origen si vinieran).
COMPUTED_COLS = [
    "Fecha_Minima_Ingreso", "Fecha_Maxima_Ingreso", "Veces_Lead",
    "Veces_Email", "Veces_Cedula", "Fecha_Rango_3_Meses",
    "Fecha_Ingreso_Calculada", "Fecha_Validacion_Ingreso", "Estado_Validacion",
    "Fecha_Final", "Fecha_Creacion",
    "ID_Origen", "ID_Campania", "Telefono", "Canal",
    "ID_Origen_Primer_Cruce", "ID_Campania_Primer_Cruce",
    "Telefono_Primer_Cruce", "Id_Primer_Cruce", "Origen_Referido_Primer_Cruce",
    "ID_Origen_Final", "ID_Campania_Final", "Telefono_Final", "Id_Final",
    "Origen_Referido_Final", "Canal_Final",
    "Coincide_Fecha", "Tiene_Coincidencia",
    "Programa", "Orden_Programa", "Nombre_Sin_Espacios",
    "Dia", "Mes", "Anio", "Mes_Anio",
    "Cohorte_Fecha", "Estado",
]

# Lista base de columnas, en el orden del documento.
COLUMNAS_BASE = [
    # --- Reporte de Matrículas ---
    "Interlocutor", "Codigo_Centro_Costo", "Nombres", "Apellidos", "Credito",
    "Matr_Academica", "Matr_Financiera", "Rectoria", "Sede", "Periodo_Academico",
    "Categoria", "Nivel_Academico", "Nivel_Formacion", "Descripcion_Metodologia",
    "Snies", "Codigo_SAP", "Codigo_Banner", "Programa_Base", "Financiacion",
    "Icetex", "Credito_Convenio", "Modo_Pago", "Tipo_Estudiante", "Num_Factura",
    "Concepto_Matricula", "Num_Pedido", "Cant_Matricula", "Ingreso_Bruto", "Beca",
    "Descuento", "Descuento_Convenio", "Valor_Dcto_Convenio",
    "Vr_Alivio", "Desc_Pronto_Pago", "Patrocinio", "Recargo",
    "Subsidio", "Credito_Convenio_Val", "Credito_Icetex_Val", "Ingreso_Neto",
    "Fecha_Contabilizacion", "Observaciones", "Periodo_CCP", "Categoria_Periodo",
    # --- Estandarizar / normalizar / calculadas de fecha ---
    "Programa", "Orden_Programa", "Dia", "Mes", "Anio", "Mes_Anio",
    "Nombre_Sin_Espacios",
    # --- Recibos ---
    "N_Cedula", "Email_Recibos",
    # --- ContactDetail: conteos y ventana ---
    "Veces_Cedula", "Veces_Email",
    "Fecha_Minima_Ingreso", "Fecha_Maxima_Ingreso",
    # --- ContactDetail: primer cruce ---
    "ID_Origen_Primer_Cruce", "ID_Campania_Primer_Cruce",
    "Telefono_Primer_Cruce", "Id_Primer_Cruce", "Origen_Referido_Primer_Cruce",
    # --- Cálculo de la fecha de validación ---
    "Fecha_Rango_3_Meses", "Fecha_Validacion_Ingreso", "Estado_Validacion",
    # --- ContactDetail: campos finales (los que atribuyen el canal) ---
    "Fecha_Creacion", "ID_Origen_Final", "ID_Campania_Final",
    "Telefono_Final", "Id_Final", "Origen_Referido_Final", "Canal_Final",
    # --- Compatibilidad con el view / tablero actual ---
    "ID_Origen", "ID_Campania", "Telefono", "Canal", "Fecha_Final",
    "Fecha_Ingreso_Calculada", "Coincide_Fecha", "Tiene_Coincidencia",
    # --- Cohorte / aperturas + auditoría ---
    "Cohorte_Fecha", "Estado", "ETL_Load_Date",
]

# Columnas que NO van en la salida (duplican Fecha_Final / Tiene_Coincidencia).
QUITAR_SALIDA = ["Fecha_Ingreso_Calculada", "Coincide_Fecha", "Tiene_Coincidencia"]
# ================================================================


# ------------------------- cliente S3 -------------------------
s3 = cliente_s3()


def leer_parquet_s3(key):
    """Descarga un parquet de S3 y lo carga en un DataFrame de Polars."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
    buf = io.BytesIO(obj["Body"].read())
    df = pl.read_parquet(buf)
    print(f"      leído s3://{S3_BUCKET}/{key}  ({df.height:,} filas)")
    return df




# ------------------------- helpers -------------------------
def _clave(expr):
    """Normaliza llaves (cédula / interlocutor): texto sin '.0', sin puntos/guiones/espacios."""
    return (
        expr.cast(pl.Utf8)
            .str.strip_chars()
            .str.replace(r"\.0+$", "")          # artefacto float: 123.0 -> 123
            .str.replace_all(r"[.\-\s]", "")    # separadores: 1.234-567 -> 1234567
            .str.to_uppercase()
    )


def _clave_email(expr):
    """Normaliza email: minúsculas, sin espacios. Vacío -> null (no cruza)."""
    e = expr.cast(pl.Utf8).str.strip_chars().str.to_lowercase()
    return pl.when(e.str.contains("@")).then(e).otherwise(None)


def _verificar(df, n_esperado, etapa):
    """Un Silver de matrículas NUNCA puede tener más filas que el Bronze: cada
    fila es una matrícula real. Si un join duplica (llave repetida del lado
    derecho), esto lo corta acá en vez de dejar pasar matrículas infladas."""
    if df.height != n_esperado:
        signo = "+" if df.height > n_esperado else "-"
        raise SystemExit(
            f"\n  ERROR en '{etapa}': el número de matrículas cambió "
            f"{n_esperado:,} -> {df.height:,} ({signo}{abs(df.height - n_esperado):,}). "
            f"Alguna tabla del cruce tiene la llave repetida. Se aborta sin escribir."
        )
    return df


def _truncar_seg(expr: pl.Expr) -> pl.Expr:
    """Corta cualquier fracción de segundo (micro/nanosegundos) y deja la
    fecha en Datetime('ms') -- ms es la unidad de Parquet más chica que existe
    (no hay unidad 'segundos' en el spec), pero al truncar antes de castear el
    valor solo conserva año/mes/día/hora/minuto/segundo, sin resto. Se
    mantiene el día/hora/minuto/segundo real (necesarios para el desempate de
    'mejor lead' por Fecha_Creacion); solo se descarta la fracción de segundo,
    que nunca fue un dato de negocio real (viene de datetime.now() o de un
    datetime64[ns] de pandas)."""
    return expr.dt.truncate("1s").cast(pl.Datetime("ms"))


def _to_dt(df, col):
    """Asegura que una columna quede como Datetime(ms) sin fracción de
    segundo (parsea texto / castea Date / re-normaliza un Datetime que venga
    en otra precisión). Databricks no soporta TIMESTAMP(NANOS): si el Bronze
    trae la columna como Datetime('ns') (típico de un datetime64[ns] de
    pandas mal escrito a Parquet), hay que bajarla acá -- un cast(pl.Datetime)
    SIN unidad explícita no alcanza para eso, solo sirve para Date -> Datetime."""
    if col not in df.columns:
        return df
    dt = df.schema[col]
    if dt == pl.Utf8:
        df = df.with_columns(_truncar_seg(pl.col(col).str.to_datetime(strict=False)).alias(col))
    elif dt == pl.Date:
        df = df.with_columns(pl.col(col).cast(pl.Datetime("ms")))
    elif dt == pl.Datetime:
        df = df.with_columns(_truncar_seg(pl.col(col)).alias(col))
    return df


def _coalesce(df, name):
    """coalesce(valor_de_recibos, valor_existente) -> conserva en 'name'."""
    rec = f"{name}_rec"
    if rec in df.columns and name in df.columns:
        df = df.with_columns(pl.coalesce([pl.col(rec), pl.col(name)]).alias(name)).drop(rec)
    elif rec in df.columns:
        df = df.rename({rec: name})
    return df


# Llave comparable de programa: mayúsculas, sin tildes ni puntuación, sin palabras vacías ni
# el prefijo "Pregrado", "Esp."/"Mtr." expandidos. Antes este archivo tenía su propia copia;
# ahora es la MISMA que usan Contact Details Silver y Metas (Common/homologacion.py), para
# que el programa cruce igual desde cualquier fuente.
_clave_programa_txt = hom.clave_programa_txt
_clave_programa     = hom.expr_clave_programa


# ------------------------- fuentes -------------------------
def cargar_recibos(key):
    """1 fila por cliente (recibo más reciente) con cédula (NIF) y correo."""
    rec = leer_parquet_s3(key)
    if REC_ORDER_BY in rec.columns:
        rec = rec.sort(REC_ORDER_BY, descending=True)
    cols = [c for c in (JOIN_RIGHT, REC_CEDULA, REC_EMAIL) if c in rec.columns]
    rec = rec.select(cols)

    # APLICAR NORMALIZACIÓN ANTES DEL UNIQUE
    rec = rec.with_columns(_clave(pl.col(JOIN_RIGHT)).alias(JOIN_RIGHT))
    rec = rec.unique(subset=[JOIN_RIGHT], keep="first")

    ren = {JOIN_RIGHT: JOIN_LEFT}
    if REC_CEDULA in rec.columns:
        ren[REC_CEDULA] = "N_Cedula"
    if REC_EMAIL in rec.columns:
        ren[REC_EMAIL] = "Email_Recibos"
    return rec.rename(ren)


def cargar_contact_details(key, hasta: date | None = None):
    """Leads normalizados, con llave de cédula Y de email.

    Devuelve: __lid, __ced, __email, Fecha_Creacion (Datetime), ID_Origen,
    ID_Campana, Canal, Telefono, Id_Contacto, Origen_Referido.
    Las columnas opcionales que no existan en el parquet salen en null."""
    cd = leer_parquet_s3(key)
    cd = _to_dt(cd, CD_FECHA_CREACION)

    faltan = [c for c in (CD_CEDULA, CD_FECHA_CREACION, CD_ORIGEN, CD_CAMPANA, CD_CANAL)
              if c not in cd.columns]
    if faltan:
        raise SystemExit(f"Contact Details no trae columnas obligatorias: {faltan}")

    if hasta is not None:
        cd = cd.filter(pl.col(CD_FECHA_CREACION).dt.date() < hasta)

    sel = [
        _clave(pl.col(CD_CEDULA)).alias("__ced"),
        pl.col(CD_FECHA_CREACION).alias("Fecha_Creacion"),
        pl.col(CD_ORIGEN).alias("ID_Origen"),
        pl.col(CD_CAMPANA).alias("ID_Campana"),
        pl.col(CD_CANAL).cast(pl.Utf8).alias("Canal"),
    ]
    if CD_EMAIL in cd.columns:
        sel.append(_clave_email(pl.col(CD_EMAIL)).alias("__email"))
    else:
        print(f"  [aviso] Contact Details no trae '{CD_EMAIL}': no habrá cruce por email")
        sel.append(pl.lit(None, dtype=pl.Utf8).alias("__email"))

    for alias, origen in CD_OPCIONALES.items():
        if origen in cd.columns:
            sel.append(pl.col(origen).cast(pl.Utf8).alias(alias))
        else:
            print(f"  [aviso] Contact Details no trae '{origen}': '{alias}' saldrá en null")
            sel.append(pl.lit(None, dtype=pl.Utf8).alias(alias))

    cd = cd.select(sel)
    # __ced vacía no debe cruzar (si no, todas las matrículas sin cédula
    # se pegarían entre sí)
    cd = cd.with_columns(
        pl.when(pl.col("__ced").str.len_chars() > 0).then(pl.col("__ced")).otherwise(None).alias("__ced")
    )
    cd = cd.filter(pl.col("__ced").is_not_null() | pl.col("__email").is_not_null())
    cd = cd.with_row_index("__lid")
    # ordenado por fecha desc: el "primer" valor no nulo será el más reciente
    return cd.sort("Fecha_Creacion", descending=True, nulls_last=True)


def calcular_conteos(cd):
    """# Veces en Inconcert Cédula y # Veces en Inconcert Email, por separado
    (el documento los define como dos conteos independientes)."""
    por_ced = (cd.filter(pl.col("__ced").is_not_null())
                 .group_by("__ced").agg(pl.len().alias("Veces_Cedula")))
    por_email = (cd.filter(pl.col("__email").is_not_null())
                   .group_by("__email").agg(pl.len().alias("Veces_Email")))
    return por_ced, por_email


COLS_LEAD = ["__mid", "__lid", "Fecha_Creacion", "ID_Origen", "ID_Campana",
             "Telefono", "Id_Contacto", "Origen_Referido", "Canal"]


def emparejar_leads(m_keys, cd):
    """Todos los leads que cruzan con cada matrícula, por cédula O por email
    (sección 4 del documento: 'una vez cruzado todo por Cédula y Email').
    Un mismo lead que cruce por ambas llaves cuenta una sola vez.

    Sin acotar por fecha todavía: eso lo hace procesar() justo después,
    quedándose solo con los leads creados el mismo día de Fecha_Contabilizacion
    o antes (un lead posterior a la factura no puede ser el origen de esta
    matrícula)."""
    p_ced = (m_keys.select("__mid", "__ced")
                   .filter(pl.col("__ced").is_not_null())
                   .join(cd, on="__ced", how="inner")
                   .select(COLS_LEAD))
    p_email = (m_keys.select("__mid", "__email")
                     .filter(pl.col("__email").is_not_null())
                     .join(cd, on="__email", how="inner")
                     .select(COLS_LEAD))
    return pl.concat([p_ced, p_email], how="vertical").unique(subset=["__mid", "__lid"])


def cruzar_fuente_contact_details(df, key, hasta: date | None = None):
    """Calcula conteos y cruces usando exclusivamente una fuente de leads."""
    cd = cargar_contact_details(key, hasta=hasta)
    return _cruzar_con_leads(df, cd)


def _cruzar_con_leads(df, cd):
    por_ced, por_email = calcular_conteos(cd)
    n = df.height
    df = (df.join(por_ced, on="__ced", how="left")
            .join(por_email, on="__email", how="left")
            .with_columns([
                pl.col("Veces_Cedula").fill_null(0),
                pl.col("Veces_Email").fill_null(0),
            ]))
    _verificar(df, n, "conteos por cédula / email")
    return df, emparejar_leads(df.select("__mid", "__ced", "__email"), cd)


def _sin_lead_previo(df, pares) -> pl.DataFrame:
    """Matrículas con fecha que no tienen ningún lead creado el día de la factura o antes."""
    con_previo = (pares.join(df.select("__mid", "Fecha_Contabilizacion"), on="__mid", how="inner")
                       .filter(pl.col("Fecha_Creacion").dt.date() <=
                               pl.col("Fecha_Contabilizacion").dt.date())
                       .select("__mid").unique())
    return (df.filter(pl.col("Fecha_Contabilizacion").is_not_null())
              .join(con_previo, on="__mid", how="anti"))


def cruzar_contact_details_por_periodo(df):
    """Enruta por fecha de factura; el histórico rescata las que no tienen lead.

    - Facturas anteriores al corte: solo leads históricos anteriores a él.
    - Facturas modernas (y sin fecha): Contact Details Consolidado, que empieza
      en el corte.
    - RESCATE (30-dic-2026): las modernas sin ningún lead previo a la factura se
      buscan además en el histórico anterior al corte (leads de 2022 y 2023).
      Antes quedaban sin canal y el CAC las mandaba a Otros. Las que ya tienen
      un lead previo no se tocan: conservan su canal. No hay leads repetidos
      entre fuentes porque el corte las separa por fecha de creación.

    El consolidado se libera antes de cargar el histórico, que se lee una vez.
    """
    antigua = (pl.col("Fecha_Contabilizacion").dt.date() < INICIO_CONTACT_MODERNO).fill_null(False)
    historicas = df.filter(antigua)
    modernas = df.filter(~antigua)
    print(f"      matrículas anteriores a {INICIO_CONTACT_MODERNO}: {historicas.height:,}"
          f" | modernas o sin fecha: {modernas.height:,}")

    conteos, pares = [], []
    rescate = modernas.clear()
    if modernas.height or not historicas.height:
        mod, pares_mod = cruzar_fuente_contact_details(modernas, KEY_CONTACT)
        rescate = _sin_lead_previo(mod, pares_mod)
        conteos.append(mod)
        pares.append(pares_mod)

    if historicas.height or rescate.height:
        cd = cargar_contact_details(KEY_CONTACT_HISTORICO, hasta=INICIO_CONTACT_MODERNO)
        if historicas.height:
            hist, pares_hist = _cruzar_con_leads(historicas, cd)
            conteos.append(hist)
            pares.append(pares_hist)
        if rescate.height:
            res, pares_res = _cruzar_con_leads(
                rescate.drop("Veces_Cedula", "Veces_Email"), cd)
            print(f"      modernas sin lead previo: {rescate.height:,} | rescatadas con el "
                  f"histórico: {pares_res['__mid'].n_unique():,}")
            # Los conteos se suman: son leads de fechas distintas.
            extra = res.select("__mid", pl.col("Veces_Cedula").alias("_vc"),
                               pl.col("Veces_Email").alias("_ve"))
            conteos[0] = (conteos[0].join(extra, on="__mid", how="left")
                          .with_columns(
                              (pl.col("Veces_Cedula") + pl.col("_vc").fill_null(0)).alias("Veces_Cedula"),
                              (pl.col("Veces_Email") + pl.col("_ve").fill_null(0)).alias("Veces_Email"))
                          .drop("_vc", "_ve"))
            pares.append(pares_res)

    con_conteos = pl.concat(conteos).sort("__mid")
    _verificar(con_conteos, df.height, "unión de períodos de Contact Details")
    return con_conteos, pl.concat(pares)


def resumen_leads(pairs):
    """Fecha mínima / máxima de ingreso Inconcert por matrícula."""
    return pairs.group_by("__mid").agg(
        pl.col("Fecha_Creacion").min().alias("Fecha_Minima_Ingreso"),
        pl.col("Fecha_Creacion").max().alias("Fecha_Maxima_Ingreso"),
    )


def campos_primer_cruce(pairs):
    """Campos del 'primer cruce': se toma el lead más reciente ANTES de la
    factura (pairs ya viene acotado a Fecha_Creacion <= Fecha_Contabilizacion),
    y por campo el primer valor no nulo (mismo criterio que ya se usaba para el
    teléfono)."""
    p = pairs.sort(["Fecha_Creacion", "__lid"], descending=[True, False], nulls_last=True)
    return (p.group_by("__mid", maintain_order=True)
             .agg([
                 pl.col("ID_Origen").drop_nulls().first().alias("ID_Origen_Primer_Cruce"),
                 pl.col("ID_Campana").drop_nulls().first().alias("ID_Campania_Primer_Cruce"),
                 pl.col("Telefono").drop_nulls().first().alias("Telefono_Primer_Cruce"),
                 pl.col("Id_Contacto").drop_nulls().first().alias("Id_Primer_Cruce"),
                 pl.col("Origen_Referido").drop_nulls().first().alias("Origen_Referido_Primer_Cruce"),
             ]))


def mejor_lead(pairs, fechas):
    """OUTER APPLY: por cada matrícula, el lead que coincide con la Fecha de
    Validación de Ingreso (sección 7 del documento). Orden: 1) coincidencia
    exacta, 2) más cercano en días, 3) más reciente, 4) orden original.

    OJO: el documento solo contempla la coincidencia exacta. El desempate por
    cercanía es una extensión de este script; las filas donde NO hubo
    coincidencia exacta quedan marcadas con Coincide_Fecha = 0."""
    p = pairs.join(fechas, on="__mid", how="left")
    p = p.with_columns([
        (pl.col("Fecha_Creacion") == pl.col("Fecha_Validacion_Ingreso"))
            .cast(pl.Int8).alias("__exact"),
        (pl.col("Fecha_Creacion") - pl.col("Fecha_Validacion_Ingreso"))
            .dt.total_days().abs().alias("__absdays"),
    ])
    p = p.sort(
        by=["__mid", "__exact", "__absdays", "Fecha_Creacion", "__lid"],
        descending=[False, True, False, True, False],
        nulls_last=True,
    )
    return (
        p.group_by("__mid", maintain_order=True)
         .first()
         .select([
             "__mid",
             "Fecha_Creacion",
             pl.col("ID_Origen").alias("ID_Origen_Final"),
             pl.col("ID_Campana").alias("ID_Campania_Final"),
             pl.col("Telefono").alias("Telefono_Final"),
             pl.col("Id_Contacto").alias("Id_Final"),
             pl.col("Origen_Referido").alias("Origen_Referido_Final"),
             pl.col("Canal").alias("Canal_Final"),
         ])
    )


def cargar_calendario(key) -> pl.DataFrame:
    """Fecha -> Cohorte_Fecha, desde el mismo Calendario que usa el resto del
    pipeline. Left join (no se descartan matrículas sin cohorte; quedan con
    Cohorte_Fecha null y por lo tanto Estado = 'Sin Info')."""
    cal = leer_parquet_s3(key)
    return (
        cal.select(
            pl.col("Fecha").cast(pl.Date, strict=False).alias("_fecha"),
            pl.col("Cohorte_Fecha").cast(pl.Date, strict=False),
        )
        .filter(pl.col("_fecha").is_not_null())
        .unique(subset=["_fecha"], keep="first")
    )


def cargar_dim_programas():
    """Catálogo canónico de programas -> (k_prog, Programa, Orden_Programa). Es el MISMO que
    usan Contact Details Silver y Metas (Common/homologacion.py: Dim_Programas +
    Dim_Programas_Matriculas + ALIAS_PROGRAMAS). None si no se pudo cargar -- en ese caso
    Programa = Programa_Base, como antes."""
    try:
        catalogo = hom.catalogo_programas(s3=s3)
    except Exception as e:
        print(f"  [aviso] no se pudo cargar el catálogo de programas ({e}); "
              f"Programa = Programa_Base")
        return None
    return catalogo.select(["k_prog", "Programa", "Orden_Programa"])


def cargar_estado_programas(path: str):
    """Historico Metas.xlsx, hoja "Cohorte" -> tabla (k_prog, Cohorte_Fecha,
    Estado) con Estado en {"Activo", "No Activo"}, leyendo directo el campo
    "ACTIVO LEADS" que ya calcula Growth ahí mismo (ACTIVO -> Activo,
    NO ACTIVO -> No Activo, vacío -> se descarta). También devuelve el
    conjunto de Cohorte_Fecha que la hoja SÍ cubre (para distinguir 'no está
    en la tabla' de 'la cohorte ni siquiera aparece en Historico Metas' más
    adelante, en procesar()).

    Devuelve (tabla, cohortes_cubiertas).
    """
    vacio = pl.DataFrame(schema={"k_prog": pl.Utf8, "Cohorte_Fecha": pl.Date, "Estado": pl.Utf8})
    if not os.path.exists(path):
        print(f"  [aviso] no existe {path}; Estado quedará 'Sin Info' para todo")
        return vacio, set()

    df = pl.read_excel(path, sheet_name=HOJA_HISTORICO_METAS)
    faltan = [c for c in (COL_HM_COHORTE, COL_HM_PROGRAMA, COL_HM_ACTIVO) if c not in df.columns]
    if faltan:
        print(f"  [aviso] {path} (hoja '{HOJA_HISTORICO_METAS}') no trae {faltan}; "
              f"Estado quedará 'Sin Info' para todo")
        return vacio, set()

    alias = {_clave_programa_txt(k): _clave_programa_txt(v)
             for k, v in ALIAS_PROGRAMAS.items()}

    df = df.with_columns(
        pl.col(COL_HM_COHORTE).cast(pl.Date, strict=False).alias("Cohorte_Fecha")
    )
    cohortes_cubiertas = set(df["Cohorte_Fecha"].drop_nulls().to_list())

    estado_raw = pl.col(COL_HM_ACTIVO).cast(pl.Utf8).str.strip_chars().str.to_uppercase()
    tabla = (
        df.select(
            pl.col(COL_HM_PROGRAMA).cast(pl.Utf8).alias("_prog"),
            pl.col("Cohorte_Fecha"),
            pl.when(estado_raw == "ACTIVO").then(pl.lit("Activo"))
              .when(estado_raw == "NO ACTIVO").then(pl.lit("No Activo"))
              .otherwise(None)
              .alias("Estado"),
        )
        .filter(pl.col("_prog").is_not_null() & pl.col("Cohorte_Fecha").is_not_null()
                & pl.col("Estado").is_not_null())
        .with_columns(_clave_programa("_prog").replace(alias).alias("k_prog"))
        .select("k_prog", "Cohorte_Fecha", "Estado")
        .unique(subset=["k_prog", "Cohorte_Fecha"], keep="first")
    )
    print(f"      Historico Metas (Cohorte): {tabla.height:,} combinaciones programa+cohorte "
          f"({(tabla['Estado'] == 'Activo').sum():,} Activo, "
          f"{(tabla['Estado'] == 'No Activo').sum():,} No Activo)")
    return tabla, cohortes_cubiertas


# ------------------------- fecha de validación -------------------------
def expr_fecha_validacion():
    """Sección 6 del documento — Fecha Validación Ingreso.

    Devuelve (expr_fecha, expr_estado).

      0 coincidencias (cédula = 0 y email = 0)      -> vacío / 'Sin Coincidencia'
      exactamente 1 coincidencia                    -> Fecha máxima
      varias coincidencias:
        3.3 alguna fecha posterior a la factura     -> 'Revisar Fecha Creación Inconcert'
        3.1 mínima y máxima dentro de la ventana    -> MIN (primer contacto)
        3.2 alguna fecha anterior al rango 3 meses  -> MAX (contacto más cercano a la venta)
        4   nada de lo anterior                     -> 'Verificar'

    NOTA sobre el orden: el documento numera 3.1, 3.2 y 3.3, pero 3.1 y 3.3 se
    solapan cuando una fecha es EXACTAMENTE igual a la fecha de contabilización
    (3.1 la admite con <=, 3.3 la marca con >=). Acá 3.3 se evalúa primero pero
    en sentido ESTRICTO (> factura), así que la igualdad cae en 3.1 y no se
    pierde ninguna matrícula del mismo día. Si el negocio prefiere lo contrario,
    cambiar `>` por `>=` en `posterior`.

    NOTA sobre 'posterior' (3.3): Fecha_Minima/Maxima_Ingreso salen de TODOS
    los cruces por cédula/email (pairs_todos en procesar()), sin filtrar por
    fecha -- a propósito, para que sigan siendo informativas aunque el único
    lead encontrado sea posterior a la matrícula. Por eso esta rama SÍ se
    dispara en ese caso (no es una red de seguridad rara): marca
    'Revisar Fecha Creación Inconcert' y deja Fecha_Validacion_Ingreso (y por
    lo tanto Fecha_Final) en null, que es lo correcto -- un lead posterior no
    puede ser el origen de esta matrícula, aunque sí quede registrada su fecha
    en Fecha_Minima/Maxima_Ingreso y en Fecha_Creacion (ver mejor_lead() /
    procesar() paso 7).
    """
    v_ced   = pl.col("Veces_Cedula").fill_null(0)
    v_email = pl.col("Veces_Email").fill_null(0)
    f_min   = pl.col("Fecha_Minima_Ingreso")
    f_max   = pl.col("Fecha_Maxima_Ingreso")
    f_fact  = pl.col("Fecha_Contabilizacion")
    f_rango = pl.col("Fecha_Rango_3_Meses")

    sin_coincidencia = (v_ced == 0) & (v_email == 0)
    una_sola         = (v_ced <= 1) & (v_email <= 1) & ((v_ced + v_email) >= 1)

    # Comparación por FECHA calendario, no por datetime exacto: Fecha_Contabilizacion
    # siempre trae hora 00:00:00, así que comparar el datetime completo marcaría
    # como "posterior" cualquier lead del MISMO día con hora > medianoche.
    f_min_d, f_max_d = f_min.dt.date(), f_max.dt.date()
    f_fact_d, f_rango_d = f_fact.dt.date(), f_rango.dt.date()

    posterior  = (f_min_d > f_fact_d) | (f_max_d > f_fact_d)            # 3.3 (estricto)
    dentro_min = (f_min_d > f_rango_d) & (f_min_d <= f_fact_d)
    dentro_max = (f_max_d > f_rango_d) & (f_max_d <= f_fact_d)
    ambas_dentro = dentro_min & dentro_max                              # 3.1
    alguna_antigua = (f_min_d < f_rango_d) | (f_max_d < f_rango_d)      # 3.2

    nulo_dt = pl.lit(None, dtype=pl.Datetime)

    # OJO: 'posterior' se evalúa ANTES que 'una_sola'. Ahora que Fecha_Minima/
    # Maxima_Ingreso salen de TODOS los cruces (pairs_todos, sin filtrar por
    # fecha -- ver procesar() paso 4), una "única coincidencia" puede ser
    # justo esa que es posterior a la matrícula. Si 'una_sola' se evaluara
    # primero (como en el orden original, pensado para f_max ya acotado a
    # <= Fecha_Contabilizacion), esa fecha inválida se colaría como
    # Fecha_Validacion_Ingreso / Fecha_Final. El principio de 3.3 -- un lead
    # posterior no puede ser el origen de esta matrícula -- aplica sin
    # importar cuántas coincidencias haya en total.
    fecha = (
        pl.when(sin_coincidencia | f_max.is_null()).then(nulo_dt)
          .when(posterior).then(nulo_dt)
          .when(una_sola).then(f_max)
          .when(ambas_dentro).then(f_min)
          .when(alguna_antigua).then(f_max)
          .otherwise(nulo_dt)
    )
    estado = (
        pl.when(sin_coincidencia | f_max.is_null()).then(pl.lit(EV_SIN_COINCIDENCIA))
          .when(posterior).then(pl.lit(EV_REVISAR))
          .when(una_sola).then(pl.lit(EV_OK))
          .when(ambas_dentro).then(pl.lit(EV_OK))
          .when(alguna_antigua).then(pl.lit(EV_OK))
          .otherwise(pl.lit(EV_VERIFICAR))
    )
    return fecha, estado


# ------------------------- pipeline -------------------------
def procesar(df, recibos, calendario, dim_programas, estado_programas):
    tabla_estado, cohortes_cubiertas = estado_programas

    # -1) renombrar encabezados a los nombres del view
    df = df.rename({k: v for k, v in RENAME_MATRICULAS.items()
                    if k in df.columns and v not in df.columns})

    # Mantener el esquema también al reprocesar Bronze históricos.
    df = df.with_columns([
        (pl.col(nombre) if nombre in df.columns else pl.lit(None))
        .cast(tipo, strict=False).alias(nombre)
        for nombre, tipo in (("Descuento_Convenio", pl.Utf8), ("Valor_Dcto_Convenio", pl.Float64))
    ])

    # 0) dedup de matrículas (no-op si ya viene limpio)
    if DEDUP_MATRICULAS:
        keys = [k for k in DEDUP_KEYS if k in df.columns]
        if keys:
            df = df.unique(subset=keys, keep="first")

    # 1) cruce con recibos -> N_Cedula, Email_Recibos
    #    recibos ya viene con 1 fila por __key (ver cargar_recibos). Si llega sin
    #    __key (recibos armado a mano), se normaliza y deduplica acá: el join
    #    NUNCA debe hacerse contra una tabla con la llave repetida.
    n = df.height
    if "__key" not in recibos.columns:
        col = JOIN_LEFT if JOIN_LEFT in recibos.columns else JOIN_RIGHT
        recibos = (recibos.with_columns(_clave(pl.col(col)).alias("__key"))
                          .drop(col)
                          .unique(subset=["__key"], keep="first"))
    df = df.with_columns(_clave(pl.col(JOIN_LEFT)).alias("__key"))
    df = df.join(recibos, on="__key", how="left", suffix="_rec").drop("__key")
    _verificar(df, n, "cruce con recibos")
    df = _coalesce(df, "N_Cedula")
    df = _coalesce(df, "Email_Recibos")

    # 2) preparar fechas y llaves de cruce; descartar columnas a recalcular
    df = _to_dt(df, "Fecha_Contabilizacion")
    df = df.with_columns([
        pl.when(_clave(pl.col("N_Cedula")).str.len_chars() > 0)
          .then(_clave(pl.col("N_Cedula"))).otherwise(None).alias("__ced"),
        (_clave_email(pl.col("Email_Recibos")) if "Email_Recibos" in df.columns
         else pl.lit(None, dtype=pl.Utf8)).alias("__email"),
    ])
    df = df.drop([c for c in COMPUTED_COLS if c in df.columns])
    df = df.with_row_index("__mid")

    # 3) conteos independientes por cédula y por email
    n = df.height
    df, pairs_todos = cruzar_contact_details_por_periodo(df)

    # 4) leads emparejados (cédula O email): dos vistas con propósitos distintos.
    #      - pairs_todos: TODOS los cruces, sin filtrar por fecha. Alimenta
    #        Fecha_Minima/Maxima_Ingreso (y, más abajo, Fecha_Creacion) para que
    #        esos campos sigan siendo informativos aunque el único lead
    #        encontrado sea posterior a la matrícula -- "hubo con quién
    #        enlazarse" no debe depender de si esa fecha sirve para atribuir.
    #      - pairs: acotados a creados el mismo día de Fecha_Contabilizacion o
    #        antes. Es la única fuente para "primer cruce" y para el "mejor
    #        lead" (paso 7): la atribución de origen/canal/Id_Final/Fecha_Final
    #        NUNCA puede salir de un lead posterior a la factura (normalmente
    #        es un reingreso a la base para otro programa) -- ver
    #        expr_fecha_validacion() para cómo la rama "posterior" ya deja
    #        Fecha_Validacion_Ingreso en null en ese caso.
    pairs = (pairs_todos
                .join(df.select(["__mid", "Fecha_Contabilizacion"]), on="__mid", how="left")
                .filter(pl.col("Fecha_Creacion").dt.date() <=
                        pl.col("Fecha_Contabilizacion").dt.date())
                .drop("Fecha_Contabilizacion"))
    df = df.join(resumen_leads(pairs_todos), on="__mid", how="left")
    df = df.join(campos_primer_cruce(pairs), on="__mid", how="left")
    _verificar(df, n, "min/max y campos del primer cruce")

    # 5) ventana de 90 días
    df = df.with_columns(
        pl.when(pl.col("Fecha_Contabilizacion").is_null())
          .then(None)
          .otherwise(pl.col("Fecha_Contabilizacion").dt.offset_by("-90d"))
          .alias("Fecha_Rango_3_Meses")
    )

    # 6) Fecha Validación Ingreso + estado de la validación
    f_val, e_val = expr_fecha_validacion()
    df = df.with_columns([
        f_val.alias("Fecha_Validacion_Ingreso"),
        e_val.alias("Estado_Validacion"),
    ])

    # 7) OUTER APPLY: lead que coincide con la fecha validada -> campos finales
    best = mejor_lead(pairs, df.select(["__mid", "Fecha_Validacion_Ingreso"]))
    df = df.join(best, on="__mid", how="left")
    _verificar(df, n, "mejor lead (OUTER APPLY)")
    df = df.drop("__mid")

    # Fecha_Creacion es informativa, no de atribución: si no hubo lead válido
    # (pre-matrícula) para el OUTER APPLY de arriba, se rellena igual con la
    # fecha del cruce más reciente aunque sea posterior a la matrícula
    # (Fecha_Maxima_Ingreso, ya calculada sobre pairs_todos en el paso 4).
    # A diferencia de esto, ID_Origen_Final/ID_Campania_Final/Telefono_Final/
    # Id_Final/Origen_Referido_Final/Canal_Final/Fecha_Final SÍ deben quedar
    # vacíos en ese caso: son de atribución y un lead posterior no es su origen.
    df = df.with_columns(
        pl.coalesce([pl.col("Fecha_Creacion"), pl.col("Fecha_Maxima_Ingreso")])
          .alias("Fecha_Creacion")
    )

    # 8) derivadas + compatibilidad con el view actual + ETL_Load_Date
    df = df.with_columns([
        pl.col("Fecha_Validacion_Ingreso").alias("Fecha_Ingreso_Calculada"),
        pl.col("Fecha_Validacion_Ingreso").alias("Fecha_Final"),
        pl.col("ID_Origen_Final").alias("ID_Origen"),
        pl.col("ID_Campania_Final").alias("ID_Campania"),
        pl.col("Telefono_Primer_Cruce").alias("Telefono"),
        pl.col("Canal_Final").alias("Canal"),
        (pl.col("Fecha_Creacion") == pl.col("Fecha_Validacion_Ingreso"))
            .fill_null(False).cast(pl.Int8).alias("Coincide_Fecha"),
        pl.lit(datetime.now()).alias("ETL_Load_Date"),
    ])
    df = df.with_columns(pl.col("Coincide_Fecha").alias("Tiene_Coincidencia"))
    df = df.drop(["__ced", "__email"])

    # 9) columnas calculadas de fecha y nombre normalizado
    f = pl.col("Fecha_Contabilizacion")
    df = df.with_columns([
        f.dt.day().alias("Dia"),
        f.dt.month().alias("Mes"),
        f.dt.year().alias("Anio"),
        pl.when(f.is_null()).then(None)
          .otherwise(f.dt.strftime("%m-%Y")).alias("Mes_Anio"),
        (pl.col("Nombres").cast(pl.Utf8).fill_null("") + pl.lit(" ") +
         pl.col("Apellidos").cast(pl.Utf8).fill_null(""))
            .str.to_uppercase()
            .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
            .str.replace_all(r"[^A-Z0-9]", "")
            .alias("Nombre_Sin_Espacios"),
    ])

    # 10) Programa estandarizado / Orden Programa (si hay Dim_Programas)
    df = df.with_columns(_clave_programa("Programa_Base").alias("_k_prog"))
    if dim_programas is not None:
        n = df.height
        df = (df.join(dim_programas, left_on="_k_prog", right_on="k_prog", how="left")
                .with_columns(pl.coalesce([pl.col("Programa"),
                                           pl.col("Programa_Base")]).alias("Programa")))
        _verificar(df, n, "cruce con Dim_Programas")
    else:
        df = df.with_columns([
            pl.col("Programa_Base").alias("Programa"),
            pl.lit(None, dtype=pl.Int64).alias("Orden_Programa"),
        ])

    # 11) Cohorte_Fecha (desde Calendario, por Fecha_Contabilizacion) y Estado.
    #     Left join: una matrícula sin match en el Calendario queda con
    #     Cohorte_Fecha null.
    #     Estado tiene 3 valores:
    #       Activo     -> Cohorte_Fecha <= mayo 2025 (forzado, ver
    #                     CORTE_ACTIVO_OBLIGATORIO), o Historico Metas marca
    #                     esa combinación programa+cohorte como "ACTIVO" en
    #                     la columna "ACTIVO LEADS"
    #       No Activo  -> Cohorte_Fecha > mayo 2025 Y Historico Metas SÍ trae
    #                     esa cohorte y ese programa, pero marcados
    #                     "NO ACTIVO"
    #       Sin Info   -> Cohorte_Fecha > mayo 2025 y no se puede juzgar: la
    #                     combinación programa+cohorte no aparece en
    #                     Historico Metas, o el campo "ACTIVO LEADS" viene
    #                     vacío. Distinto de "confirmamos que no está activo"
    #                     -- mismo criterio que consolidar_leads.py.
    n = df.height
    df = df.with_columns(
        pl.col("Fecha_Contabilizacion").cast(pl.Date, strict=False).alias("_fecha")
    ).join(calendario, on="_fecha", how="left").drop("_fecha")
    _verificar(df, n, "cruce con Calendario")

    df = (df.join(tabla_estado, left_on=["_k_prog", "Cohorte_Fecha"],
                  right_on=["k_prog", "Cohorte_Fecha"], how="left")
            .with_columns(pl.col("Estado").fill_null("Sin Info"))
            .with_columns(
                pl.when(pl.col("Cohorte_Fecha") <= CORTE_ACTIVO_OBLIGATORIO)
                  .then(pl.lit("Activo"))
                  .otherwise(pl.col("Estado"))
                  .alias("Estado")
            )
            .drop("_k_prog"))
    _verificar(df, n, "cruce con Historico Metas (Cohorte)")

    cols = [c for c in COLUMNAS_BASE if c not in QUITAR_SALIDA]

    faltan = [c for c in cols if c not in df.columns]
    if faltan:
        df = df.with_columns([pl.lit(None).alias(c) for c in faltan])

    return df.select(cols)


def _normalizar_datetimes_seg(df: pl.DataFrame) -> pl.DataFrame:
    """Red de seguridad final: TODA columna de fecha sale como Datetime('ms'),
    sin excepciones.

      - Datetime (venga de donde venga -- Contact Details, un Bronze viejo
        escrito en ns, etc.): queda solo con año/mes/día/hora/minuto/segundo,
        sin fracción de segundo, en Datetime('ms') -- la unidad de Parquet más
        chica que existe. Esto además evita TIMESTAMP(NANOS), que Databricks
        no soporta.
      - Date (fecha pura, sin hora -- hoy solo Cohorte_Fecha, que sale así del
        Calendario y de Historico Metas): se sube a Datetime('ms') con hora
        00:00:00. Sin esto quedaba como DATE32 en el Parquet y era la única
        columna de fecha del Silver con un tipo distinto al resto.

    Se aplica por tipo, no por lista de nombres: si mañana aparece otra
    columna de fecha, entra sola."""
    a_datetime = [c for c, dt in df.schema.items() if dt == pl.Datetime]
    a_date     = [c for c, dt in df.schema.items() if dt == pl.Date]
    if a_datetime:
        df = df.with_columns([_truncar_seg(pl.col(c)).alias(c) for c in a_datetime])
    if a_date:
        print(f"      Date -> Datetime('ms'): {a_date}")
        df = df.with_columns([pl.col(c).cast(pl.Datetime("ms")).alias(c) for c in a_date])
    return df


# ------------------------- upload -------------------------
def subir_a_silver(df: pl.DataFrame, key_silver: str, backup_prefix: str, nombre_backup: str):
    """Backup del Silver existente (si hay) y sobrescritura atómica con el nuevo cálculo completo."""
    df = _normalizar_datetimes_seg(df)

    if GUARDAR_LOCAL:
        destino = ruta_local(key_silver)
        destino.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(destino, compression="snappy")
        print(f"\n[6/6] [LOCAL] Guardado en {destino}  ({df.height:,} filas)")
        return

    print("\n[6/6] Subiendo a Silver en S3...")

    if HACER_BACKUP and s3_key_exists(key_silver):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_key = f"{backup_prefix}/{nombre_backup}_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": key_silver})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")

    buf = io.BytesIO()
    df.write_parquet(buf, compression="snappy")
    nuevo_bytes = buf.getvalue()

    try:
        s3.put_object(Bucket=S3_BUCKET, Key=key_silver, Body=nuevo_bytes)
    except Exception as e:
        print(f"\n  ERROR subiendo parquet a Silver: {e}")
        raise SystemExit(1)

    print(f"      s3://{S3_BUCKET}/{key_silver}")
    print(f"      Tamaño: {len(nuevo_bytes)/1024/1024:.1f} MB")


# ------------------------- homologación de Canal -------------------------
# Pendientes 1 y 2 del documento "Pendientes_Homologacion_Canal_S3.docx". Va al final de
# Silver, ANTES de subir a S3: así la corrección sobrevive a cada regeneración del parquet
# y deja de depender de correr a mano un script aparte sobre el archivo ya subido.
#
# Canal / Canal_Final llegan desde Contact Details (CD_CANAL), que ya pasa por la misma
# homologación en su propio Silver; se vuelve a aplicar acá porque el paso es idempotente y
# porque esta tabla también arrastra valores del Excel de matrículas.
PARES_ORIGEN_CANAL = [("ID_Origen", "Canal"), ("ID_Origen_Final", "Canal_Final")]
COLUMNAS_CANAL     = ["Canal", "Canal_Final"]


def homologar_canal_matriculas(df: pl.DataFrame) -> pl.DataFrame:
    df, cambios = hom.homologar_canal_completo(
        df,
        columnas=COLUMNAS_CANAL,
        pares_origen=PARES_ORIGEN_CANAL,
        fecha_col="Fecha_Creacion",
        etiqueta="Matriculas Silver",
    )
    print(f"      total filas con Canal corregido: {cambios:,}")
    return df


# ------------------------- orquestación -------------------------
def ejecutar_silver_matriculas(key_bronze: str, key_silver: str, backup_prefix: str,
                               nombre_backup: str, etiqueta: str) -> None:
    """Corre el pipeline Bronze -> Silver completo (recibos, contact details,
    calendario, Dim_Programas, Historico Metas hoja Cohorte) para un Bronze de
    matrículas dado y sube el resultado a `key_silver`. Usan esto tanto
    matriculas_silver.py (grano Cohorte) como matriculas_mes_silver.py (grano
    Mes) -- misma regla de negocio, distinto Bronze de entrada."""
    print("[1/6] Descargando Bronze desde S3...")
    recibos = cargar_recibos(KEY_RECIBOS)
    bronze  = leer_parquet_s3(key_bronze)

    print("\n[1b/6] Cargando Calendario, Dim_Programas e Historico Metas (Cohorte)...")
    calendario = cargar_calendario(KEY_CALENDARIO)
    print(f"      Calendario: {calendario.height:,} fechas mapeadas a cohorte")
    dim_programas = cargar_dim_programas()
    estado_programas = cargar_estado_programas(RUTA_HISTORICO_METAS)
    tabla_estado, cohortes_cubiertas = estado_programas
    print(f"      Cohortes cubiertas por Historico Metas: {len(cohortes_cubiertas)} "
          f"({min(cohortes_cubiertas) if cohortes_cubiertas else '-'} .. "
          f"{max(cohortes_cubiertas) if cohortes_cubiertas else '-'})")

    print("\n[2/6] Aplicando transformaciones Silver...")
    resultado = procesar(bronze, recibos, calendario,
                         dim_programas, estado_programas)
    print(f"      {resultado.height:,} filas, {resultado.width} cols")

    # Red de seguridad final: el Silver jamás puede traer más matrículas que el
    # Bronze. Puede traer MENOS (dedup), nunca más.
    if resultado.height > bronze.height:
        raise SystemExit(
            f"\n  ERROR: el Silver quedó con {resultado.height:,} matrículas y el "
            f"Bronze tiene {bronze.height:,}. No se escribe nada."
        )
    if resultado.height < bronze.height:
        print(f"      (dedup: -{bronze.height - resultado.height:,} filas del Bronze)")

    print(f"      Estado_Validacion:\n{resultado.group_by('Estado_Validacion').len().sort('Estado_Validacion')}")
    print(f"      Estado (aperturas):\n{resultado.group_by('Estado').len().sort('Estado')}")

    sin_exacta = resultado.filter(
        pl.col("Fecha_Validacion_Ingreso").is_not_null() &
        (pl.col("Fecha_Creacion") != pl.col("Fecha_Validacion_Ingreso"))
    ).height
    if sin_exacta:
        print(f"      ! {sin_exacta:,} matrículas donde el lead final NO coincide exacto "
              f"con la fecha validada (se tomó el más cercano)")

    sin_fecha_final = resultado.filter(pl.col("Fecha_Final").is_null()).height
    if sin_fecha_final:
        print(f"      ! {sin_fecha_final:,} matrículas sin Fecha_Final "
              f"({sin_fecha_final / resultado.height:.1%}) -- ver Estado_Validacion arriba")

    sin_cohorte = resultado.filter(pl.col("Cohorte_Fecha").is_null()).height
    if sin_cohorte:
        print(f"      ! {sin_cohorte:,} matrículas sin Cohorte_Fecha "
              f"(fecha fuera del Calendario) -> quedan en Estado='Sin Info'")

    print("\n[5b/6] Homologando Canal (escritura canónica + reglas de ID_Origen)...")
    resultado = homologar_canal_matriculas(resultado)

    subir_a_silver(resultado, key_silver, backup_prefix, nombre_backup)

    destino_final = (str(ruta_local(key_silver))
                     if GUARDAR_LOCAL else f"s3://{S3_BUCKET}/{key_silver}")
    print(f"\n{'='*65}")
    print(f"  {etiqueta}    : COMPLETO ✓")
    print(f"  Filas                : {resultado.height:,}")
    print(f"  Destino              : {destino_final}")
    print(f"{'='*65}")
