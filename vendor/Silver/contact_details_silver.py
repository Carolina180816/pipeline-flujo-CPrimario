"""
====================================================================================================
SILVER — Contact Details  (Pipeline Orquestado / Silver / contact_details_silver.py)
====================================================================================================
DESCRIPTION: Toma los dos parquet CRUDOS que sube Bronze/contact_details_bronze.py y calcula
todo lo que Bronze deliberadamente no calcula:

  1. Canal (cascada de patrones sobre ID de origen / ConversionDetail, documento Evolutivo),
     Programa y Nivel Academico estandarizados (Dim_Programas), CH (Calendario), Datos
     Completos/Incompletos y Llave -- SOLO para las filas que llegan sin esto (histórico
     2022-2023). Las filas 2024+ ya traen estas columnas calculadas desde el Excel de origen
     y NO se tocan (mismo criterio que tenía el script original).

  2. Validación de registros (Ocurrencia_Identidad/Email/Telefono, Validacion_Identidad/
     Email/Telefono, Validacion_Final) -- sobre TODAS las filas de las dos salidas. Ocurrencias
     contadas DENTRO DE CADA MES, igual que en el Excel modelo (no compara un lead de julio
     contra uno de 2024). Lógica verificada al 100% contra el Contact_detail.parquet modelo de
     julio 2026 (92,926 de 92,926 filas).

Requiere, ya en S3, ANTES de correr esto:
  - Bronze/contact_details_bronze.py -> Bronze/Contact Details/Contact_Details_Consolidado.parquet
                                       -> Bronze/Contact Details/Historico_Leads.parquet

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL (mismo esquema en las dos salidas: 27 columnas de Bronze + 7 nuevas)
  Silver/Contact Details/Contact_Details_Consolidado.parquet   (seguimiento 2024-2026)
  Silver/Contact Details/Historico_Leads.parquet                (histórico 2022-2026)
----------------------------------------------------------------------------------------------------
  ... las 27 columnas de Bronze (ver Bronze/contact_details_bronze.py), completas para TODAS
      las filas en ambas salidas (el histórico ya no trae null en Programa/Canal/CH/etc.) ...
  Ocurrencia_Identidad   Int64   veces que la cédula aparece (válida) en el mismo mes
  Ocurrencia_Email       Int64   idem por email
  Ocurrencia_Telefono    Int64   idem por teléfono
  Validacion_Identidad   str     Registro Único | Primer Registro | Registro Repetido | null
  Validacion_Email       str     idem
  Validacion_Telefono    str     idem
  Validacion_Final       str     prioridad Repetido > Primero > Único

DEPENDENCIES (pip):
  - polars, boto3
====================================================================================================
"""

from __future__ import annotations

import io
import os
import re
import sys
import tempfile
import time
import unicodedata
import datetime as dt
from datetime import datetime
from pathlib import Path

import polars as pl

# Credenciales / región / bucket de AWS y homologación de Canal/Programa: archivos generales
# compartidos por todas las etapas (Pipeline Orquestado/Common/).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common import homologacion as hom  # noqa: E402
from Common.aws_config import (  # noqa: E402
    GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3, ruta_local,
    s3_key_exists,
)

# ============================== CONFIG — AWS / S3 ==============================
# S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE vienen del archivo general
# Common/aws_config.py. Acá solo las keys propias de esta etapa.

# --- Entradas: Bronze crudo (ver Bronze/contact_details_bronze.py) ---
S3_KEY_SEGUIMIENTO_BRONZE = "Marketing_y_Ventas/UMV/Bronze/Contact Details/Contact_Details_Consolidado.parquet"
S3_KEY_HISTORICO_BRONZE   = "Marketing_y_Ventas/UMV/Bronze/Contact Details/Historico_Leads.parquet"

# --- Entradas: dimensiones / referencia ---
# Dim_Programas / Dim_Programas_Matriculas: las keys están en Common/homologacion.py, que
# arma el catálogo canónico de programas compartido por todas las etapas.
S3_KEY_CALENDARIO        = "Marketing_y_Ventas/UMV/Dim/Calendario/Calendario.parquet"
S3_KEY_CONVERSION_DETAIL = "Marketing_y_Ventas/UMV/Bronze/ConversionDetail/ConversionsDetail.parquet"

# --- Salidas: Silver calculado ---
S3_KEY_SEGUIMIENTO_SILVER = "Marketing_y_Ventas/UMV/Silver/Contact Details/Contact_Details_Consolidado.parquet"
S3_KEY_HISTORICO_SILVER   = "Marketing_y_Ventas/UMV/Silver/Contact Details/Historico_Leads.parquet"

# Copias locales opcionales (auditoría / debug). Poné en None para no escribirlas.
SALIDA_SEGUIMIENTO_LOCAL = "./Contact_Details_Consolidado.parquet"
SALIDA_HISTORICO_LOCAL   = "./Historico_Leads.parquet"

S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Silver/Contact Details/_backups"

# Los timeouts de boto3 (connect/read + reintentos) también salen de Common/aws_config.py:
# sin ellos, si la conexión se traba a mitad de una descarga grande
# (Historico_Leads.parquet pesa ~125MB, el archivo más pesado de todo el pipeline), boto3
# puede quedarse esperando indefinidamente sin ningún error visible en vez de fallar.
s3 = cliente_s3()


def leer_parquet_s3(key: str) -> pl.DataFrame:
    """Baja a disco con download_file y lee de ahi.

    Antes era get_object(...)["Body"].read(): una lectura de un solo hilo que
    en esta red va a ~40 KB/s -- 37 MINUTOS para 90 MB, y el Historico pesa
    135 MB mas. Por eso la etapa se cortaba a mitad (11-nov-2026) y dejaba el
    parquet del workspace con el bronze crudo. download_file usa el
    TransferManager de boto3 (multiparte, concurrente) y tarda segundos.
    Se baja a un temporal en vez de a memoria para no sostener el archivo
    entero dos veces (bytes + DataFrame) mientras polars lo parsea.
    """
    t0 = time.time()
    size_mb = s3.head_object(Bucket=S3_BUCKET, Key=key)["ContentLength"] / 1024 / 1024
    print(f"      descargando s3://{S3_BUCKET}/{key}  ({size_mb:,.1f} MB) ...")
    tmp = Path(tempfile.gettempdir()) / f"_cds_{abs(hash(key)):x}.parquet"
    try:
        s3.download_file(S3_BUCKET, key, str(tmp))
        df = pl.read_parquet(tmp)
    finally:
        tmp.unlink(missing_ok=True)
    print(f"      leído s3://{S3_BUCKET}/{key}  ({df.height:,} filas, {time.time()-t0:,.1f}s)")
    return df


def subir_a_s3(df: pl.DataFrame, key: str, etiqueta: str) -> None:
    if GUARDAR_LOCAL:
        destino = ruta_local(key)
        destino.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(destino, compression="zstd", statistics=True)
        print(f"      [LOCAL] {etiqueta} -> {destino}  ({df.height:,} filas)")
        return

    print(f"      Subiendo {etiqueta} a s3://{S3_BUCKET}/{key} ...")
    if HACER_BACKUP and s3_key_exists(key):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre = Path(key).stem
        backup_key = f"{S3_BACKUP_PREFIX}/{nombre}_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": key})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")

    buf = io.BytesIO()
    df.write_parquet(buf, compression="zstd", statistics=True)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buf.getvalue())
    print(f"      [OK] s3://{S3_BUCKET}/{key}  ({df.height:,} filas)")


# ============================== CONFIG — Dim_Programas ==============================
# El catálogo (llave -> nombre canónico + nivel) lo arma Common/homologacion.py a partir de
# Dim_Programas + Dim_Programas_Matriculas + ALIAS_PROGRAMAS: el MISMO que usan Matrículas
# Silver y Metas, para que el programa salga escrito igual en todas las tablas.
PROGRAMA_NO_MAPEADO = hom.PROGRAMA_NO_MAPEADO   # programa crudo que no cruza con el catálogo
NIVEL_NO_MAPEADO    = None

# ============================== CONFIG — Calendario (para CH) ==============================
CAL_COL_FECHA = "Fecha"
CAL_COL_CH    = "Cohorte_Txt"

# ============================== CONFIG — ConversionDetail ==============================
CONV_COL_CONTACTO  = "contactId"      # cruza contra la columna "Id" de ContactDetail
CONV_COL_NUEVO     = "contactIsNew"
CONV_COL_SOURCE    = "sourceId"
CONV_COL_CAMPANA   = "Campana"
CONV_COL_FECHA     = "conversionDate"
CONV_VALORES_NUEVO = ["Sí", "Si", "SI", "SÍ", "true", "True", "1", "TRUE"]

# Ventana en la que ConversionDetail manda sobre el ID de origen.
CONV_DESDE = dt.date(2022, 1, 1)
CONV_HASTA = dt.date(2023, 8, 31)

CONV_TIENE_PRIORIDAD = True
CONV_CANALES_VALIDOS = ["Facebook", "Google"]

# ============================== CONFIG — Datos completos / Llave / Canal Seguimiento ==============================
CAMPOS_DATOS_COMPLETOS = ["Email", "Nombre", "Teléfono", "Numero_de_identidad", "Programa"]
LBL_COMPLETO   = "Completos"
LBL_INCOMPLETO = "Incompletos"

# Excepción oct-nov 2024: OPEN-DAY cuenta aunque Programa esté vacío.
EXCEPCION_OPEN_DAY = ("OPEN-DAY", dt.date(2024, 10, 1), dt.date(2024, 11, 30))

MESES_NOMBRE = {1: "enero", 2: "febrero", 3: "marzo", 4: "abril", 5: "mayo",
                6: "junio", 7: "julio", 8: "agosto", 9: "septiembre",
                10: "octubre", 11: "noviembre", 12: "diciembre"}

LLAVE_CAMPOS = ["_fecha_txt", "Id", "Programa", "Canal"]
LLAVE_SEP    = ""

CANAL_SEGUIMIENTO = {"Orgánico Inbound": "Organico Inbound"}

# ============================== Canal — cascada del documento Evolutivo ==============================
CANAL_OTROS = "Otros"

F_SEP_2023 = dt.date(2023, 9, 1)
F_ABR_2024 = dt.date(2024, 4, 1)
F_JUN_2024 = dt.date(2024, 6, 1)
F_MAY_2024 = dt.date(2024, 5, 1)
F_OCT_2024 = dt.date(2024, 10, 31)
F_OCT_2025 = dt.date(2025, 10, 1)
F_ENE_2026 = dt.date(2026, 1, 1)
F_JUL_2026 = dt.date(2026, 7, 1)

RRSS_ORGANICO_EXACTOS = [
    "RRSS/FACEBOOK", "RRSS/INSTAGRAM", "RRSS/LINKEDLN", "RRSS/LINKEDIN",
    "RRSS/TIKTOK", "RRSS/YOUTUBE", "RRSS/PINTEREST",
    "CHAT_INSTAGRAM_ORGANICOS", "CHAT_MESSENGER_ORGANICOS",
    "FORMULARIO_WEB_CENTRO_CONTENIDOS", "LEADS_CENTRO_DE_CONTENIDOS",
    "CHATS-RRSS-ASESORES",
]
RRSS_DESDE_JUN_2024 = [
    "FORMULARIO_WEB_BLOG", "LEAD_FORMULARIO_BLOG_UMV",
    "PAGINA_WEB_PAGINA_X_PROGRAMA",
]
PAGINA_WEB_EXACTOS = [
    "FORMULARIO_LEAD_PAGINA_WEB_UMV", "FORMULARIO_LEAD_WEB_2_UMV",
    "FORMULARIO_LEAD_WEB_UMV", "FORMULARIO_OFERTA_ACADEMICA",
    "LEAD-HOME-2-PAGINA-WEB-UMV", "LEAD_HOME_2_PAGINA_WEB_UMV",
    "LEAD_HOME_PAGINA_WEB_UMV",
    "CONTACTANOS - EXPO", "CONTACTANOS-EXPO",
    "FORMULARIO_DESCARGA_BROCHURE_WEB", "RECONOCIMIENTO_DE_SABERES",
    "FERIA_VIRTUAL", "ORG_WEB_TEST_VOCACIONAL",
]
FIELD_EXACTOS = [
    "FIELD/MANAGEMENT", "FIELD/ASEDPRO", "FIELD/CMAS", "FIELD/FUNEC",
    "BENEFICIOS-TRANSMILENIO-PORTAL-NORTE",
    "BENEFICIOS-TRANSMILENIO-PORTAL-SUBA",
    "ADMINISTRACION-DE-EMPRESAS-TRANSMILENIO-PORTAL-NORTE",
    "ADMINISTRACION-DE-EMPRESAS-TRANSMILENIO-PORTAL-SUBA",
]
UNIMINUTO_EXACTOS = ["ORGANICOSUMV", "ORGANICOS UMV", "PRE_LEADS_UMV", "PRE_LEADS"]
INBOUND_EXACTOS = ["338TC"]

# Códigos cortos alfanuméricos (YI748, Y7L26, RTZ71, 338TC): parecen asesores.
# >>> SUPUESTO: confirmar. Si no lo son, borrar esta regla de la cascada. <<<
RE_CODIGO_ASESOR = r"^[A-Z0-9]{4,6}$"

# >>> SUPUESTO: confirmar que SEARCH/DISPLAY son Google Ads. <<<
RE_GOOGLE = r"(GOOGLE|YOUTUBE|_SEARCH$|-SEARCH$|_DISPLAY$|-DISPLAY$|_SHORT$|-SHORT$)"


def _norm(col: str) -> pl.Expr:
    """Texto normalizado para comparar: mayúsculas, sin tildes, sin espacios en
    los bordes, y RR-SS unificado a RRSS."""
    return (pl.col(col).cast(pl.Utf8).fill_null("")
              .str.to_uppercase()
              .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
              .str.replace_all(r"RR-SS", "RRSS")
              .str.strip_chars())


def expr_canal(google_keys: list[str]) -> pl.Expr:
    """Cascada de asignación de canal. Primera regla que coincide gana.

    Usa cuatro columnas auxiliares: _idn (id de origen o sourceId normalizado),
    _camp (campaña normalizada), _f (fecha como Date) y _idn_prog (el id
    normalizado como llave de programa). `google_keys` son los _idn_prog que
    corresponden a un nombre de programa a secas (regla de Google).
    """
    idn, camp, f = pl.col("_idn"), pl.col("_camp"), pl.col("_f")
    vacio = idn == ""
    # _blog lo deja enriquecer() con contactos_blog(). Todo DataFrame que pase
    # por aca tiene que traerla: cargar_conversion_detail tambien la agrega (en
    # False) porque arma su propio cv y si no reventaria al evaluar la cascada.
    blog = pl.col("_blog").fill_null(False)

    reglas: list[tuple[pl.Expr, str]] = [
        # --- reglas id+campaña (primero: el id solo llevaría a otro canal) ---
        ((idn == "HECTOR.CORREDOR") &
         camp.str.contains("LEADS_FACEBOOK_SCORING_MAESTRIA_EDUCACION"), "Facebook"),
        ((idn == "SCORING.AUTO") &
         camp.str.contains("LEADS_FACEBOOK_SCORING_MAESTRIA_EDUCACIO"), "Facebook"),
        ((idn == "JORNADAS_DE_INSCRIPCION") &
         camp.str.contains("INSCRIPCION_ORGANICO_GENERAL"), "Orgánico RR-SS"),
        (idn.str.contains("LIVE_MAESTRIA_EN_EDUCACION") &
         camp.str.contains("INSCRIPCION_ORGANICO_GENERAL"), "Orgánico RR-SS"),

        # --- Referidos (solo desde octubre 2025) ---
        (idn.str.contains("IMPORTACION_NEWS_LEADS_REFERIDOS") & (f >= F_OCT_2025),
         "Referidos"),

        # --- Field / Medios Digitales / Charlas / MK Directo / Many Leads ---
        (idn.is_in(FIELD_EXACTOS), "Field"),
        (idn == "RRSS/MEDIOS-DIGITALES", "Medios Digitales"),
        # Charlas = origen con CHARLA (o MASTERCLASS-ASISTENCIA). Se EXCLUYEN las
        # charlas a estudiantes actuales (rematrícula/empleabilidad:
        # EST_*CHARLA* / ESTUDIANTES_CICLOCHARLAS_*): son retención, no captación,
        # y caen al default. Alta 1-dic-2026: el Excel fuente las marca
        # 'Sin Clasificar', no Charlas.
        (((idn.str.contains("CHARLA")
           & ~idn.str.starts_with("EST_")
           & ~idn.str.starts_with("ESTUDIANTES"))
          | (idn == "MASTERCLASS-ASISTENCIA")), "Charlas"),
        (idn == "GENERAL/MK_DIRECTO", "Orgánico MK Directo"),
        (idn.str.contains("MANYLEADS") | idn.str.contains("MANY_LEADS"), "Many Leads"),

        # --- Orgánico RR-SS (gana sobre la pauta del mismo canal) ---
        (idn.is_in(RRSS_ORGANICO_EXACTOS) | idn.str.starts_with("EBOOK"),
         "Orgánico RR-SS"),
        # REGLA DEL BLOG (2-dic-2026). PAGINA_WEB_PAGINA_X_PROGRAMA iba derecho
        # a RR-SS desde jun-2024 y por eso el canal estaba inflado: al 2-dic-2026
        # eran 798 filas de las cuales solo 15 (1,9%) traian 'blog' en la URL de
        # conversion. Ahora cuenta como RR-SS solo si lo trae; si no, es Página
        # Web. Va ANTES de la regla general para ganarle.
        #
        # La URL sale de ConversionDetail desde el 1-oct-2026 y de la columna
        # nativa 'URL Conversiones' para lo anterior. Sin URL y "la URL no dice
        # blog" terminan los dos en Página Web: es lo querido. Para el tramo que
        # se recalcula no es un problema de dato -- esas filas son de oct-2026
        # en adelante y ConversionDetail las cubre en un 95%.
        ((idn == "PAGINA_WEB_PAGINA_X_PROGRAMA") & (f >= F_JUN_2024) & blog,
         "Orgánico RR-SS"),
        ((idn == "PAGINA_WEB_PAGINA_X_PROGRAMA") & (f >= F_JUN_2024),
         "Orgánico Página Web"),
        # El resto de RRSS_DESDE_JUN_2024 (FORMULARIO_WEB_BLOG,
        # LEAD_FORMULARIO_BLOG_UMV) NO se condiciona: son blog por nombre.
        (idn.is_in(RRSS_DESDE_JUN_2024) & (f >= F_JUN_2024), "Orgánico RR-SS"),
        (idn.is_in(RRSS_DESDE_JUN_2024) & (f < F_JUN_2024), "Orgánico Página Web"),
        ((idn == "PROGRAMAS_GENERAL_ORGANICOS_RRSS") & (f < F_SEP_2023), "Orgánico RR-SS"),
        ((idn == "PROGRAMAS_GENERAL_ORGANICOS_RRSS") & (f >= F_SEP_2023), "Facebook"),
        ((idn == "OTROS-PROGRAMAS") & (f < F_ABR_2024), "Orgánico RR-SS"),
        ((idn == "OTROS-PROGRAMAS") & (f >= F_ABR_2024), "Orgánico Página Web"),

        # --- Orgánico Página Web ---
        (idn.is_in(PAGINA_WEB_EXACTOS) | idn.str.contains("EXPO"), "Orgánico Página Web"),

        # --- Orgánico UNIMINUTO (no se contabiliza desde 2024, pero se etiqueta) ---
        (idn.is_in(UNIMINUTO_EXACTOS), "Orgánico Uniminuto"),

        # --- Orgánico Inbound ---
        (idn.is_in(INBOUND_EXACTOS), "Orgánico Inbound"),
        ((idn == "9998") & (f >= F_JUL_2026), "Orgánico Inbound"),
        (vacio & camp.str.contains("WHATSAPP_UNIMINUTO_GML2") & (f >= F_ENE_2026),
         "Orgánico Inbound"),
        (vacio & camp.str.contains("LEADS_INBOUND_WHATSAPP") & (f >= F_JUL_2026),
         "Orgánico Inbound"),
        (vacio, "Orgánico Inbound"),
        (idn.str.contains(r"^[A-Z]+\.[A-Z]+"), "Orgánico Inbound"),
        (idn.str.contains(RE_CODIGO_ASESOR) & idn.str.contains(r"[0-9]")
         & idn.str.contains(r"[A-Z]"), "Orgánico Inbound"),

        # --- pauta ---
        (idn.str.contains("CLEVER"), "Clever"),
        (idn.str.contains("LINKED") & f.is_between(F_MAY_2024, F_OCT_2024), "LinkedIn"),
        (idn.str.contains(r"TIK-?_?TOK"), "Tiktok"),
        # Rezagados de FB que llegaron con el nombre de archivo sin ajustar
        # (campaña FB_REZAGADOS / categoría Pauta_Facebook). Confirmado por
        # Growth (L. Garzón, 2-dic-2026). Exacto, para no pisar otros LEADS_META_*.
        (idn == "LEADS_META_FORMULARIO_GENERAL", "Facebook"),
        # Pauta "generales" de Meta (Facebook/Instagram): GENERALES/META y sus
        # variantes (p. ej. -MUNDIAL), análogo a GENERALES/GOOGLE -> Google.
        # Confirmado por el usuario (2-dic-2026).
        (idn.str.starts_with("GENERALES/META"), "Facebook"),
        (idn.str.contains("FACEBOOK") | idn.str.contains(r"COMENTARIOS[_ -]?PAUTA")
         | idn.str.contains(r"^FB[_-]")
         # REZAGADOS -> Facebook, PERO se excluyen los rezagados de Google
         # (LEADS_REZAGADOS_GOOGLE_*): son Google, y C37 los robaba antes de la
         # regla de Google (C38). Alta 2-dic-2026 (575 leads en 2026).
         | (idn.str.contains("REZAGADOS") & ~idn.str.contains("GOOGLE")), "Facebook"),
        (idn.str.contains(RE_GOOGLE) | (idn == "LANDING-YOUTUBESHORT") | (idn == "PRUEBA"),
         "Google"),
        # ESP_PSICOSOCIAL es un id de Google Ads, pero clave_programa no lo
        # cruza contra el Dim (no hay programa que matchee 'ESPECIALIZACION
        # PSICOSOCIAL'), asi que caia en Otros. Confirmado con el dato: las
        # 14.829 filas viejas figuran como Google porque vienen asi de la
        # fuente -- las 7 que esta cascada si clasifica estaban todas en Otros.
        # Alta 2-dic-2026.
        (idn == "ESP_PSICOSOCIAL", "Google"),
        # Google también entra como "Nombre Programa" a secas -> va de último
        (pl.col("_idn_prog").is_in(google_keys), "Google"),
    ]

    expr = pl.when(reglas[0][0]).then(pl.lit(reglas[0][1]))
    for cond, canal in reglas[1:]:
        expr = expr.when(cond).then(pl.lit(canal))
    return expr.otherwise(pl.lit(CANAL_OTROS))


# ============================== Programa / Nivel académico ==============================
# Una sola llave de programa para TODO el pipeline (ver Common/homologacion.py): mayúsculas,
# sin tildes ni puntuación, sin palabras vacías, "Esp."/"Mtr." expandidos. Antes cada etapa
# tenía su propia versión y el mismo programa no cruzaba igual desde todas las fuentes.
clave_programa = hom.expr_clave_programa


def keys_de_programa(valores: list[str], programas_keys: list[str],
                     minimo: int = 8) -> list[str]:
    """De una lista de IDs de origen normalizados como programa, devuelve los que
    corresponden a un nombre de programa (regla de Google: 'Nombre Programa' a
    secas). Acepta el nombre completo o una abreviación contenida en él
    ('BIG DATA' -> 'Especialización en Big Data'), comparando sin espacios."""
    limpios = [k.replace(" ", "") for k in programas_keys]
    salida = []
    for v in valores:
        if not v or len(v) < minimo:
            continue
        vv = v.replace(" ", "")
        # Dos direcciones: (1) el origen abreviado contenido en el nombre del
        # programa (BIG DATA -> ...Big Data); (2) el nombre del programa
        # contenido en el origen (COMUNICACIONDIGITAL dentro de
        # ESPCOMUNICACIONDIGITAL; ADMINISTRACIONDEEMPRESAS dentro de ...-PMX),
        # con guarda len>=8 para no matchear por llaves cortas. Alta 1-dic-2026:
        # regla documentada "id de origen = Nombre Programa -> Google"; cuadra
        # 99.3% con el Canal del Excel fuente.
        if any(vv == k or vv in k or (len(k) >= minimo and k in vv)
               for k in limpios):
            salida.append(v)
    return salida


def cargar_dim_programas() -> pl.DataFrame:
    """Catálogo canónico de programas -- el mismo que Matrículas Silver y Metas."""
    catalogo = hom.catalogo_programas(s3=s3)
    return (catalogo.select([
                pl.col("k_prog").alias("_k_prog"),
                pl.col("Programa").alias("_Programa_dim"),
                pl.col("Nivel_Academico").alias("_Nivel_dim"),
            ])
            .unique(subset=["_k_prog"], keep="first"))


def cargar_calendario() -> pl.DataFrame | None:
    if not s3_key_exists(S3_KEY_CALENDARIO):
        print(f"    ! no existe s3://{S3_BUCKET}/{S3_KEY_CALENDARIO}: CH queda en null")
        return None
    cal = leer_parquet_s3(S3_KEY_CALENDARIO)
    if CAL_COL_CH not in cal.columns:
        print(f"    ! Calendario no trae '{CAL_COL_CH}': CH queda en null")
        return None
    return (cal.select([
                pl.col(CAL_COL_FECHA).cast(pl.Date, strict=False).alias("_f"),
                pl.col(CAL_COL_CH).cast(pl.Utf8).alias("CH"),
            ])
            .filter(pl.col("_f").is_not_null())
            .unique(subset=["_f"], keep="first"))


def cargar_conversion_detail(dim: pl.DataFrame) -> pl.DataFrame | None:
    """Canal desde ConversionDetail, aplicando la MISMA cascada sobre sourceId.
    Devuelve una fila por contacto: (_cid, _canal_conv)."""
    if not s3_key_exists(S3_KEY_CONVERSION_DETAIL):
        print(f"    ! no existe s3://{S3_BUCKET}/{S3_KEY_CONVERSION_DETAIL}: "
              f"no se aplica el canal por ConversionDetail")
        return None

    cv = leer_parquet_s3(S3_KEY_CONVERSION_DETAIL)
    faltan = [c for c in (CONV_COL_CONTACTO, CONV_COL_SOURCE) if c not in cv.columns]
    if faltan:
        print(f"    ! ConversionDetail no trae {faltan}: se omite")
        return None

    if CONV_COL_NUEVO in cv.columns:
        nuevo = pl.col(CONV_COL_NUEVO).cast(pl.Utf8).str.strip_chars()
        cv = cv.filter(nuevo.is_in(CONV_VALORES_NUEVO))

    if CONV_COL_FECHA in cv.columns:
        cv = cv.with_columns(pl.col(CONV_COL_FECHA).cast(pl.Date, strict=False).alias("_f"))
        cv = cv.filter(pl.col("_f").is_between(CONV_DESDE, CONV_HASTA)).sort("_f")
    else:
        cv = cv.with_columns(pl.lit(None, dtype=pl.Date).alias("_f"))

    cv = cv.with_columns([
        _norm(CONV_COL_SOURCE).alias("_idn"),
        (_norm(CONV_COL_CAMPANA) if CONV_COL_CAMPANA in cv.columns
         else pl.lit("")).alias("_camp"),
        clave_programa(CONV_COL_SOURCE).alias("_idn_prog"),
        # expr_canal lee _blog (regla del blog). Acá no aplica -- esto clasifica
        # conversiones, no contactos -- pero la columna tiene que existir.
        pl.lit(False).alias("_blog"),
    ])
    google_keys = keys_de_programa(cv["_idn_prog"].unique().to_list(),
                                  dim["_k_prog"].to_list())
    cv = cv.with_columns(expr_canal(google_keys).alias("_canal_conv"))

    if CONV_CANALES_VALIDOS:
        cv = cv.filter(pl.col("_canal_conv").is_in(CONV_CANALES_VALIDOS))

    cv = cv.select([
        pl.col(CONV_COL_CONTACTO).cast(pl.Utf8).str.strip_chars().alias("_cid"),
        pl.col("_canal_conv"),
    ])
    print(f"      ConversionDetail: {cv.height:,} conversiones con canal en la ventana "
          f"{CONV_DESDE} .. {CONV_HASTA}")
    return cv.unique(subset=["_cid"], keep="first")


# ---------------------------------------------------------------------
# Regla del blog (2-dic-2026)
# ---------------------------------------------------------------------
# Decision de negocio: lo que entra por PAGINA_WEB_PAGINA_X_PROGRAMA cuenta
# como 'Orgánico RR-SS' SOLO si la URL de conversion dice "blog"; si no, es
# 'Orgánico Página Web'. Hasta hoy la regla mandaba ese id derecho a RR-SS
# desde jun-2024, y eso inflaba el canal.
#
# "blog" se busca en la URL COMPLETA, parametros incluidos (decision usuaria:
# no importa si aparece como utm_*). Por eso se miran las DOS columnas:
# conversionUrlBase viene SIN query string, asi que sola se perderia el caso
# del utm_*.
#
# DE DONDE SALE LA URL, que son DOS fuentes segun la fecha (decision usuaria):
#
#   desde el 1-oct-2026  ConversionDetail, el archivo nuevo que se bajo de MAS
#                        (ConversionsDetail_oct1_dic1.parquet). Se cruza por
#                        contactId contra la columna 'Id'.
#   antes del 1-oct-2026 la columna 'URL Conversiones' que Contact Details YA
#                        trae nativa de sus propios Excel. No se va a buscar
#                        ConversionDetail viejo: para ese tramo la fuente ya
#                        tiene el dato.
#
# OJO con las rutas: la constante S3_KEY_CONVERSION_DETAIL apunta a
# 'Bronze/ConversionDetail/' (SIN espacio) y esa clave no existe -- por eso el
# cruce de CANAL por ConversionDetail lleva tiempo saltandose en silencio. NO
# se toca aca a proposito: ese cruce RECLASIFICA Canal y es otro trabajo. Esto
# usa su propia clave, con la carpeta real ('Conversion Detail', CON espacio).
S3_KEY_CONVERSION_BLOG = (
    "Marketing_y_Ventas/UMV/Bronze/Conversion Detail/ConversionsDetail_oct1_dic1.parquet")
CONV_COLS_URL = ["conversionUrl", "conversionUrlBase"]
COL_URL_NATIVA = "URL Conversiones"
F_OCT_2026 = dt.date(2026, 10, 1)   # desde aca manda ConversionDetail

_CACHE_BLOG: pl.DataFrame | None = None


def contactos_blog() -> pl.DataFrame:
    """contactId -> _blog: True si ALGUNA conversion suya trae 'blog' en la URL.

    Se agrega por CONTACTO, no por conversion: el lead es el contacto, asi que
    si llego por el blog en cualquiera de sus conversiones, cuenta.

    SOLO cubre del 1-oct-2026 en adelante, que es lo que trae el archivo. Para
    lo anterior NO se usa esto: manda la columna nativa 'URL Conversiones' de
    Contact Details (ver el calculo de _blog en enriquecer()).

    Se lee una sola vez por proceso (Seguimiento e Historico comparten cache).
    Si el archivo no esta, devuelve vacio y entonces ninguna fila de oct-2026
    en adelante queda marcada: todo PAGINA_WEB_PAGINA_X_PROGRAMA de ese tramo
    cae a 'Orgánico Página Web'.
    """
    global _CACHE_BLOG
    if _CACHE_BLOG is not None:
        return _CACHE_BLOG

    partes = []
    for key in [S3_KEY_CONVERSION_BLOG]:
        if not s3_key_exists(key):
            print(f"    ! no existe s3://{S3_BUCKET}/{key}: se omite para la regla del blog")
            continue
        cv = leer_parquet_s3(key)
        urls = [c for c in CONV_COLS_URL if c in cv.columns]
        if CONV_COL_CONTACTO not in cv.columns or not urls:
            print(f"    ! {key} no trae {CONV_COL_CONTACTO} o ninguna columna de URL: se omite")
            continue
        marca = pl.lit(False)
        for c in urls:
            marca = marca | (pl.col(c).cast(pl.Utf8).str.to_lowercase()
                               .str.contains("blog", literal=True).fill_null(False))
        partes.append(cv.select(
            pl.col(CONV_COL_CONTACTO).cast(pl.Utf8).str.strip_chars().alias("_cid_blog"),
            marca.alias("_b")))

    if not partes:
        print("    ! sin ConversionDetail: la regla del blog no marca ninguna fila")
        _CACHE_BLOG = pl.DataFrame(schema={"_cid_blog": pl.Utf8, "_blog": pl.Boolean})
        return _CACHE_BLOG

    _CACHE_BLOG = (pl.concat(partes, how="vertical")
                     .group_by("_cid_blog").agg(pl.col("_b").any().alias("_blog")))
    con = _CACHE_BLOG.filter(pl.col("_blog")).height
    print(f"      regla del blog: {_CACHE_BLOG.height:,} contactos con conversiones, "
          f"{con:,} con 'blog' en la URL")
    return _CACHE_BLOG


# ============================== Enriquecimiento (solo filas sin Programa) ==============================
def enriquecer(df: pl.DataFrame,
               dim: pl.DataFrame,
               calendario: pl.DataFrame | None,
               conversion: pl.DataFrame | None) -> pl.DataFrame:
    """Calcula las columnas derivadas para las filas que llegan sin ellas
    (histórico 2022-2023, ver Bronze/contact_details_bronze.py). Recibe el
    DataFrame YA alineado al esquema de columnas."""
    columnas_originales = df.columns

    df = df.with_columns([
        pl.col("Fecha de creación").cast(pl.Date, strict=False).alias("_f"),
        _norm("ID de origen").alias("_idn"),
        _norm("ID de campaña").alias("_camp"),
        clave_programa("Programa Base").alias("_k_prog"),
        clave_programa("ID de origen").alias("_idn_prog"),
    ])

    # --- Programa / Nivel Academico desde Dim_Programas ---
    programas_keys = dim["_k_prog"].to_list()
    df = df.join(dim, on="_k_prog", how="left")
    df = df.with_columns([
        pl.when(pl.col("Programa Base").cast(pl.Utf8).str.strip_chars().fill_null("") == "")
          .then(pl.lit(None, dtype=pl.Utf8))
          .otherwise(pl.coalesce([pl.col("_Programa_dim"), pl.lit(PROGRAMA_NO_MAPEADO)]))
          .alias("Programa"),
        pl.coalesce([pl.col("_Nivel_dim"),
                     pl.lit(NIVEL_NO_MAPEADO, dtype=pl.Utf8)]).alias("Nivel Academico"),
    ])

    # --- Regla del blog: marca _blog ANTES de clasificar ---
    # DOS fuentes segun la fecha (ver el bloque de constantes mas arriba):
    #   >= 1-oct-2026  ConversionDetail, cruzado por contactId. contactos_blog()
    #                  ya viene agregado por contacto, asi que el join no puede
    #                  multiplicar filas.
    #   <  1-oct-2026  la columna nativa 'URL Conversiones' de la propia fila.
    _blog_df = contactos_blog()
    if _blog_df.height:
        df = (df.join(_blog_df, left_on="Id", right_on="_cid_blog", how="left")
                .with_columns(pl.col("_blog").fill_null(False).alias("_blog_cv")))
    else:
        df = df.with_columns(pl.lit(False).alias("_blog_cv"))

    if COL_URL_NATIVA in df.columns:
        _blog_nativo = (pl.col(COL_URL_NATIVA).cast(pl.Utf8).str.to_lowercase()
                          .str.contains("blog", literal=True).fill_null(False))
    else:
        _blog_nativo = pl.lit(False)

    df = df.with_columns(
        pl.when(pl.col("_f") >= F_OCT_2026).then(pl.col("_blog_cv"))
          .otherwise(_blog_nativo).alias("_blog"))

    # --- Canal por cascada sobre el ID de origen ---
    google_keys = keys_de_programa(df["_idn_prog"].unique().to_list(), programas_keys)
    df = df.with_columns(expr_canal(google_keys).alias("Canal"))

    # --- Canal por ConversionDetail (Facebook / Google hasta ago-2023) ---
    if conversion is not None:
        df = df.with_columns(
            pl.col("Id").cast(pl.Utf8).str.strip_chars().alias("_cid")
        ).join(conversion, on="_cid", how="left").drop("_cid")

        en_ventana = pl.col("_f").is_between(CONV_DESDE, CONV_HASTA)
        tiene = pl.col("_canal_conv").is_not_null()
        usa_conv = (en_ventana & tiene) if CONV_TIENE_PRIORIDAD else (
            en_ventana & tiene & (pl.col("Canal") == CANAL_OTROS))

        df = df.with_columns(
            pl.when(usa_conv).then(pl.col("_canal_conv"))
              .otherwise(pl.col("Canal")).alias("Canal")
        ).drop("_canal_conv")

    # --- Canal Seguimiento ---
    seg = pl.col("Canal")
    for canal, valor in CANAL_SEGUIMIENTO.items():
        seg = pl.when(pl.col("Canal") == canal).then(pl.lit(valor)).otherwise(seg)
    df = df.with_columns(seg.alias("Canal Seguimiento"))

    # --- Dia / Mes / Año ---
    mes = pl.col("_f").dt.month()
    expr_mes = pl.when(mes == 1).then(pl.lit(MESES_NOMBRE[1]))
    for m in range(2, 13):
        expr_mes = expr_mes.when(mes == m).then(pl.lit(MESES_NOMBRE[m]))
    df = df.with_columns([
        pl.col("_f").dt.day().cast(pl.Int64).alias("Dia"),
        expr_mes.otherwise(pl.lit(None, dtype=pl.Utf8)).alias("Mes"),
        pl.col("_f").dt.year().cast(pl.Int64).alias("Año"),
    ])

    # --- Datos Completos / Incompletos ---
    faltantes = [
        (pl.col(c).cast(pl.Utf8).str.strip_chars().fill_null("") == "")
        for c in CAMPOS_DATOS_COMPLETOS if c in df.columns
    ]
    incompleto = pl.any_horizontal(faltantes)
    id_open, desde_open, hasta_open = EXCEPCION_OPEN_DAY
    excepcion = ((pl.col("_idn") == id_open)
                 & pl.col("_f").is_between(desde_open, hasta_open))
    df = df.with_columns(
        pl.when(excepcion | ~incompleto).then(pl.lit(LBL_COMPLETO))
          .otherwise(pl.lit(LBL_INCOMPLETO))
          .alias("Datos Completos/Incompletos")
    )

    # --- CH (cohorte) ---
    if calendario is not None:
        df = df.join(calendario, on="_f", how="left", suffix="_cal")
        if "CH_cal" in df.columns:
            df = df.with_columns(pl.col("CH_cal").alias("CH")).drop("CH_cal")

    # --- Llave ---
    df = df.with_columns(pl.col("_f").cast(pl.Utf8).fill_null("").alias("_fecha_txt"))
    partes = [pl.col(c).cast(pl.Utf8).fill_null("") for c in LLAVE_CAMPOS if c in df.columns]
    if partes:
        df = df.with_columns(pl.concat_str(partes, separator=LLAVE_SEP).alias("Llave"))

    aux = [c for c in df.columns if c.startswith("_")]
    return df.drop(aux).select(columnas_originales)


def resumen_canal(df: pl.DataFrame, etiqueta: str = "") -> None:
    print(f"\n[=] Canal {etiqueta}:")
    conteo = df["Canal"].value_counts().sort("count", descending=True)
    for canal, n in conteo.iter_rows():
        print(f"    {str(canal):<24} {n:>10,}")


# ============================== VALIDACIÓN DE REGISTROS ==============================
# Las ocurrencias se cuentan DENTRO DE CADA MES, igual que en el Excel, donde $M:$M
# es la columna de una hoja mensual. Un lead de julio no se compara contra uno de 2024.
COL_IDENTIDAD = "Numero_de_identidad"
COL_EMAIL     = "Email"
COL_TELEFONO  = "Teléfono"
COL_FECHA_VAL = "Fecha de creación"

MIN_DIGITOS_IDENTIDAD = 6
MIN_DIGITOS_TELEFONO  = 7

RE_REPETIDOS_IDENTIDAD = r"^(0+|1+|2+|3+|4+|5+|6+|7+|8+|9+|[1-9]0{5,})$"
RE_SEC_IDENTIDAD = (
    r"^(123456(7(8(9(0)?)?)?)?|987654321|3001234567|1234567891|123456489|12345679)$"
)
RE_REPETIDOS_TELEFONO = r"^(0+|1+|2+|3+|4+|5+|6+|7+|8+|9+)$"
RE_SEC_TELEFONO = r"^(1234567890|9876543210|0123456789|3000000000|3001234567|3111111111|3001234569)$"
RE_EMAIL_INVALIDO = (
    r"(notiene|notienecorreo|notengo|noregistra|noregistro|noinforma|"
    r"nomaneja|pendiente|xxx|noregstra|prueba|sinmail|^[a-z]{1,2}@)"
)

LBL_UNICO    = "Registro Único"
LBL_PRIMERO  = "Primer Registro"
LBL_REPETIDO = "Registro Repetido"


def _texto(col):
    return pl.col(col).cast(pl.Utf8).str.strip_chars()


def _digitos(col):
    return _texto(col).str.replace_all(r"[^0-9]", "")


def _email_norm():
    return (pl.col(COL_EMAIL).cast(pl.Utf8)
              .str.replace_all(r"\s+", " ")
              .str.strip_chars()
              .str.to_lowercase())


def _identidad_valida():
    raw, dig = _texto(COL_IDENTIDAD), _digitos(COL_IDENTIDAD)
    invalido = (
        raw.is_null() | (raw == "")
        | (raw.str.to_lowercase() == "??")
        | (dig.str.len_chars() < MIN_DIGITOS_IDENTIDAD)
        | raw.str.contains(RE_REPETIDOS_IDENTIDAD)
        | raw.str.contains(RE_SEC_IDENTIDAD)
    )
    return ~invalido.fill_null(True)


def _telefono_valido():
    raw, dig = _texto(COL_TELEFONO), _digitos(COL_TELEFONO)
    invalido = (
        raw.is_null() | (raw == "")
        | (dig.str.len_chars() < MIN_DIGITOS_TELEFONO)
        | dig.str.contains(RE_REPETIDOS_TELEFONO)
        | dig.str.contains(RE_SEC_TELEFONO)
    )
    return ~invalido.fill_null(True)


def _email_valido():
    e = _email_norm()
    invalido = e.is_null() | (e == "") | e.str.contains(RE_EMAIL_INVALIDO)
    return ~invalido.fill_null(True)


def _etiqueta(ocurrencia, posicion, valido):
    """SI(ocurrencia=""; ""; SI(ocurrencia=1; Único; SI(es_primero; Primero; Repetido)))"""
    return (
        pl.when(~pl.col(valido)).then(pl.lit(None, dtype=pl.Utf8))
          .when(pl.col(ocurrencia) == 1).then(pl.lit(LBL_UNICO))
          .when(pl.col(posicion) == 1).then(pl.lit(LBL_PRIMERO))
          .otherwise(pl.lit(LBL_REPETIDO))
    )


def agregar_validacion_registros(df: pl.DataFrame) -> pl.DataFrame:
    """Agrega las 7 columnas. No filtra ni reordena filas."""
    df = df.with_row_index("_i")

    df = df.with_columns([
        pl.col(COL_FECHA_VAL).dt.truncate("1mo").alias("_mes"),
        _identidad_valida().alias("_ok_cc"),
        _email_valido().alias("_ok_mail"),
        _telefono_valido().alias("_ok_tel"),
        _texto(COL_IDENTIDAD).alias("_k_cc"),
        _email_norm().alias("_k_mail"),
        _texto(COL_TELEFONO).alias("_k_tel"),
    ])

    df = df.with_columns([
        pl.when(pl.col("_ok_cc"))
          .then(pl.col("_ok_cc").cast(pl.Int64).sum().over(["_mes", "_k_cc"]))
          .alias("Ocurrencia_Identidad"),
        pl.when(pl.col("_ok_mail"))
          .then(pl.col("_ok_mail").cast(pl.Int64).sum().over(["_mes", "_k_mail"]))
          .alias("Ocurrencia_Email"),
        pl.when(pl.col("_ok_tel"))
          .then(pl.col("_ok_tel").cast(pl.Int64).sum().over(["_mes", "_k_tel"]))
          .alias("Ocurrencia_Telefono"),
    ])

    df = (df.sort([COL_FECHA_VAL, "_i"], nulls_last=True)
            .with_columns([
                pl.col("_ok_cc").cast(pl.Int64).cum_sum().over(["_mes", "_k_cc"]).alias("_p_cc"),
                pl.col("_ok_mail").cast(pl.Int64).cum_sum().over(["_mes", "_k_mail"]).alias("_p_mail"),
                pl.col("_ok_tel").cast(pl.Int64).cum_sum().over(["_mes", "_k_tel"]).alias("_p_tel"),
            ])
            .sort("_i"))

    df = df.with_columns([
        _etiqueta("Ocurrencia_Identidad", "_p_cc", "_ok_cc").alias("Validacion_Identidad"),
        _etiqueta("Ocurrencia_Email", "_p_mail", "_ok_mail").alias("Validacion_Email"),
        _etiqueta("Ocurrencia_Telefono", "_p_tel", "_ok_tel").alias("Validacion_Telefono"),
    ])

    tres = [pl.col("Validacion_Identidad"),
            pl.col("Validacion_Email"),
            pl.col("Validacion_Telefono")]
    df = df.with_columns(
        pl.when(pl.any_horizontal([(c == LBL_REPETIDO).fill_null(False) for c in tres]))
          .then(pl.lit(LBL_REPETIDO))
          .when(pl.any_horizontal([(c == LBL_PRIMERO).fill_null(False) for c in tres]))
          .then(pl.lit(LBL_PRIMERO))
          .otherwise(pl.lit(LBL_UNICO))
          .alias("Validacion_Final")
    )

    return df.drop(["_i", "_mes", "_ok_cc", "_ok_mail", "_ok_tel",
                    "_k_cc", "_k_mail", "_k_tel", "_p_cc", "_p_mail", "_p_tel"])


def _reportar_hora(df: pl.DataFrame, col: str) -> None:
    """Aviso temprano: si NINGUNA fila trae hora, el desempate va a salir por orden de fila."""
    if col not in df.columns:
        return
    nulos = df.select(pl.col(col).is_null().sum()).item()
    if nulos:
        print(f"    ! {nulos:,} filas sin '{col}' parseada")
    con_hora = df.select(
        ((pl.col(col).dt.hour() != 0) | (pl.col(col).dt.minute() != 0)
         | (pl.col(col).dt.second() != 0)).sum()
    ).item()
    total = df.height - nulos
    pct = con_hora / total * 100 if total else 0
    print(f"    '{col}': {con_hora:,} de {total:,} filas con hora ({pct:.1f}%)")
    if con_hora == 0 and total:
        print("    ! Ninguna fila trae hora: el desempate Primer/Repetido va a caer en el "
              "orden de las filas y puede no cuadrar con el Excel.")


def resumen_validacion(df: pl.DataFrame) -> None:
    print("\n[=] Validación de registros:")
    conteo = df["Validacion_Final"].value_counts().sort("count", descending=True)
    for fila in conteo.iter_rows():
        print(f"    {fila[0]:<20} {fila[1]:>10,}")
    for col in ("Validacion_Identidad", "Validacion_Email", "Validacion_Telefono"):
        descartados = df.select(pl.col(col).is_null().sum()).item()
        pct = descartados / df.height * 100 if df.height else 0
        print(f"    {col:<24} {descartados:>10,} no comparables ({pct:4.1f}%)")
    contables = df.filter(pl.col("Validacion_Final") != LBL_REPETIDO).height
    print(f"    Contables (Único + Primero): {contables:,} de {df.height:,}")


def resumen_esquema(df: pl.DataFrame) -> None:
    print("Esquema final:")
    for nombre, dtype in df.schema.items():
        nulos = df.select(pl.col(nombre).is_null().sum()).item()
        pct = nulos / df.height * 100 if df.height else 0
        print(f"  {nombre:<32} {str(dtype):<12} nulos: {nulos:>10,} ({pct:5.1f}%)")


# ============================== pipeline por salida ==============================
def procesar_seguimiento(bronze: pl.DataFrame) -> pl.DataFrame:
    """2024-2026: ya viene con Programa/Canal/CH/etc. calculados en el Excel de
    origen -- acá solo se agrega la Validación de registros."""
    print("[=] Validando registros por identidad / email / teléfono ...")
    _reportar_hora(bronze, COL_FECHA_VAL)
    return agregar_validacion_registros(bronze)


def procesar_historico(bronze: pl.DataFrame, dim: pl.DataFrame,
                       calendario: pl.DataFrame | None,
                       conversion: pl.DataFrame | None) -> pl.DataFrame:
    """2022-2026: enriquece SOLO las filas que llegan sin Programa (2022-2023);
    las que ya lo traen (2024+) se respetan tal cual. Después, Validación de
    registros sobre el conjunto completo."""
    sin_calcular = bronze.filter(pl.col("Programa").is_null())
    ya_calculado = bronze.filter(pl.col("Programa").is_not_null())
    print(f"    Filas por enriquecer (histórico sin Programa) : {sin_calcular.height:,}")
    print(f"    Filas ya calculadas (2024+, se respetan)      : {ya_calculado.height:,}")

    if sin_calcular.height:
        sin_calcular = enriquecer(sin_calcular, dim, calendario, conversion)
        resumen_canal(sin_calcular, "(histórico recién calculado)")

    historico = pl.concat([sin_calcular, ya_calculado], how="vertical")

    print("[=] Validando registros por identidad / email / teléfono ...")
    _reportar_hora(historico, COL_FECHA_VAL)
    return agregar_validacion_registros(historico)


# ============================== Homologación final de Canal ==============================
# Pendientes 1 y 2 del documento "Pendientes_Homologacion_Canal_S3.docx". Va acá, al final de
# Silver y ANTES de subir a S3, porque:
#   - las filas 2024-2026 llegan con el Canal ya calculado en el Excel de origen, con la
#     escritura que tenga ese Excel (no pasan por la cascada de expr_canal);
#   - así la corrección deja de depender de correr a mano un script aparte sobre los parquet
#     ya generados: sobrevive a cada regeneración del pipeline.
COL_CANAL_SILVER  = "Canal"
COL_ORIGEN_SILVER = "ID de origen"
COL_FECHA_SILVER  = "Fecha de creación"
# OJO: "Canal Seguimiento" NO se homologa -- es una columna aparte con su propia convención
# (CANAL_SEGUIMIENTO escribe "Organico Inbound" sin tilde a propósito).


def homologar_canal_salida(df: pl.DataFrame, etiqueta: str, dim: pl.DataFrame) -> pl.DataFrame:
    """NO toca el Canal: lo entrega tal como viene. Decision del 24-nov-2026.

    Esta funcion hacia dos cosas que movian historia ya cerrada:

      1. reclasificaba "Sin Clasificar" / "Verificar" / "Inbound Vacio" a
         canales reales (Organico Inbound, Organico Pagina Web, Otros...);
      2. emitia Canal_en_vigencia, por la que "Consolidado Leads.py" filtra.

    El problema es (1). "Consolidado Leads.py" descarta, en su linea 199:

        EXCLUIR_CANALES = ["Sin Clasificar", "prueba", "Inbound Vacio",
                           "Open Day", "REMARKETING", "Verificar"]

    Resolver esas etiquetas a un canal real hacia que leads que SIEMPRE se
    habian excluido empezaran a contar, y cohortes cerradas cambiaran de
    valor: ENE_24 +3, OCT_24 +63, CH 1_26 +144, NOV_25 +1.694. Se verifico
    registro a registro -- no eran leads nuevos, eran los mismos de siempre
    con el Canal reescrito.

    Asi que el silver entrega el Canal crudo. La limpieza de presentacion la
    hace "Consolidado Leads.py" al final, DESPUES de excluir: por eso en el
    consolidado no aparece ningun "Verificar" ni "Sin Clasificar", pero los
    conteos siguen siendo los de siempre.

    La version que reclasificaba quedo en los .bak_* de esta carpeta.
    """
    print(f"      Canal sin reclasificar ({etiqueta}): {df.height:,} filas tal cual; "
          f"la homologacion corre al final de Consolidado Leads")
    return df


def escribir_local(df: pl.DataFrame, salida: str | None) -> None:
    if not salida:
        return
    destino = Path(salida)
    destino.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(destino, compression="zstd", statistics=True)
    mb = destino.stat().st_size / 1024**2
    print(f"[OK] {destino}  ({mb:,.1f} MB)")


def main() -> int:
    print("[1/4] Descargando Bronze crudo desde S3...")
    seguimiento_bronze = leer_parquet_s3(S3_KEY_SEGUIMIENTO_BRONZE)
    historico_bronze    = leer_parquet_s3(S3_KEY_HISTORICO_BRONZE)

    print("\n[2/4] Cargando Dim_Programas, Calendario y ConversionDetail...")
    dim        = cargar_dim_programas()
    calendario = cargar_calendario()
    conversion = cargar_conversion_detail(dim)

    print(f"\n{'='*70}\n[>] Calculando Seguimiento (2024-2026)\n{'='*70}")
    seguimiento = procesar_seguimiento(seguimiento_bronze)
    seguimiento = homologar_canal_salida(seguimiento, "Seguimiento 2024-2026", dim)
    escribir_local(seguimiento, SALIDA_SEGUIMIENTO_LOCAL)
    resumen_esquema(seguimiento)
    resumen_validacion(seguimiento)
    subir_a_s3(seguimiento, S3_KEY_SEGUIMIENTO_SILVER, "Seguimiento 2024-2026")

    print(f"\n{'='*70}\n[>] Calculando Histórico (2022-2026)\n{'='*70}")
    historico = procesar_historico(historico_bronze, dim, calendario, conversion)
    historico = homologar_canal_salida(historico, "Histórico 2022-2026", dim)
    escribir_local(historico, SALIDA_HISTORICO_LOCAL)
    resumen_esquema(historico)
    resumen_validacion(historico)
    subir_a_s3(historico, S3_KEY_HISTORICO_SILVER, "Histórico 2022-2026")

    print(f"\n{'='*70}\n  Contact Details Silver: COMPLETO ✓\n{'='*70}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
