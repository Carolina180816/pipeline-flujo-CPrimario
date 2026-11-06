"""
====================================================================================================
BRONZE — Contact Details  (Pipeline Orquestado / Bronze / contact_details_bronze.py)
====================================================================================================
DESCRIPTION: Une los Excel de Contact Details (Inconcert) en dos parquet CRUDOS y los sube a S3.
Es la mitad "sin cálculos" de lo que antes era un solo script (Contact details interno.py):
acá solo se hace la UNIÓN de archivos (normalizar encabezados/tipos para que el concat sea
válido) -- nada de Canal, Programa estandarizado, CH, Datos Completos ni Validación de registros.
Todo eso se calcula después en Silver/contact_details_silver.py, a partir de estos dos parquet.

SALIDAS (dos parquet, cada uno con el mismo esquema de 27 columnas -- ver abajo):

  1. Seguimiento (2024-2026): los 3 Excel anuales (ContactDetails_2024/2025/2026.xlsx) tal cual
     vienen -- para estos años el Excel YA trae Programa/Canal/CH/Datos Completos/etc. calculados
     por el equipo de Growth, así que pasan íntegros sin tocarlos (no es "cálculo" de este script,
     es dato de origen).

  2. Histórico (2022-2026): los acumulados 2022/2023 (esquema viejo, SIN esas columnas -- quedan en
     null acá) + los mismos 3 Excel de seguimiento. Silver es quien rellena Programa/Canal/CH/Datos
     Completos/Llave para las filas 2022-2023 (ver Silver/contact_details_silver.py), y quien agrega
     las columnas de Validación de registros a las dos salidas.

Requiere los Excel de entrada ya puestos a mano en esta carpeta (ARCHIVOS / ARCHIVOS_HISTORICO) --
esto NO automatiza la descarga desde Inconcert/SharePoint, solo la unión + typing + subida a S3.

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL (mismo esquema en las dos salidas)
  Bronze/Contact Details/Contact_Details_Consolidado.parquet   (seguimiento 2024-2026)
  Bronze/Contact Details/Historico_Leads.parquet                (histórico 2022-2026)
----------------------------------------------------------------------------------------------------
  Id                              str
  Email                           str
  Nombre, Apellido                str
  Etapa                           str
  Teléfono                        str
  Fecha de última conversión      Date
  Fecha de creación               Datetime(us)  -- CON hora: Silver desempata por fecha+hora
  ID de campaña                   str
  Categoría de campaña            str
  Origen                          str
  ID de origen                    str
  Numero_de_identidad             str
  Origen_de_Referido               str
  Programa Base                   str           programa crudo (tal cual Inconcert)
  URL Conversiones                str
  Datos Completos/Incompletos     str            2024+: viene del Excel. 2022-2023: null (Silver lo calcula)
  Duplicado                       str            idem
  Dia, Mes, Año                   Int64/str/Int64 idem
  CH                              str            idem (cohorte)
  Programa                        str            idem (programa estandarizado, Dim_Programas)
  Nivel Academico                 str            idem
  Canal Seguimiento               str            idem
  Canal                           str            idem
  Llave                           str            idem

DEPENDENCIES (pip):
  - polars, fastexcel, boto3
====================================================================================================
"""

from __future__ import annotations

import io
import os
import sys
import unicodedata
from datetime import date, datetime
from pathlib import Path

import polars as pl

# Credenciales / región / bucket de AWS: UN solo archivo general para todo el pipeline
# (Pipeline Orquestado/Common/aws_config.py -- ver su encabezado para rotarlas).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common.aws_config import (  # noqa: E402
    GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3, s3_key_exists,
)

# ============================== CONFIG — archivos locales ==============================
# Los Excel de origen viven en la RAÍZ del repo (junto a "Pipeline Orquestado/"), no en la
# carpeta de este script. main.py corre cada etapa con cwd = carpeta del script, así que una
# ruta relativa tipo "./ContactDetails_2024.xlsx" NO los encuentra -- por eso se calcula la
# ruta a partir de la ubicación de ESTE archivo (Bronze/ -> Pipeline Orquestado/ -> raíz).
RUTA_ORIGEN = Path(__file__).resolve().parent.parent.parent

# hoja=None  -> primera hoja del archivo
ARCHIVOS: list[dict] = [
    {"path": str(RUTA_ORIGEN / "ContactDetails_2024.xlsx"), "hoja": "Leads ContactDetails 2024"},
    {"path": str(RUTA_ORIGEN / "ContactDetails_2025.xlsx"), "hoja": "Leads ContactDetails 2025"},
    {"path": str(RUTA_ORIGEN / "ContactDetails_2026.xlsx"), "hoja": "Leads ContactDetails 2026"},
]

SALIDA_LOCAL = "./Contact_Details_Consolidado.parquet"

# ---------------------- histórico 2022-2023 ----------------------
GENERAR_HISTORICO = True

ARCHIVOS_HISTORICO: list[dict] = [
    {"path": str(RUTA_ORIGEN / "ContactDetails Acumulado 2022.xlsx"), "hoja": None},
    {"path": str(RUTA_ORIGEN / "ContactDetails Acumulado 2023.xlsx"), "hoja": None},
]

SALIDA_HISTORICO_LOCAL = "./Historico_Leads.parquet"

# Encabezados del esquema viejo -> encabezados del consolidado.
RENOMBRAR_HISTORICO = {
    "Programa": "Programa Base",
    "URL Conversión": "URL Conversiones",
}

# Columnas del esquema viejo que no van al consolidado (se ignoran en silencio).
IGNORAR_HISTORICO = [
    "Consecución", "Nombre sin espacio", "Nombre sin tildes",
    "ID Origen2", "Fecha de creación2", "Etapa2", "ID Campaña2",
    "ID 2", "Origen2", "# 1",
]

AGREGAR_ORIGEN_ARCHIVO = False

# Elimina filas 100% idénticas en todas las columnas. Por defecto NO (existe
# la columna "Duplicado" con su propia regla de negocio, y Validacion_Final
# en Silver, que reemplaza esa regla desde julio 2026).
DEDUP_EXACTO = False

# ============================== CONFIG — AWS / S3 ==============================
# S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE se importan arriba de
# Common/aws_config.py. Acá solo quedan las keys propias de esta etapa.
S3_KEY_SEGUIMIENTO = "Marketing_y_Ventas/UMV/Bronze/Contact Details/Contact_Details_Consolidado.parquet"
S3_KEY_HISTORICO    = "Marketing_y_Ventas/UMV/Bronze/Contact Details/Historico_Leads.parquet"

S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Bronze/Contact Details/_backups"

s3 = cliente_s3()


def subir_a_s3(df: pl.DataFrame, key: str, etiqueta: str) -> None:
    if GUARDAR_LOCAL:
        destino = RUTA_LOCAL_BASE / key.split("Marketing_y_Ventas/UMV/", 1)[-1]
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


# ============================== ESQUEMA ==============================
COLUMNAS = [
    "Id", "Email", "Nombre", "Apellido", "Etapa", "Teléfono",
    "Fecha de última conversión", "Fecha de creación", "ID de campaña",
    "Categoría de campaña", "Origen", "ID de origen", "Numero_de_identidad",
    "Origen_de_Referido", "Programa Base", "URL Conversiones",
    "Datos Completos/Incompletos", "Duplicado", "Dia", "Mes", "Año", "CH",
    "Programa", "Nivel Academico", "Canal Seguimiento", "Canal", "Llave",
]

# Fechas SIN hora (se guardan como Date)
COLUMNAS_FECHA = ["Fecha de última conversión"]

# Fechas CON hora (Datetime) -- Silver desempata Primer/Repetido por fecha Y HORA.
COLUMNAS_FECHA_HORA = ["Fecha de creación"]

# Si alguna de estas viene como texto (ej. Mes = "Agosto"), sácala de esta lista.
COLUMNAS_ENTERAS = ["Dia", "Año"]

FORMATOS_FECHA = [
    "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d",
    "%d/%m/%Y %H:%M:%S", "%d/%m/%Y",
    "%m/%d/%Y %H:%M:%S", "%m/%d/%Y",
    "%d-%m-%Y",
]

# Época real de los seriales de Excel (sistema 1900 con su bug de año bisiesto).
EPOCA_EXCEL = date(1899, 12, 30)
SERIAL_MIN, SERIAL_MAX = 20000, 60000   # rango plausible (~1954 a ~2064)


# --------------------------- utilidades ---------------------------
def clave(nombre: str) -> str:
    """Normaliza un nombre de columna para poder emparejarlo pese a tildes,
    mayúsculas, espacios dobles o guiones bajos."""
    txt = unicodedata.normalize("NFKD", str(nombre))
    txt = "".join(c for c in txt if not unicodedata.combining(c))
    txt = txt.lower().replace("_", " ").replace("/", " ")
    return " ".join(txt.split())


def texto_limpio(col: pl.Expr) -> pl.Expr:
    """Cast a texto, recorta espacios y convierte vacíos en null."""
    limpio = col.cast(pl.Utf8, strict=False).str.strip_chars()
    return pl.when(limpio.str.len_chars() == 0).then(None).otherwise(limpio)


def expr_fecha(nombre: str, dtype: pl.DataType) -> pl.Expr:
    col = pl.col(nombre)

    if dtype == pl.Date:
        return col.alias(nombre)
    if dtype in (pl.Datetime, pl.Datetime("us"), pl.Datetime("ms"), pl.Datetime("ns")):
        return col.dt.date().alias(nombre)
    if dtype.is_temporal():
        return col.cast(pl.Date, strict=False).alias(nombre)

    if dtype.is_numeric():
        serial = col.cast(pl.Float64, strict=False).round(0).cast(pl.Int64, strict=False)
        return (pl.lit(EPOCA_EXCEL, dtype=pl.Date) + pl.duration(days=serial)).alias(nombre)

    txt = texto_limpio(col)
    por_texto = pl.coalesce(
        [txt.str.to_datetime(format=f, strict=False) for f in FORMATOS_FECHA]
    ).dt.date()
    serial = txt.cast(pl.Float64, strict=False).round(0).cast(pl.Int64, strict=False)
    por_serial = pl.lit(EPOCA_EXCEL, dtype=pl.Date) + pl.duration(days=serial)
    return pl.coalesce([por_texto, por_serial]).alias(nombre)


def expr_fecha_hora(nombre: str, dtype: pl.DataType) -> pl.Expr:
    """Igual que expr_fecha pero CONSERVA la hora (Datetime)."""
    col = pl.col(nombre)

    if dtype == pl.Date:
        return col.cast(pl.Datetime("us"), strict=False).alias(nombre)
    if dtype.is_temporal():
        return col.cast(pl.Datetime("us"), strict=False).alias(nombre)

    if dtype.is_numeric():
        serial = col.cast(pl.Float64, strict=False)
    else:
        serial = texto_limpio(col).cast(pl.Float64, strict=False)

    serial = pl.when(serial.is_between(SERIAL_MIN, SERIAL_MAX)).then(serial)
    dias = serial.floor().cast(pl.Int64, strict=False)
    segundos = ((serial - serial.floor()) * 86400).round(0).cast(pl.Int64, strict=False)
    por_serial = (pl.lit(datetime(EPOCA_EXCEL.year, EPOCA_EXCEL.month, EPOCA_EXCEL.day),
                         dtype=pl.Datetime("us"))
                  + pl.duration(days=dias, seconds=segundos))

    if dtype.is_numeric():
        return por_serial.alias(nombre)

    txt = texto_limpio(col)
    por_texto = pl.coalesce(
        [txt.str.to_datetime(format=f, strict=False, time_unit="us") for f in FORMATOS_FECHA]
    )
    return pl.coalesce([por_texto, por_serial]).alias(nombre)


def expr_entero(nombre: str, dtype: pl.DataType) -> pl.Expr:
    col = pl.col(nombre)

    if dtype.is_integer():
        return col.cast(pl.Int64, strict=False).alias(nombre)
    if dtype.is_numeric():
        return col.round(0).cast(pl.Int64, strict=False).alias(nombre)

    return (
        texto_limpio(col)
        .str.replace_all(r"[^0-9\-]", "")
        .cast(pl.Int64, strict=False)
        .alias(nombre)
    )


def expr_texto(nombre: str, dtype: pl.DataType) -> pl.Expr:
    col = pl.col(nombre)

    # Evita que un Id numérico salga como "12345.0" o en notación científica.
    if dtype.is_float():
        entero = col.round(0).cast(pl.Int64, strict=False)
        return pl.coalesce([entero.cast(pl.Utf8), texto_limpio(col)]).alias(nombre)
    if dtype.is_temporal():
        return col.cast(pl.Utf8, strict=False).alias(nombre)

    return texto_limpio(col).alias(nombre)


# --------------------------- carga ---------------------------
def leer_excel(ruta: Path, hoja: str | int | None) -> pl.DataFrame:
    # infer_schema_length=0 -> lee TODAS las columnas como texto.
    # Sin esto, calamine infiere Teléfono / Numero_de_identidad como float y
    # polars intenta un strict_cast a Int64 que revienta con números enormes
    # (ej. 5.7314e21). El tipado real lo hace normalizar() más abajo.
    kwargs = {"source": ruta, "infer_schema_length": 0}
    if hoja is not None:
        if isinstance(hoja, int):
            kwargs["sheet_id"] = hoja
        else:
            kwargs["sheet_name"] = hoja
    return pl.read_excel(**kwargs)


def normalizar(df: pl.DataFrame, etiqueta: str,
               renombrar: dict[str, str] | None = None,
               ignorar: list[str] | None = None) -> pl.DataFrame:
    """Alinea el DataFrame al esquema COLUMNAS y tipa cada columna. Solo unión
    estructural (renombrar/tipar) -- nada de cálculo de negocio."""
    if renombrar:
        objetivo = {clave(k): v for k, v in renombrar.items()}
        cambios = {c: objetivo[clave(c)] for c in df.columns if clave(c) in objetivo}
        cambios = {k: v for k, v in cambios.items() if v not in df.columns or k == v}
        if cambios:
            df = df.rename(cambios)

    ignorar_claves = {clave(c) for c in (ignorar or [])}
    mapa = {clave(c): c for c in df.columns}

    faltantes, usados = [], set()
    exprs: list[pl.Expr] = []

    for objetivo in COLUMNAS:
        real = mapa.get(clave(objetivo))

        if real is None:
            faltantes.append(objetivo)
            if objetivo in COLUMNAS_FECHA:
                exprs.append(pl.lit(None, dtype=pl.Date).alias(objetivo))
            elif objetivo in COLUMNAS_FECHA_HORA:
                exprs.append(pl.lit(None, dtype=pl.Datetime("us")).alias(objetivo))
            elif objetivo in COLUMNAS_ENTERAS:
                exprs.append(pl.lit(None, dtype=pl.Int64).alias(objetivo))
            else:
                exprs.append(pl.lit(None, dtype=pl.Utf8).alias(objetivo))
            continue

        usados.add(real)
        dtype = df.schema[real]
        df = df.rename({real: objetivo}) if real != objetivo else df

        if objetivo in COLUMNAS_FECHA:
            exprs.append(expr_fecha(objetivo, dtype))
        elif objetivo in COLUMNAS_FECHA_HORA:
            exprs.append(expr_fecha_hora(objetivo, dtype))
        elif objetivo in COLUMNAS_ENTERAS:
            exprs.append(expr_entero(objetivo, dtype))
        else:
            exprs.append(expr_texto(objetivo, dtype))

    sobrantes = [c for c in df.columns
                 if c not in usados and c not in COLUMNAS
                 and clave(c) not in ignorar_claves]

    salida = df.select(exprs)

    if faltantes:
        print(f"    ! columnas ausentes (se llenan con null): {faltantes}")
    if sobrantes:
        print(f"    ! columnas ignoradas: {sobrantes}")

    for c in COLUMNAS_ENTERAS:
        if c in faltantes:
            continue
        no_nulos_origen = df.select(pl.col(c).is_not_null().sum()).item()
        no_nulos_final = salida.select(pl.col(c).is_not_null().sum()).item()
        perdidos = no_nulos_origen - no_nulos_final
        if perdidos > 0:
            print(f"    ! '{c}': {perdidos:,} valores no se pudieron convertir a entero. "
                  f"Si viene como texto, sácala de COLUMNAS_ENTERAS.")

    for c in COLUMNAS_FECHA_HORA:
        if c in faltantes:
            continue
        sin_fecha = salida.select(pl.col(c).is_null().sum()).item()
        if sin_fecha:
            print(f"    ! '{c}': {sin_fecha:,} filas sin fecha parseada")

    if AGREGAR_ORIGEN_ARCHIVO:
        salida = salida.with_columns(pl.lit(etiqueta).alias("Archivo_Origen"))

    return salida


def cargar_archivos(archivos: list[dict],
                    renombrar: dict[str, str] | None = None,
                    ignorar: list[str] | None = None) -> list[pl.DataFrame] | None:
    """Lee y normaliza una lista de archivos. None si falta alguno."""
    partes: list[pl.DataFrame] = []
    for cfg in archivos:
        ruta = Path(cfg["path"])
        if not ruta.exists():
            print(f"[X] No existe: {ruta}")
            return None

        print(f"[>] Leyendo {ruta.name} ...")
        crudo = leer_excel(ruta, cfg.get("hoja"))
        print(f"    {crudo.height:,} filas x {crudo.width} columnas")

        partes.append(normalizar(crudo, ruta.stem, renombrar, ignorar))
    return partes


def consolidar(partes: list[pl.DataFrame], etiqueta: str) -> pl.DataFrame:
    consolidado = pl.concat(partes, how="vertical")
    print(f"\n[=] Consolidado {etiqueta}: {consolidado.height:,} filas")

    if DEDUP_EXACTO:
        antes = consolidado.height
        consolidado = consolidado.unique(keep="first", maintain_order=True)
        print(f"[=] Dedup exacto: -{antes - consolidado.height:,} filas")

    return consolidado


def escribir_local(consolidado: pl.DataFrame, salida: str) -> None:
    destino = Path(salida)
    destino.parent.mkdir(parents=True, exist_ok=True)
    consolidado.write_parquet(destino, compression="zstd", statistics=True)
    mb = destino.stat().st_size / 1024**2
    print(f"[OK] {destino}  ({mb:,.1f} MB)")


def main() -> int:
    if not ARCHIVOS:
        print("No hay archivos configurados en ARCHIVOS.")
        return 1

    # ---------------- salida 1: seguimiento (2024-2026) ----------------
    partes = cargar_archivos(ARCHIVOS)
    if partes is None:
        return 1

    seguimiento = consolidar(partes, "2024-2026 (seguimiento)")
    escribir_local(seguimiento, SALIDA_LOCAL)
    subir_a_s3(seguimiento, S3_KEY_SEGUIMIENTO, "Seguimiento 2024-2026")

    if not GENERAR_HISTORICO:
        return 0

    # ---------------- salida 2: histórico (2022-2026), SIN enriquecer ----------------
    print(f"\n{'='*70}\n[>] Uniendo el histórico (2022-2023 + 2024-2026), sin calcular nada\n{'='*70}")

    partes_hist = cargar_archivos(ARCHIVOS_HISTORICO, RENOMBRAR_HISTORICO, IGNORAR_HISTORICO)
    if partes_hist is None:
        print("[X] Falta algún acumulado histórico: se omite la segunda salida.")
        return 1

    # 2022-2023 primero (van sin Programa/Canal/CH/Datos Completos/Llave -- Silver
    # las calcula), después los años ya completos.
    historico = consolidar([*partes_hist, *partes], "2022-2026 (histórico, crudo)")
    escribir_local(historico, SALIDA_HISTORICO_LOCAL)
    subir_a_s3(historico, S3_KEY_HISTORICO, "Histórico 2022-2026 (crudo)")

    return 0


if __name__ == "__main__":
    sys.exit(main())
