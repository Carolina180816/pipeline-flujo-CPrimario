#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
BRONZE — Recibos  (Pipeline Orquestado / Bronze / recibos_bronze.py)
====================================================================================================
DESCRIPTION: SharePoint (login headless) -> toma el recibo MÁS RECIENTE de la MISMA carpeta de
donde bajan las matrículas -> limpieza/dedup/delta -> upsert a Bronze/Recibos.parquet en S3.

ORIGEN (cambió en octubre 2026)
  Antes: carpeta COMPARTIDA del OneDrive de Oscar Arias, cuenta mercadeo.uvi@uniminuto.edu,
         con subcarpetas por mes ("08. AGOSTO") de las que se tomaba la del mes actual.
  Ahora: el mismo sitio/carpeta/cuenta que Matrículas -- ver WEB_URL_FIJO / CARPETA_FIJA /
         USER_SP en Bronze/matriculas_utils.py, que es también el que hace el login y la
         descarga. Se busca el archivo más reciente cuyo nombre contenga TERMINO ("recibos"),
         bajando hasta PROFUNDIDAD_BUSQUEDA subcarpetas.

Prerrequisito de: Matriculas Bronze (Bronze/matriculas_bronze.py) enriquece cada matrícula con
N_Cedula / Email_Recibos leyendo este mismo parquet, así que Recibos SIEMPRE debe correr antes.

Login headless en cada corrida con la cuenta de servicio de matriculas_utils.py (SIN MFA).
REQUISITO: si algún día se le activa MFA a esa cuenta, este script se cuelga en el login y hay
que volver al flujo manual o migrar a un App Registration de Azure AD.

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL (s3://umv-bi/Marketing_y_Ventas/UMV/Bronze/Recibos/Recibos.parquet)
----------------------------------------------------------------------------------------------------
  Doc_Comercial     Int64    llave única del recibo (dedup / delta contra S3)
  No_Concepto       str
  Cliente           str      llave de cruce con Matriculas.Interlocutor
  Tp_ID             str
  NIF               str      cédula -> N_Cedula en Matriculas Bronze
  Nombre            str
  Apellido          str
  Apellido2         str
  Correo            str      -> Email_Recibos en Matriculas Bronze
  Programa          str
  Clase_Pedido      str
  Valido_A          datetime
  Creado_El         datetime
  Hora              str
  Exito             Int64
  Convenio          str
  Tipo              str

Llave de dedup de "errores de reportería" (mismo recibo repetido en el reporte):
  CLAVE_DEDUP = [Cliente, Programa, Creado_El, Hora]  (se queda con el Doc_Comercial más alto)

DEPENDENCIES (pip):
  - playwright   (+ `playwright install chromium` la primera vez)
  - pandas, numpy, openpyxl, pyarrow, duckdb, boto3
====================================================================================================
"""

import io
import re
import sys
import time
import asyncio
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb

# Recibos baja de la MISMA carpeta de SharePoint que Matrículas: login, búsqueda y descarga
# salen del módulo compartido (Bronze/matriculas_utils.py).
from matriculas_utils import (CARPETA_FIJA, USER_SP, WEB_URL_FIJO,
                              descargar_excel_de_sharepoint,
                              descargar_mas_reciente_de_sharepoint)

# Credenciales / región / bucket de AWS: UN solo archivo general para todo el pipeline
# (Pipeline Orquestado/Common/aws_config.py -- ver su encabezado para rotarlas).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common.aws_config import (  # noqa: E402
    GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3,
    configurar_duckdb, exportar_credenciales_a_entorno, s3_key_exists, uri,
)

# Carpeta de esta etapa dentro de "Pipeline Orquestado" — ancla los archivos
# locales (logs de auditoría) a esta carpeta sin importar desde dónde se
# invoque el script.
BASE_DIR = Path(__file__).resolve().parent

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN — ORIGEN (SharePoint, la MISMA carpeta de Matrículas)
# ─────────────────────────────────────────────────────────────
# Desde octubre 2026 los recibos se toman de la misma carpeta de SharePoint que
# "Consolidado Matrículas Cohorte/Mes.xlsx" -- antes venían de una carpeta COMPARTIDA del
# OneDrive de Oscar Arias, con otra cuenta de servicio (mercadeo.uvi@uniminuto.edu) y una
# estructura de subcarpetas por mes ("08. AGOSTO") que ya no aplica.
#
# El sitio, la carpeta y la cuenta son los de matriculas_utils.py (WEB_URL_FIJO /
# CARPETA_FIJA / USER_SP): si cambian, se cambian ahí una sola vez para las tres etapas.

# Nombre EXACTO del archivo, si algún día pasa a ser fijo (como los de Matrículas).
# Vacío = se busca por TERMINO y se toma el más reciente, igual que antes.
NOMBRE_ARCHIVO = ""

# Término que debe contener el nombre del archivo de recibos dentro de la carpeta.
TERMINO = "recibos"

MESES = {"enero": 1, "febrero": 2, "marzo": 3, "abril": 4, "mayo": 5, "junio": 6,
         "julio": 7, "agosto": 8, "septiembre": 9, "setiembre": 9, "octubre": 10,
         "noviembre": 11, "diciembre": 12}

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN — AWS / S3
# ─────────────────────────────────────────────────────────────
# S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE vienen del archivo general
# Common/aws_config.py (importado arriba). Acá solo lo propio de esta etapa.
S3_KEY    = "Marketing_y_Ventas/UMV/Bronze/Recibos/Recibos.parquet"

S3_BACKUP_PREFIX = "Marketing_y_Ventas/Scala_UniMin_DB/Recibos/_backups"

CLAVE_DEDUP = ["Cliente", "Programa", "Creado_El", "Hora"]

# duckdb (httpfs) y pyarrow leen las credenciales del entorno, no del cliente de boto3.
exportar_credenciales_a_entorno()

s3 = cliente_s3()
S3_URI = uri(S3_KEY)

COLS_FINALES = [
    "Doc_Comercial", "No_Concepto", "Cliente",
    "Tp_ID", "NIF", "Nombre", "Apellido", "Apellido2", "Correo",
    "Programa", "Clase_Pedido", "Valido_A", "Creado_El", "Hora",
    "Exito", "Convenio", "Tipo",
]


# ═════════════════════════════════════════════════════════════
# PARTE A — DESCARGA DESDE SHAREPOINT (async)
# El login, el recorrido de carpetas y los reintentos de descarga viven en
# matriculas_utils.py, compartidos con las dos etapas de Matrículas.
# ═════════════════════════════════════════════════════════════
def _fecha_de_nombre(nombre: str):
    """Saca la fecha del nombre del archivo ("Recibos 13 de agosto de 2026.xlsx"). None si el
    nombre no la trae -- en ese caso se usa la fecha de modificación en SharePoint."""
    m = re.search(r"(\d{1,2})\s+de\s+([a-záéíóúñ]+)\s+de\s+(\d{4})", nombre.lower())
    if m:
        mm = MESES.get(m.group(2))
        if mm:
            try:
                return datetime(int(m.group(3)), mm, int(m.group(1)))
            except ValueError:
                pass
    return None


async def obtener_excel_mas_reciente() -> bytes:
    """Baja el Excel de recibos de la MISMA carpeta de SharePoint que Matrículas.

    Dos modos, según NOMBRE_ARCHIVO:
      - vacío (por defecto): se queda con el archivo más reciente cuyo nombre contenga
        TERMINO ("recibos"), tomando la fecha del nombre y, si no la trae, la de
        modificación. Es el mismo criterio que se usaba en la carpeta de OneDrive.
      - con un nombre exacto: baja ese archivo y nada más (como Matrículas).
    """
    if NOMBRE_ARCHIVO:
        return await descargar_excel_de_sharepoint(NOMBRE_ARCHIVO)
    return await descargar_mas_reciente_de_sharepoint(
        TERMINO, fecha_de_nombre=_fecha_de_nombre
    )


# ═════════════════════════════════════════════════════════════
# PARTE B — LIMPIEZA + DEDUP + UPSERT A S3 (sync) — misma lógica del script original
# ═════════════════════════════════════════════════════════════
def init_duckdb():
    con = duckdb.connect()
    configurar_duckdb(con)
    return con


def procesar_y_subir(excel_bytes: bytes):
    print("[1/6] Leyendo Excel...")
    _scan = pd.read_excel(io.BytesIO(excel_bytes), header=None, nrows=25, dtype=str)
    _hrow = 0
    for _i in range(len(_scan)):
        _vals = [str(v).strip() for v in _scan.iloc[_i].tolist()]
        if "Doc. Comercial" in _vals:
            _hrow = _i
            break
    df_raw = pd.read_excel(io.BytesIO(excel_bytes), header=_hrow)
    df_raw.columns = [str(c).strip() for c in df_raw.columns]
    print(f"      Encabezados en fila {_hrow} | {df_raw.shape[0]:,} filas")

    print("[2/6] Limpiando y renombrando...")
    df = df_raw.rename(columns={
        "Doc. Comercial": "Doc_Comercial",
        "Clase de pedido": "Clase_Pedido",
        "Válido a": "Valido_A",
        "Éxito": "Exito",
        "Tp.ID": "Tp_ID",
        "N.I.F.1": "NIF",
        "Nombre 1": "Nombre",
        "Apellido.1": "Apellido2",
        "Correo electr.": "Correo",
        "No.Concep": "No_Concepto",
        "Creado el": "Creado_El",
    })

    faltan = [c for c in COLS_FINALES if c not in df.columns]
    if faltan:
        print(f"      [!] columnas ausentes, se crean vacías: {faltan}")
        for c in faltan:
            df[c] = None
    df = df[COLS_FINALES].copy()

    for col in ["Valido_A", "Creado_El"]:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    df["Hora"] = df["Hora"].apply(lambda x: None if pd.isna(x) else str(x).strip() or None)
    df["Exito"] = pd.to_numeric(df["Exito"], errors="coerce").astype("Int64")
    df["NIF"] = df["NIF"].apply(lambda x: None if pd.isna(x) else str(x).strip().replace(".0", ""))

    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].apply(lambda x: None if pd.isna(x) else str(x).strip() or None)

    df["Doc_Comercial"] = pd.to_numeric(df["Doc_Comercial"], errors="coerce").astype("Int64")
    df = df[df["Doc_Comercial"].notna()].copy()
    print(f"      {len(df):,} filas limpias | Doc_Comercial únicos: {df['Doc_Comercial'].nunique():,}")

    print("[3/6] Dedup de errores de reportería...")
    filas_pre_dedup = len(df)
    mask = df[CLAVE_DEDUP].notna().all(axis=1)
    df_ded = df[mask].copy().sort_values("Doc_Comercial", ascending=False)
    df_sin = df[~mask].copy()
    df_cons = df_ded.drop_duplicates(subset=CLAVE_DEDUP, keep="first")
    df_desc = df_ded.loc[df_ded.index.difference(df_cons.index)].copy()
    df = pd.concat([df_cons, df_sin], ignore_index=True)

    quitados = filas_pre_dedup - len(df)
    print(f"      Errores de reportería: {quitados:,} | Filas tras dedup: {len(df):,}")
    if quitados > 0:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        log = BASE_DIR / f"recibos_descartados_{ts}.csv"
        df_desc.to_csv(log, index=False, encoding="utf-8-sig")
        print(f"      Auditoría -> {log}")

    print("[4/6] Comparando con S3...")
    existe = s3_key_exists(S3_KEY, s3)
    con = init_duckdb()

    if existe:
        t = time.time()
        existentes = {r[0] for r in con.execute(
            f"SELECT DISTINCT Doc_Comercial FROM read_parquet('{S3_URI}') "
            f"WHERE Doc_Comercial IS NOT NULL").fetchall()}
        print(f"      Doc_Comercial en S3 : {len(existentes):,} ({time.time()-t:.1f}s)")
    else:
        existentes = set()
        print("      Parquet no existe aún — se crea desde cero")

    df_nuevos = df[~df["Doc_Comercial"].isin(existentes)].copy()
    print(f"      Nuevos a escribir   : {len(df_nuevos):,}")

    if len(df_nuevos) == 0:
        print("\n[OK] No hay registros nuevos. El parquet ya está al día.")
        con.close()
        return

    print("[5/6] Actualizando parquet en S3...")
    filas_existentes = 0

    if existe:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
        df_existente = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()
        filas_existentes = len(df_existente)
        columnas_ref = list(df_existente.columns)
        for c in columnas_ref:
            if c not in df_nuevos.columns:
                df_nuevos[c] = None
        df_nuevos = df_nuevos[columnas_ref]
        df_final = pd.concat([df_existente, df_nuevos], ignore_index=True)
    else:
        df_final = df_nuevos.copy()

    print(f"      Filas finales : {len(df_final):,}")

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df_final, preserve_index=False), buf, compression="snappy")
    nuevo_bytes = buf.getvalue()

    if GUARDAR_LOCAL:
        destino = RUTA_LOCAL_BASE / S3_KEY.split("Marketing_y_Ventas/UMV/", 1)[-1]
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(nuevo_bytes)
        con.close()
        print(f"\n[LOCAL] Guardado en {destino}  ({len(df_final):,} filas)")
        return

    backup_key = None
    if HACER_BACKUP and existe:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_key = f"{S3_BACKUP_PREFIX}/Recibos_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key,
                        CopySource={"Bucket": S3_BUCKET, "Key": S3_KEY})
        print(f"      Backup -> s3://{S3_BUCKET}/{backup_key}")

    print("[6/6] Subiendo...")
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY, Body=nuevo_bytes)
    except Exception as e:
        print(f"\n  ERROR subiendo parquet: {e}")
        if backup_key:
            print(f"  Backup en s3://{S3_BUCKET}/{backup_key}")
        con.close()
        raise SystemExit(1)

    con.close()

    print(f"\n{'='*60}")
    print(f"  Parquet             : s3://{S3_BUCKET}/{S3_KEY}")
    print(f"  Filas antes / ahora : {filas_existentes:,} / {len(df_final):,}")
    print(f"  Nuevos añadidos     : {len(df_nuevos):,}")
    print(f"  Errores reportería  : {quitados:,}")
    print(f"  Estado              : COMPLETO ✓")
    print(f"{'='*60}")


def main():
    excel_bytes = asyncio.run(obtener_excel_mas_reciente())
    procesar_y_subir(excel_bytes)


if __name__ == "__main__":
    main()
