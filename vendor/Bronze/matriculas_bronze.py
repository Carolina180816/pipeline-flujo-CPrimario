"""
====================================================================================================
BRONZE — Matriculas  (Pipeline Orquestado / Bronze / matriculas_bronze.py)
====================================================================================================
DESCRIPTION: SharePoint (login headless con cuenta de servicio) -> Excel -> limpieza ->
enriquecimiento con Recibos -> upsert a Bronze/Matriculas.parquet en S3.

Requiere que Recibos Bronze (Bronze/recibos_bronze.py) haya corrido ANTES: este script lee
s3://umv-bi/Marketing_y_Ventas/UMV/Bronze/Recibos/Recibos.parquet para traer N_Cedula / Email_Recibos
por Interlocutor/Cliente. Si el parquet de Recibos no existe, sigue igual pero sin ese enriquecimiento.

REQUISITO: la cuenta USER_SP / PASS_SP debe ser una cuenta de servicio sin verificación en dos
pasos. Si en algún momento se le activa MFA, este script deja de funcionar y hay que volver al
flujo manual o migrar a un App Registration de Azure AD (OAuth app-only).

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL (s3://umv-bi/Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas.parquet)
----------------------------------------------------------------------------------------------------
  Interlocutor            str      llave de cruce con Recibos.Cliente
  Codigo_Centro_Costo      str
  Nombres, Apellidos       str
  Credito                  str
  Matr_Academica           str
  Matr_Financiera          str
  Rectoria                 str
  Sede                     str
  Periodo_Academico        str
  Categoria                str
  Nivel_Academico          str
  Nivel_Formacion          str
  Descripcion_Metodologia  str
  Snies                    str
  Codigo_SAP               str
  Codigo_Banner            str
  Programa_Base            str      programa crudo (sin estandarizar)
  Financiacion             str
  Icetex                   str
  Credito_Convenio         str
  Modo_Pago                str
  Tipo_Estudiante          str
  Num_Factura              str
  Concepto_Matricula       str
  Num_Pedido               str      junto con Interlocutor: llave de dedup / delta contra S3
  Cant_Matricula           Int64
  Ingreso_Bruto            float64
  Beca, Descuento, Vr_Alivio, Desc_Pronto_Pago, Patrocinio, Recargo, Subsidio  float64
  Credito_Convenio_Val     float64
  Credito_Icetex_Val       float64
  Ingreso_Neto             float64
  Fecha_Contabilizacion    datetime
  Observaciones            str
  Periodo_CCP              datetime  periodo de cohorte (usado por Matriculas Silver / Metas)
  Categoria_Periodo        str
  N_Cedula                 str      <- Recibos.NIF (por Interlocutor=Cliente)
  Email_Recibos            str      <- Recibos.Correo (por Interlocutor=Cliente)
  ETL_Load_Date            datetime  fecha de carga de este registro (o de relleno retroactivo)

DEPENDENCIES (pip):
  - playwright   (+ `playwright install chromium` la primera vez)
  - pandas, numpy, pyarrow, duckdb, boto3

Login, búsqueda del archivo en SharePoint y limpieza de columnas viven en
matriculas_utils.py, compartidos con matriculas_mes_bronze.py (mismo sitio/
carpeta, casi el mismo esquema). Lo que es específico de Cohorte -- el cruce
con Recibos y el upsert incremental contra S3 -- se queda acá.
====================================================================================================
"""
import io
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb
import asyncio

# Credenciales / región / bucket de AWS: UN solo archivo general para todo el pipeline
# (Pipeline Orquestado/Common/aws_config.py -- ver su encabezado para rotarlas).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common.aws_config import (  # noqa: E402
    AWS_REGION, GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3,
    configurar_duckdb, exportar_credenciales_a_entorno, s3_key_exists,
)

from matriculas_utils import (descargar_excel_de_sharepoint, RENOMBRAR, norm_clave,
                              limpiar_matriculas, truncar_fechas_a_segundos,
                              fechas_a_timestamp_ms)

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN — SHAREPOINT (sitio/cuenta compartidos en matriculas_utils.py)
# ─────────────────────────────────────────────────────────────
NOMBRE_ARCHIVO = "Consolidado Matrículas Cohorte.xlsx"
HOJA_EXCEL = "Hoja 1"

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN — AWS / S3
# AWS_REGION / S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE vienen del archivo
# general Common/aws_config.py (importado arriba). Acá solo lo propio de esta etapa.
# ─────────────────────────────────────────────────────────────
S3_KEY_MATRICULAS = "Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas.parquet"
S3_KEY_RECIBOS    = "Marketing_y_Ventas/UMV/Bronze/Recibos/Recibos.parquet"

S3_BACKUP_PREFIX   = "Marketing_y_Ventas/UMV/Bronze/Matriculas/_backups"
RELLENAR_NULLS_ETL = True

# duckdb (httpfs) y pyarrow leen las credenciales del entorno, no del cliente de boto3.
exportar_credenciales_a_entorno()

s3 = cliente_s3()
S3_URI_MATRICULAS = f"s3://{S3_BUCKET}/{S3_KEY_MATRICULAS}"
S3_URI_RECIBOS    = f"s3://{S3_BUCKET}/{S3_KEY_RECIBOS}"


# ═════════════════════════════════════════════════════════════
# CÁLCULOS + UPSERT A S3 (sync) — específico de Cohorte
# ═════════════════════════════════════════════════════════════
def init_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    configurar_duckdb(con)
    return con


def procesar_y_subir(df: pd.DataFrame):
    print("[2/7] Renombrando columnas...")
    df = df.rename(columns=RENOMBRAR)
    print(f"      {len(df.columns)} columnas tras renombrado")

    print("[3/7] Trayendo N_Cedula y Email desde el parquet de Recibos...")
    con = init_duckdb()

    if not s3_key_exists(S3_KEY_RECIBOS, s3):
        print("      ⚠️  El parquet de Recibos NO existe en S3. Sin enriquecimiento.")
        df_recibos = pd.DataFrame(columns=["Cliente", "N_Cedula", "Email_Recibos"])
    else:
        t0 = time.time()
        df_recibos = con.execute(f"""
            SELECT Cliente, MAX(NIF) AS N_Cedula, MAX(Correo) AS Email_Recibos
            FROM read_parquet('{S3_URI_RECIBOS}')
            WHERE Cliente IS NOT NULL
            GROUP BY Cliente
        """).fetch_df()
        print(f"      {len(df_recibos):,} clientes únicos en Recibos ({time.time()-t0:.1f}s)")

    df["Interlocutor"]    = pd.to_numeric(df["Interlocutor"], errors="coerce")
    df_recibos["Cliente"] = pd.to_numeric(df_recibos["Cliente"], errors="coerce")
    df = df.merge(df_recibos, left_on="Interlocutor", right_on="Cliente", how="left").drop(columns=["Cliente"])
    print(f"      Con N_Cedula      : {df['N_Cedula'].notna().sum():,}")
    print(f"      Con Email_Recibos : {df['Email_Recibos'].notna().sum():,}")

    print("\n[4/7] Limpiando datos...")
    # limpiar_matriculas() vuelve a aplicar RENOMBRAR (no-op acá, ya renombradas
    # arriba) + parsea fechas + norm_clave(Num_Pedido, Interlocutor) + decimales
    # + Cant_Matricula + strip de texto. N_Cedula es específico de Cohorte
    # (sale del merge con Recibos, Mes no lo tiene) así que se limpia aparte.
    df = limpiar_matriculas(df)
    df["N_Cedula"] = df["N_Cedula"].apply(
        lambda x: None if pd.isna(x) else str(x).strip().replace(".0", "") or None
    )
    print(f"      Limpieza completada — {len(df):,} filas × {len(df.columns)} columnas")

    print("\n[5/7] Comparando con el parquet de Matrículas en S3...")
    parquet_existe = s3_key_exists(S3_KEY_MATRICULAS, s3)
    print(f"      Parquet de Matrículas existe en S3 : {parquet_existe}")

    if parquet_existe:
        t0 = time.time()
        df_claves = con.execute(f"""
            SELECT Interlocutor, Num_Pedido FROM read_parquet('{S3_URI_MATRICULAS}')
            WHERE Interlocutor IS NOT NULL AND Num_Pedido IS NOT NULL
        """).fetch_df()
        df_claves["Interlocutor"] = df_claves["Interlocutor"].apply(norm_clave)
        df_claves["Num_Pedido"]   = df_claves["Num_Pedido"].apply(norm_clave)
        claves_existentes = set(zip(df_claves["Interlocutor"], df_claves["Num_Pedido"]))
        print(f"      Claves en S3 : {len(claves_existentes):,} ({time.time()-t0:.1f}s)")
    else:
        claves_existentes = set()
        print("      Parquet no existe aún — se creará desde cero")

    clave_df = list(zip(df["Interlocutor"], df["Num_Pedido"]))
    mask_nuevo = [(i is not None and p is not None and (i, p) not in claves_existentes) for i, p in clave_df]
    df_nuevos     = df[mask_nuevo].copy()
    df_existentes = df[[not m for m in mask_nuevo]]
    print(f"      Ya existen (omitir) : {len(df_existentes):,}")
    print(f"      Nuevos a escribir   : {len(df_nuevos):,}")

    hay_nuevos = len(df_nuevos) > 0
    nulls_etl = 0
    if not hay_nuevos and parquet_existe and RELLENAR_NULLS_ETL:
        nulls_etl = con.execute(f"""
            SELECT COUNT(*) FROM read_parquet('{S3_URI_MATRICULAS}') WHERE ETL_Load_Date IS NULL
        """).fetchone()[0]
        print(f"      ETL_Load_Date NULL en el parquet : {nulls_etl:,}")

    if not hay_nuevos and nulls_etl == 0:
        print("\n[OK] No hay registros nuevos ni NULLs en ETL_Load_Date. Parquet ya actualizado.")
        con.close()
        return

    print("\n[6/7] Actualizando parquet en S3...")
    t0 = time.time()
    filas_existentes = 0
    filas_rellenadas = 0
    etl_timestamp = datetime.now().replace(microsecond=0)

    if hay_nuevos:
        df_nuevos["ETL_Load_Date"] = etl_timestamp

    if parquet_existe:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY_MATRICULAS)
        existente_bytes = obj["Body"].read()
        df_existente = pq.read_table(io.BytesIO(existente_bytes)).to_pandas()
        filas_existentes = len(df_existente)

        if "ETL_Load_Date" not in df_existente.columns:
            df_existente["ETL_Load_Date"] = pd.NaT

        if RELLENAR_NULLS_ETL:
            mask_null = df_existente["ETL_Load_Date"].isna()
            filas_rellenadas = int(mask_null.sum())
            if filas_rellenadas > 0:
                df_existente.loc[mask_null, "ETL_Load_Date"] = etl_timestamp

        if hay_nuevos:
            columnas_ref = list(df_existente.columns)
            for c in columnas_ref:
                if c not in df_nuevos.columns:
                    df_nuevos[c] = None
            extras = set(df_nuevos.columns) - set(columnas_ref)
            if extras:
                df_nuevos = df_nuevos.drop(columns=list(extras))
            df_nuevos = df_nuevos[columnas_ref]
            df_final = pd.concat([df_existente, df_nuevos], ignore_index=True)
        else:
            df_final = df_existente
    else:
        df_final = df_nuevos.copy()

    print(f"      Filas totales finales : {len(df_final):,}")

    for col in df_final.columns:
        if df_final[col].dtype == "object":
            tipos = df_final[col].dropna().map(type).unique()
            if len(tipos) > 1:
                df_final[col] = df_final[col].apply(lambda x: None if pd.isna(x) else str(x).strip() or None)

    # Red de seguridad final: corta la fracción de segundo de TODA columna de
    # fecha, incluidas las filas viejas releídas de S3 (df_existente), no solo
    # las nuevas -- así el parquet completo queda siempre con solo
    # año/mes/día/hora/minuto/segundo, sin importar qué precisión traían.
    df_final = truncar_fechas_a_segundos(df_final)

    tabla_final = fechas_a_timestamp_ms(pa.Table.from_pandas(df_final, preserve_index=False))
    buf = io.BytesIO()
    # coerce_timestamps="ms": "ms" es la unidad de timestamp más chica que
    # existe en el spec de Parquet (no hay "segundos"); como los valores ya
    # vienen truncados a segundo entero, bajar a "ms" no pierde nada. Sin
    # esto, pyarrow escribe TIMESTAMP(NANOS) -- Databricks no lo soporta.
    pq.write_table(tabla_final, buf, compression="snappy",
                   coerce_timestamps="ms", allow_truncated_timestamps=True)
    nuevo_bytes = buf.getvalue()

    if GUARDAR_LOCAL:
        destino = RUTA_LOCAL_BASE / S3_KEY_MATRICULAS.split("Marketing_y_Ventas/UMV/", 1)[-1]
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(nuevo_bytes)
        con.close()
        print(f"\n[LOCAL] Guardado en {destino}  ({len(df_final):,} filas)")
        return

    backup_key = None
    if HACER_BACKUP and parquet_existe:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_key = f"{S3_BACKUP_PREFIX}/Matriculas_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": S3_KEY_MATRICULAS})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")

    try:
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY_MATRICULAS, Body=nuevo_bytes)
    except Exception as e:
        print(f"\n  ERROR subiendo parquet: {e}")
        if backup_key:
            print(f"  El backup quedó en s3://{S3_BUCKET}/{backup_key}")
        con.close()
        raise SystemExit(1)

    con.close()
    elapsed = time.time() - t0
    print(f"\n{'='*65}")
    print(f"  Parquet   : s3://{S3_BUCKET}/{S3_KEY_MATRICULAS}")
    print(f"  Filas antes -> ahora : {filas_existentes:,} -> {len(df_final):,}")
    print(f"  Nuevos añadidos      : {len(df_nuevos) if hay_nuevos else 0:,}")
    print(f"  ETL_Load_Date rellenado en exist. : {filas_rellenadas:,}")
    print(f"  Tiempo total         : {elapsed:.1f} s")
    print(f"  Estado               : COMPLETO ✓")
    print(f"{'='*65}")


# ═════════════════════════════════════════════════════════════
# MAIN
# ═════════════════════════════════════════════════════════════
def main():
    excel_bytes = asyncio.run(descargar_excel_de_sharepoint(NOMBRE_ARCHIVO))

    print("[1/7] Leyendo Excel de Matrículas...")
    df = pd.read_excel(io.BytesIO(excel_bytes), sheet_name=HOJA_EXCEL)
    print(f"      {df.shape[0]:,} filas × {df.shape[1]} columnas")

    procesar_y_subir(df)


if __name__ == "__main__":
    main()
