"""
====================================================================================================
BRONZE — Matriculas Mes  (Pipeline Orquestado / Bronze / matriculas_mes_bronze.py)
====================================================================================================
DESCRIPTION: SharePoint (login headless, mismo sitio/carpeta que matriculas_bronze.py) -> descarga
"Consolidado Matrículas Mes.xlsx" -> limpieza -> sube Bronze/Matriculas_Mes.parquet a S3.

Hermano de matriculas_bronze.py: vive en la MISMA carpeta de SharePoint ("Bases y Reportes
Generales/Matriculas") y trae prácticamente el mismo esquema de columnas -- por eso el login,
la búsqueda del archivo y la limpieza de columnas están en matriculas_utils.py, compartidos
entre los dos. Lo que cambia es el nombre del archivo, qué filas trae (grano MES en vez de
grano COHORTE) y que este Bronze se sube completo cada vez (ver "SIN dedup incremental" abajo).

SIN dedup incremental (a diferencia de matriculas_bronze.py)
--------------------------------------------------------------
"Consolidado Matrículas Mes" es un reporte que ya viene consolidado/recalculado de punta a
punta en cada exportación (no un log que crece fila a fila como el de Cohorte), así que este
Bronze reemplaza el parquet completo en cada corrida en vez de comparar y hacer upsert por
Interlocutor+Num_Pedido. Si en el futuro se confirma que sí conviene tratarlo como incremental,
la lógica de dedup/upsert de matriculas_bronze.py se puede reutilizar tal cual.

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL (s3://umv-bi/Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas_Mes.parquet)
----------------------------------------------------------------------------------------------------
Mismo esquema que Bronze/matriculas_bronze.py (ver su propio header) MENOS N_Cedula/Email_Recibos/
ETL_Load_Date (esos son específicos del cruce con Recibos que solo hace la línea de Cohorte):
  Interlocutor, Codigo_Centro_Costo, Nombres, Apellidos, Credito, Matr_Academica, Matr_Financiera,
  Rectoria, Sede, Periodo_Academico, Categoria, Nivel_Academico, Nivel_Formacion,
  Descripcion_Metodologia, Snies, Codigo_SAP, Codigo_Banner, Programa_Base, Financiacion, Icetex,
  Credito_Convenio, Modo_Pago, Tipo_Estudiante, Num_Factura, Concepto_Matricula, Num_Pedido,
  Cant_Matricula, Ingreso_Bruto, Beca, Descuento, Vr_Alivio, Desc_Pronto_Pago, Patrocinio, Recargo,
  Subsidio, Credito_Convenio_Val, Credito_Icetex_Val, Ingreso_Neto, Fecha_Contabilizacion,
  Observaciones, Periodo_CCP, Categoria_Periodo

DEPENDENCIES (pip):
  - playwright   (+ `playwright install chromium` la primera vez)
  - pandas, pyarrow, boto3
====================================================================================================
"""
import io
import sys
import asyncio
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Credenciales / región / bucket de AWS: UN solo archivo general para todo el pipeline
# (Pipeline Orquestado/Common/aws_config.py -- ver su encabezado para rotarlas).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common.aws_config import (  # noqa: E402
    GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3, s3_key_exists,
)

from matriculas_utils import (descargar_excel_de_sharepoint, limpiar_matriculas,
                              truncar_fechas_a_segundos, fechas_a_timestamp_ms)

NOMBRE_ARCHIVO = "Consolidado Matrículas Mes.xlsx"
HOJA_EXCEL     = "Hoja1"    # OJO: sin espacio -- distinto del "Hoja 1" de Cohorte

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN — AWS / S3
# S3_BUCKET / HACER_BACKUP / GUARDAR_LOCAL / RUTA_LOCAL_BASE vienen del archivo general
# Common/aws_config.py (importado arriba). Acá solo la key propia de esta etapa.
# ─────────────────────────────────────────────────────────────
S3_KEY         = "Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas_Mes.parquet"
S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Bronze/Matriculas/_backups"

s3 = cliente_s3()


def subir_a_s3(df: pd.DataFrame) -> None:
    # Corta la fracción de segundo de Fecha_Contabilizacion/Periodo_CCP: solo
    # queda año/mes/día/hora/minuto/segundo. coerce_timestamps="ms" (la unidad
    # de timestamp más chica que existe en Parquet) evita además que pyarrow
    # escriba TIMESTAMP(NANOS), que Databricks no soporta.
    df = truncar_fechas_a_segundos(df)
    tabla = fechas_a_timestamp_ms(pa.Table.from_pandas(df, preserve_index=False))

    if GUARDAR_LOCAL:
        destino = RUTA_LOCAL_BASE / S3_KEY.split("Marketing_y_Ventas/UMV/", 1)[-1]
        destino.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(tabla, destino, compression="snappy",
                       coerce_timestamps="ms", allow_truncated_timestamps=True)
        print(f"\n[LOCAL] Guardado en {destino}  ({len(df):,} filas)")
        return

    print("[3/4] Comparando con S3...")
    filas_antes = None
    if HACER_BACKUP and s3_key_exists(S3_KEY):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_key = f"{S3_BACKUP_PREFIX}/Matriculas_Mes_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": S3_KEY})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
        filas_antes = pq.read_table(io.BytesIO(obj["Body"].read())).num_rows

    print("[4/4] Subiendo (reemplazo completo)...")
    buf = io.BytesIO()
    pq.write_table(tabla, buf, compression="snappy",
                   coerce_timestamps="ms", allow_truncated_timestamps=True)
    s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY, Body=buf.getvalue())

    print(f"\n{'='*65}")
    print(f"  Parquet   : s3://{S3_BUCKET}/{S3_KEY}")
    if filas_antes is not None:
        print(f"  Filas antes -> ahora : {filas_antes:,} -> {len(df):,}")
    else:
        print(f"  Filas : {len(df):,}")
    print(f"  Estado    : COMPLETO ✓")
    print(f"{'='*65}")


def main():
    excel_bytes = asyncio.run(descargar_excel_de_sharepoint(NOMBRE_ARCHIVO))

    print("[1/4] Leyendo Excel de Matrículas Mes...")
    df = pd.read_excel(io.BytesIO(excel_bytes), sheet_name=HOJA_EXCEL)
    print(f"      {df.shape[0]:,} filas × {df.shape[1]} columnas")

    print("[2/4] Limpiando y renombrando...")
    df = limpiar_matriculas(df)
    print(f"      {len(df):,} filas × {len(df.columns)} columnas tras limpieza")

    subir_a_s3(df)


if __name__ == "__main__":
    main()
