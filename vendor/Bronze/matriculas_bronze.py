"""
====================================================================================================
BRONZE — Matriculas  (Pipeline Orquestado / Bronze / matriculas_bronze.py)
====================================================================================================
DESCRIPTION: SharePoint (login headless con cuenta de servicio) -> Excel -> limpieza ->
enriquecimiento con Recibos -> REEMPLAZO COMPLETO de Bronze/Matriculas.parquet en S3.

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
  - pandas, polars, numpy, pyarrow, boto3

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
import polars as pl

# Windows: la consola suele venir en cp1252 y un print con un caracter fuera
# de ese juego (el "COMPLETO ✓" del resumen, las tablas de Polars, texto
# acentuado) lanza UnicodeEncodeError y TUMBA el proceso -- aunque el parquet
# ya este subido, que es justo lo que paso el 17-nov-2026: el traceback
# aparecia DESPUES del put_object y hacia ver como fallida una corrida que
# habia terminado bien. errors="replace" degrada el caracter en vez de
# reventar; en Linux/Airflow (UTF-8) no cambia nada.
for _flujo in (sys.stdout, sys.stderr):
    try:
        _flujo.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError):
        pass
import asyncio

# Credenciales / región / bucket de AWS: UN solo archivo general para todo el pipeline
# (Pipeline Orquestado/Common/aws_config.py -- ver su encabezado para rotarlas).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from Common.aws_config import (  # noqa: E402
    AWS_REGION, GUARDAR_LOCAL, HACER_BACKUP, RUTA_LOCAL_BASE, S3_BUCKET, cliente_s3,
    exportar_credenciales_a_entorno, s3_key_exists,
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
# RELLENAR_NULLS_ETL quedo sin uso al pasar a reemplazo completo: ya no se
# releen filas viejas de S3 a las que haya que rellenarles la fecha. La
# ETL_Load_Date se conserva por llave en [5/7].

# pyarrow lee las credenciales del entorno, no del cliente de boto3.
exportar_credenciales_a_entorno()

s3 = cliente_s3()
S3_URI_MATRICULAS = f"s3://{S3_BUCKET}/{S3_KEY_MATRICULAS}"
S3_URI_RECIBOS    = f"s3://{S3_BUCKET}/{S3_KEY_RECIBOS}"


# ═════════════════════════════════════════════════════════════
# CÁLCULOS + UPSERT A S3 (sync) — específico de Cohorte
# ═════════════════════════════════════════════════════════════
def procesar_y_subir(df: pd.DataFrame):
    print("[2/7] Renombrando columnas...")
    df = df.rename(columns=RENOMBRAR)
    print(f"      {len(df.columns)} columnas tras renombrado")

    print("[3/7] Trayendo N_Cedula y Email desde el parquet de Recibos...")
    # Se lee con boto3 + polars, NO con duckdb/httpfs.
    #
    # POR QUE SE SACO DUCKDB
    # ----------------------
    # read_parquet('s3://...') via httpfs devuelve HTTP 400 de forma
    # INTERMITENTE contra este bucket (es un access-point:
    # umv-bi-<cuenta>-us-west-2-an). Medido el 17-nov-2026: en una misma
    # corrida una lectura del mismo objeto pasaba y la siguiente fallaba, y
    # el bronze moria aca, en el paso 3, antes de escribir nada. boto3 nunca
    # falla sobre ese objeto porque resuelve el endpoint regional.
    #
    # La agregacion es la MISMA que hacia el SQL
    # (SELECT Cliente, MAX(NIF), MAX(Correo) ... WHERE Cliente IS NOT NULL
    # GROUP BY Cliente): verificado 1:1 contra duckdb sobre los 271k recibos
    # -> 169,986 grupos identicos, 0 diferencias en N_Cedula ni en
    # Email_Recibos, mismos no-nulos. polars ya es dependencia del proyecto
    # (requirements.txt) y lo usan los silver, asi que no agrega nada nuevo.
    if not s3_key_exists(S3_KEY_RECIBOS, s3):
        print("      [aviso] El parquet de Recibos NO existe en S3. Sin enriquecimiento.")
        df_recibos = pd.DataFrame(columns=["Cliente", "N_Cedula", "Email_Recibos"])
    else:
        t0 = time.time()
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY_RECIBOS)
        tabla = pl.read_parquet(io.BytesIO(obj["Body"].read()),
                                columns=["Cliente", "NIF", "Correo"])
        df_recibos = (tabla.filter(pl.col("Cliente").is_not_null())
                           .group_by("Cliente")
                           .agg(pl.col("NIF").max().alias("N_Cedula"),
                                pl.col("Correo").max().alias("Email_Recibos"))
                           .to_pandas())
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

    print("\n[5/7] Reconciliando contra el parquet de Matrículas en S3...")
    parquet_existe = s3_key_exists(S3_KEY_MATRICULAS, s3)
    print(f"      Parquet de Matrículas existe en S3 : {parquet_existe}")

    # ---------------------------------------------------------------------
    # REEMPLAZO COMPLETO (antes: upsert append-only)
    # ---------------------------------------------------------------------
    # El Excel es la fuente de verdad: lo que sale de él tiene que salir del
    # Bronze, y lo que cambia en él tiene que cambiar acá.
    #
    # La versión anterior calculaba el delta por (Interlocutor, Num_Pedido),
    # DESCARTABA las filas cuya llave ya estaba en S3 ("Ya existen (omitir)")
    # y hacía concat([df_existente, df_nuevos]). Eso tenía dos efectos que
    # ningún conteo de filas delataba:
    #   - no BORRABA: una matrícula que salía del Excel se quedaba para
    #     siempre en el Bronze (medido el 17-nov-2026: 53 filas huérfanas);
    #   - no ACTUALIZABA: los campos que cambian con el tiempo quedaban
    #     congelados con el valor de la primera carga (203 llaves con
    #     Matr_Academica distinta y 8 con Matr_Financiera en NO cuando el
    #     Excel ya decía SI). Los importes no se veían afectados porque no
    #     cambian, así que el defecto pasaba inadvertido.
    #
    # El supuesto de origen era que el Consolidado Cohorte es un log que solo
    # crece. No lo es: quita filas y reescribe valores. El grano Mes ya hacía
    # reemplazo completo por esta misma razón (ver matriculas_mes_bronze.py).
    #
    # Los pasos [3/7] y [4/7] (enriquecimiento con Recibos y limpieza) corren
    # sobre TODO el Excel antes de llegar acá, así que reemplazar no pierde el
    # cruce con Recibos: se recalcula completo en cada corrida.
    etl_timestamp = datetime.now().replace(microsecond=0)
    filas_existentes = 0
    etl_previas = {}

    if parquet_existe:
        t0 = time.time()
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY_MATRICULAS)
        df_existente = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()
        filas_existentes = len(df_existente)

        # ETL_Load_Date se CONSERVA por llave: es la fecha en que cada
        # matrícula se vio por primera vez, no la de la última corrida. Sin
        # esto, regenerar completo la pisaría toda con el timestamp de hoy.
        if "ETL_Load_Date" in df_existente.columns:
            prev = df_existente[["Interlocutor", "Num_Pedido", "ETL_Load_Date"]].copy()
            prev["Interlocutor"] = prev["Interlocutor"].apply(norm_clave)
            prev["Num_Pedido"]   = prev["Num_Pedido"].apply(norm_clave)
            prev = prev.dropna(subset=["ETL_Load_Date"])
            etl_previas = dict(zip(zip(prev["Interlocutor"], prev["Num_Pedido"]),
                                   prev["ETL_Load_Date"]))
        del df_existente
        print(f"      Filas en S3 (se reemplazan) : {filas_existentes:,} ({time.time()-t0:.1f}s)")
        print(f"      ETL_Load_Date conservadas   : {len(etl_previas):,}")
    else:
        print("      Parquet no existe aún - se creará desde cero")

    print("\n[6/7] Reemplazando parquet en S3...")
    t0 = time.time()

    df_final = df.copy()
    claves_final = list(zip(df_final["Interlocutor"], df_final["Num_Pedido"]))
    df_final["ETL_Load_Date"] = [etl_previas.get(k, etl_timestamp) for k in claves_final]

    set_final = set(claves_final)
    filas_nuevas = sum(1 for k in claves_final if k not in etl_previas)
    filas_bajas  = sum(1 for k in etl_previas if k not in set_final)
    print(f"      Filas del Excel (fuente de verdad) : {len(df_final):,}")
    print(f"      Llaves nuevas                      : {filas_nuevas:,}")
    print(f"      Llaves que salieron del Excel      : {filas_bajas:,}")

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
        raise SystemExit(1)

    elapsed = time.time() - t0
    print(f"\n{'='*65}")
    print(f"  Parquet   : s3://{S3_BUCKET}/{S3_KEY_MATRICULAS}")
    print(f"  Filas antes -> ahora : {filas_existentes:,} -> {len(df_final):,}")
    print(f"  Llaves nuevas        : {filas_nuevas:,}")
    print(f"  Bajas (salieron del Excel) : {filas_bajas:,}")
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
