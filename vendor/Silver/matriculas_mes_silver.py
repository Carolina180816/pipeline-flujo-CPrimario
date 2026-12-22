#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
SILVER — Matriculas Mes  (Pipeline Orquestado / Silver / matriculas_mes_silver.py)
====================================================================================================
DESCRIPTION: Bronze/Matriculas_Mes.parquet (S3) -> Silver/Matriculas_Mes_Validadas.parquet (S3),
en la MISMA carpeta que Silver/matriculas_silver.py (Matriculas Cohorte): Silver/Matriculas/.

Corre el MISMO pipeline que la línea de Cohorte (matriculas_silver.py): cruce con Recibos para
N_Cedula/Email, cruce con Contact Details POR CÉDULA Y POR EMAIL, conteos, ventana de 90 días,
Fecha de Validación de Ingreso, OUTER APPLY para Canal_Final y demás campos finales, Programa
estandarizado (Dim_Programas) y Estado (matriz de Aperturas) -- toda esa lógica vive en
matriculas_silver_common.py, compartida entre los dos grano. Bronze Mes trae Interlocutor y
Fecha_Contabilizacion igual que Cohorte, así que el cruce aplica sin cambios.

Requiere, ya actualizado en S3, ANTES de correr esto:
  - Bronze/matriculas_mes_bronze.py -> Bronze/Matriculas/Matriculas_Mes.parquet
  - Bronze/recibos_bronze.py       -> Bronze/Recibos/Recibos.parquet
  - Silver/contact_details_silver.py -> Contact_Details_Consolidado.parquet (KEY_CONTACT)
                                      e Historico_Leads.parquet (KEY_CONTACT_HISTORICO)

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL
(s3://umv-bi/Marketing_y_Ventas/UMV/Silver/Matriculas/Matriculas_Mes_Validadas.parquet)
----------------------------------------------------------------------------------------------------
Ver el header de matriculas_silver_common.py (COLUMNAS_BASE) para el detalle columna por columna --
mismo esquema que Matriculas_Validadas.parquet (Cohorte), incluyendo Canal_Final y Programa.

DEPENDENCIES (pip):
  - polars, boto3, pyarrow, openpyxl
====================================================================================================
"""

import os

from matriculas_silver_common import ejecutar_silver_matriculas

# --- Entrada (Bronze, en S3) ---
KEY_BRONZE_MES = os.getenv("KEY_BRONZE_MES", "Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas_Mes.parquet")

# --- Salida (Silver, en S3) ---
KEY_SILVER_MES = os.getenv(
    "KEY_SILVER_MES",
    "Marketing_y_Ventas/UMV/Silver/Matriculas/Matriculas_Mes_Validadas.parquet",
)
S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Silver/Matriculas/_backups"


def main() -> int:
    ejecutar_silver_matriculas(
        key_bronze=KEY_BRONZE_MES,
        key_silver=KEY_SILVER_MES,
        backup_prefix=S3_BACKUP_PREFIX,
        nombre_backup="Matriculas_Mes_Validadas",
        etiqueta="Silver Matriculas Mes",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
