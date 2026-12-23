#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
SILVER — Matriculas Cohorte  (Pipeline Orquestado / Silver / matriculas_silver.py)
====================================================================================================
DESCRIPTION: Continúa la línea Bronze -> Silver del pipeline de Matrículas (UMV), grano Cohorte.

Toda la lógica de negocio (cruce con Recibos, cruce con Contact Details, conteos, ventana de 90
días, Fecha de Validación de Ingreso, OUTER APPLY para Canal_Final, Programa estandarizado, Estado
por matriz de Aperturas) vive en matriculas_silver_common.py -- compartida con matriculas_mes_silver.py
(grano Mes), que corre exactamente el mismo pipeline sobre un Bronze distinto. Este archivo solo fija
la configuración específica de Cohorte (Bronze de entrada, clave de Silver de salida) y llama a
ejecutar_silver_matriculas().

Requiere, ya actualizados en S3, ANTES de correr esto:
  - Bronze/recibos_bronze.py       -> Bronze/Recibos/Recibos.parquet
  - Bronze/matriculas_bronze.py    -> Bronze/Matriculas/Matriculas.parquet
  - Silver/contact_details_silver.py -> Contact_Details_Consolidado.parquet (KEY_CONTACT)
                                      e Historico_Leads.parquet (KEY_CONTACT_HISTORICO)

----------------------------------------------------------------------------------------------------
ESTRUCTURA DE LA TABLA FINAL
(s3://umv-bi/Marketing_y_Ventas/UMV/Silver/Matriculas/Matriculas_Validadas.parquet)
----------------------------------------------------------------------------------------------------
Ver el header de matriculas_silver_common.py (COLUMNAS_BASE) para el detalle columna por columna.

DEPENDENCIES (pip):
  - polars, boto3, pyarrow, openpyxl
====================================================================================================
"""

import os

from matriculas_silver_common import ejecutar_silver_matriculas

# --- Entrada (Bronze, en S3) ---
KEY_COHORTE = os.getenv("KEY_COHORTE", "Marketing_y_Ventas/UMV/Bronze/Matriculas/Matriculas.parquet")

# --- Salida (Silver, en S3) ---
KEY_SILVER = os.getenv(
    "KEY_SILVER",
    "Marketing_y_Ventas/UMV/Silver/Matriculas/Matriculas_Validadas.parquet",
)
S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Silver/Matriculas/_backups"


def main():
    ejecutar_silver_matriculas(
        key_bronze=KEY_COHORTE,
        key_silver=KEY_SILVER,
        backup_prefix=S3_BACKUP_PREFIX,
        nombre_backup="Matriculas_Validadas",
        etiqueta="Silver Matriculas Cohorte",
    )


if __name__ == "__main__":
    main()
