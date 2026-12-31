#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PIPELINE UNIFICADO — Inversión (por canal) + Metas (por mes y por cohorte,
a nivel Programa y abiertas por Canal)

Antes eran dos scripts (metas.py + metas_por_canal.py) que se editaban en
paralelo y se desincronizaban con facilidad (mismo criterio de negocio,
copiado a mano en dos archivos). Se unificaron en este único script: el
bloque "POR CANAL" de más abajo reusa exactamente las mismas funciones de
carga/prorrateo (cargar_inversion, cargar_leads_generales,
cargar_inversion_clever, bolsa_y_directa, pct_por_grano,
cargar_leads_consolidado, clave_programa, a_fecha, _cumplimiento,
_aplicar_cortes_confianza) que el consolidado a nivel Programa -- un cambio
de criterio hecho una sola vez arriba se hereda automáticamente abajo.

Salidas:
  1) Inversion_Prorrateo_Por_Canal.xlsx
  2) consolidado_metas_mes.parquet       / consolidado_metas_cohorte.parquet
     (+ las versiones aditivas *_bi.parquet para Power BI)
  3) metas_por_canal_mes.parquet         / metas_por_canal_cohorte.parquet
     (mismo detalle que (2) pero sin colapsar el Canal -- Facebook/Google/
     Tiktok/LinkedIn/Clever/Referidos/... en vez de solo el total por programa)

Reglas vigentes:
  * Inversión: la pauta se prorratea POR CANAL con la bolsa de "Campañas
    Generales" de Facebook, Google y Tiktok; el share sale de los leads
    Completos de Contact Details. Clever es inversión directa (leads x CPL).
    Desde el 31-dic-2026 la inversión real va CON IVA (INVERSION_CON_IVA):
    pauta y Clever. La Meta de inversión NO se toca: sale tal cual del Excel.
  * Real del Tipo "Lead": sale de Consolidado_Leads.parquet (Contact Details +
    Clever + Referidos), no del silver.
  * Conversion = Matriculas / Lead.
  * CPL = inversión TOTAL (incluye Clever) / leads pagos = Facebook + Google +
    Tiktok + LinkedIn + Clever. El Clever que entra es el que viene de
    fuente="clever" en Consolidado_Leads.parquet (el Excel de Clever); el
    canal "Clever" dentro de fuente=contact_details no existe en ese parquet
    porque ya se excluye aguas arriba (Consolidado.py::EXCLUIR_CANAL_POR_FUENTE),
    para no contar el mismo lead dos veces.
  * Cumplimiento = Real / Meta.
  * Región: todo lo que traen los parquets de Región cuenta como Región.

Reglas propias del detalle POR CANAL (ver sección más abajo):
  * Matrículas por canal: Canal = Canal_Final. Cohorte sale de
    Matriculas_Validadas.parquet (RUTA_MATRICULAS, fecha = Periodo_CCP); mes
    sale de Matriculas_Mes_Validadas.parquet (RUTA_MATRICULAS_MES_VALIDADAS,
    fecha = Fecha_Contabilizacion) -- mismo esquema que el de cohorte,
    validado al grano mes.
  * Meta de Matrículas por canal: Historico Metas.xlsx no abre matrículas por
    canal (solo trae "Matrículas Digital" a nivel Programa) -- se repite la
    Meta del Programa en cada fila de Canal de ese Programa+Fecha (no se
    reparte/prorratea, se copia tal cual). Ver leer_meta_matriculas_programa().
"""

import argparse
import re
import os
import sys
import unicodedata
from pathlib import Path

import pandas as pd
import polars as pl

# =====================================================================
# CONFIG
# =====================================================================
DIR_CANALES = "./"
DIR_SILVER_PAUTA = "./Silver"
CALENDARIO = "Calendario.parquet"

RUTA_SILVER = "../Contact_Details_Consolidado.parquet"
RUTA_LEADS_CONSOLIDADO = "./Consolidado_Leads.parquet"
RUTA_MATRICULAS = "../Bases Parquet/Matriculas_Validadas.parquet"
# Histórico + grilla viva 2026 ya unidos, generado por Metas/metas_generales.py
# (metas_canal, sube esto mismo a S3 Gold/Metas/Historico Metas.xlsx). Esquema
# nuevo frente al Historico Metas.xlsx viejo: hojas en minúscula ("cohorte"/
# "mes", no "Cohorte"/"Mes"), la hoja cohorte trae la fecha en "Fecha" (no
# "Cohorte Fecha" -- "Cohorte" ahí es solo la etiqueta ENE_26, no la fecha), y
# YA NO TRAE "CR" (columna de Meta de Conversión -- construir_cohorte() y
# leer_metas_mes() la tratan como ausente y la Meta de Conversion queda vacía,
# igual que ya hacía leer_metas_mes() con cualquier columna faltante).
RUTA_EXCEL_METAS = "./Historico Metas.xlsx"
HOJA_METAS_COHORTE = "Cohorte"
HOJA_METAS_MES = "Mes"
CANDIDATAS_FECHA_COHORTE_METAS = ["Cohorte Fecha", "Fecha"]   # esquema viejo / nuevo
RUTA_METAS_MES_IN = "./consolidado_metas_mes.parquet"

RUTA_EXCEL_INVERSION = "Inversion_Prorrateo_Por_Canal.xlsx"
RUTA_SALIDA_MES = "consolidado_metas_mes.parquet"
RUTA_SALIDA_COHORTE = "consolidado_metas_cohorte.parquet"
RUTA_SALIDA_MES_BI = "metas_mes_bi.parquet"
RUTA_SALIDA_COHORTE_BI = "metas_cohorte_bi.parquet"

# --- POR CANAL (detalle sin colapsar Canal, ver sección "POR CANAL" abajo) ---
CANDIDATAS_FECHA_MES_METAS_CANAL = ["Fecha", "Mes Fecha", "Fecha Mes", "Mes"]
RUTA_SALIDA_CANAL_MES = "metas_por_canal_mes.parquet"
RUTA_SALIDA_CANAL_COHORTE = "metas_por_canal_cohorte.parquet"
# Matriculas grano mes: mismo esquema que RUTA_MATRICULAS (Matriculas_Validadas.parquet,
# usado para cohorte) pero validado al grano mes -- trae Canal_Final igual que
# el de cohorte (a diferencia de Consolidado Matrículas Mes.parquet, que no lo trae).
RUTA_MATRICULAS_MES_VALIDADAS = "../Bases Parquet/Matriculas_Mes_Validadas.parquet"

# Canal -> columna del Excel de Metas (Historico Metas.xlsx). Mismos nombres
# de canal que ya usa CAC.py (agregar_participaciones) para las mismas
# columnas, salvo "Orgánico *" que aquí se deja igual que el valor real de
# Consolidado_Leads.Canal ("Orgánico Inbound", no "Inbound").
MAP_LEAD_META_CANAL = {
    "Facebook": "Leads Facebook",
    "Google": "Leads Google",
    "LinkedIn": "Leads Linkedin",
    "Tiktok": "Leads TikTok",
    "Clever": "Leads Clever",
    "Referidos": "Leads Referidos total",
    "Orgánico RR-SS": "Leads Org. RRSS",
    "Orgánico Inbound": "Leads Org. Inbound",
    "Orgánico Página Web": "Leads Org. Web",
    "Programática": "Leads Programatica",
    "ATL": "Leads ATL",
}
MAP_INVERSION_META_CANAL = {
    "Facebook": "Inversión Facebook",
    "Google": "Inversión Google",
    "LinkedIn": "Inversión Linkedin",
    "Tiktok": "Inversión TikTok",
    "Clever": "Inversión Clever",
    "Referidos": "Inversión Referidos",
    "Programática": "Inversión Programatica",
    "ATL": "Inversión ATL",
}
MAP_CPL_META_CANAL = {
    "Facebook": "CPL Facebook",
    "Google": "CPL Google",
    "LinkedIn": "CPL Linkedin",
    "Tiktok": "CPL TikTok",
    "Clever": "CPL Clever",
    "Referidos": "CPL Referidos",
    "Programática": "CPL Programatica",
    "ATL": "CPL ATL",
}

CAL_COL_FECHA = "Fecha"
CAL_COL_COHORTE = "Cohorte_Fecha"

# --- Consolidado de leads ---
LC_FECHA = "Fecha"
LC_COHORTE = "Cohorte_Fecha"
LC_PROGRAMA = "Programa"
LC_CANAL = "Canal"
LC_FUENTE = "fuente"
LC_PROG_ACTIVO = "Programa_Activo"
LC_VALIDACION_FINAL = "Validacion_Final"

# Duplicados de Contact Details (ver Validacion_Final -- Ocurrencia/Validación por
# identidad-email-teléfono, Nueva Medallion/Contact_Details/Consolidado.py y
# contact_details_silver.py): un lead de fuente=contact_details marcado "Registro
# Repetido" NO cuenta como lead nuevo. Clever y Referidos no se tocan -- el criterio
# es específico de Contact Details. Los que vienen null (identificador no
# comparable) NO se excluyen: solo lo EXPLÍCITAMENTE marcado como repetido.
#
# En leads_reales() (Consolidado_Leads.parquet) esto queda automáticamente
# acotado a jul-2026 en adelante porque esa Validacion_Final viene null antes
# de esa fecha (VALIDACION_DESDE en Consolidado.py). Pero cargar_leads_generales()
# lee Validacion_Final de Contact_Details_Consolidado.parquet directo, que SÍ
# está calculado para todo el histórico (2024-2026, sin hueco) -- por eso ahí
# hace falta el mismo corte explícito, ver VALIDACION_DESDE_REPETIDOS abajo.
FILTRAR_REPETIDOS_CONTACT_DETAILS = True

# Corte para el filtro de repetidos en cargar_leads_generales(): antes de esta
# fecha NO se excluye "Registro Repetido" (aunque Validacion_Final lo diga),
# mismo criterio "Desde mes julio 2026" que ya usa Consolidado_Leads.parquet.
VALIDACION_DESDE_REPETIDOS = pl.date(2026, 7, 1)

# Fuentes que entran al Real del Tipo "Lead". None = todas.
FUENTES_LEADS = None

# Ventana de confianza de los datos: antes de estas fechas no se reporta el
# Real (se descarta la fila, no se pone en cero). El corte se aplica en la
# fuente (lk/lk_pagos para leads, inv_real/inv_cpl para inversion) para que
# se herede a las metricas derivadas: CPL (Inversion/Lead_Pagos) y Conversion
# (Matriculas/Lead) tampoco existen antes de CORTE_LEADS, porque su
# denominador ya viene vacio.
CORTE_INVERSION = pl.date(2023, 3, 1)
CORTE_LEADS = pl.date(2024, 1, 1)

# El consolidado marca Programa_Activo: Activo / No Activo / Sin Info (ver
# Nueva Medallion/Contact_Details/Consolidado.py, cruce contra Historico
# Metas). Con True, leads_reales() solo cuenta leads marcados Activo --
# se excluyen tanto "No Activo" como "Sin Info". Mismo criterio que
# FILTRAR_PROGRAMA_INACTIVO en inversion.py (Funnel).
# Solo aplica al grano COHORTE (ver leads_reales): en Leads Mes NO se filtra
# por Programa_Activo, esa columna se calcula por cohorte y no tiene sentido
# en el grano mes.
FILTRAR_PROGRAMA_INACTIVO_LEADS = True

# Denominador de Lead_Pagos / CPL: Facebook, Google, Tiktok, LinkedIn (por
# Contact Details/Referidos) MAS Clever -- el Clever que entra es el de
# fuente="clever" (Consolidado_Leads.parquet ya excluye el canal "Clever"
# dentro de contact_details, ver EXCLUIR_CANAL_POR_FUENTE en Consolidado.py,
# así que agregar "clever" acá no duplica nada).
FUENTES_LEADS_PAGOS = ["contact_details", "referidos", "clever"]
CANALES_PAGOS_CPL_DENOM = ["Google", "Facebook", "Tiktok", "LinkedIn", "Clever"]

VALOR_COMPLETO = "Datos Completos/Incompletos"
EXCLUIR_PROGRAMAS = ["Otro Programa", "false"]

CANALES_PAGOS_CPL = ["Clever", "Google", "Facebook", "Tiktok", "LinkedIn"]

PROGRAMAS_BOLSA = ["Campañas Generales", "Campaña Referidos"]
# ID de campaña (Contact Details) que identifica leads "Generales" (bolsa
# compartida) por canal. Cada entrada es (ID_Campana, fecha_desde) -- fecha_desde
# = None quiere decir que cuenta en todo el histórico.
#
# REGLA (confirmada por negocio): una campaña general se tiene en cuenta DESDE SU
# PRIMER REGISTRO DE LEADS, no desde la fecha en que se agregó a esta config. Por
# eso van en None: el corte lo pone el propio dato.
#   GG_GENERAL-MAESTRIAS -> primer lead mar-2025
#   Posgrado_Google      -> primer lead sep-2026
#
# Antes las dos tenían fecha_desde = 2026-09-01, que para GG_GENERAL-MAESTRIAS
# estaba mal: dejaba fuera del prorrateo sus 123 leads de 2025 (mar-jul 2025 es
# donde tuvo casi todo su volumen) y solo contaba 5. Para Posgrado_Google daba
# igual porque nació en sep-2026, pero se deja en None por coherencia con la
# regla: si aparece un registro anterior, entra solo.
CAMP_GENERAL_LEADS = {
    "Facebook": [("FB_Camp_General", None)],
    "Google": [
        ("Leads_Google_Search_General", None),
        ("GG_GENERAL-MAESTRIAS", None),   # primer lead: mar-2025
        ("Posgrado_Google", None),        # primer lead: sep-2026
        ("leads_meta_google_general", pl.date(2026, 11, 30)),  # alta 30-nov-2026 (performance, correo L. Garzón): cuenta desde hoy
    ],
    "Tiktok": [("general_tik-tok", None)],
}
CANALES_PAGOS = ["Facebook", "Google", "Tiktok"]
PROGRAMAS_EXCLUIR_LEADS = ["Otro Programa", "false"]

# Meta de "Lead_Pagos": suma las columnas de canales pagos del Excel de Metas
# -- Facebook, Google, LinkedIn, Programática, TikTok, Clever y Referidos
# Pauta. Nombres tal cual los escribe metas_generales.py (hoja PLANEACIONES).
# NO incluye Referidos Org., Organico *, ni ATL (esos no son "pagos").
#
# OJO: este universo de 7 canales todavía es más amplio que
# CANALES_PAGOS_CPL_DENOM (Real de Lead_Pagos, arriba): Clever ya quedó
# alineado (los dos lo cuentan), pero Programática y Referidos Pauta siguen
# sin un canal equivalente en Consolidado_Leads.parquet, así que el Real
# todavía no los puede sumar.
COLS_LEAD_META_PAGOS = ["Leads Facebook", "Leads Google", "Leads Linkedin",
                        "Leads Programatica", "Leads TikTok", "Leads Clever",
                        "Leads Referidos Pauta"]

CD_CANAL      = "Canal"
CD_PROGRAMA   = "Programa"
CD_ID_CAMPANA = "ID de campaña"
CD_DATOS      = "Datos Completos/Incompletos"
CD_FECHA      = "Fecha de creación"
VALORES_DATOS_OK = ["Completos", "Completo", "Datos Completos"]
ALIAS_CONTACT = {
    "Fecha_Creacion":        CD_FECHA,
    "Fecha de creacion":     CD_FECHA,
    "ID_Campana":            CD_ID_CAMPANA,
    "ID de campana":         CD_ID_CAMPANA,
    "Datos_Completos":       CD_DATOS,
    "Datos Completos":       CD_DATOS,
    "Numero_Identificacion": "Numero_de_identidad",
    "Correo":                "Email",
    "Telefono":              "Teléfono",
}

# "filas" cuenta registros; cualquier otro valor suma la columna de cantidad.
# OJO: 'Cant matricula' no siempre vale 1 (hay 0,5 / 2 / 3 / 4).
CONTEO_MATRICULAS = "filas"
FILTRO_MATRICULAS = {}
COL_PROGRAMA_MATRICULAS = "Programa_Base"
COL_INGRESO_NETO = "Ingreso_Neto"
COL_FECHA_CONTAB_MATRICULAS = "Fecha_Contabilizacion"
# La cohorte de Matriculas (grano cohorte) sale de Periodo_CCP cruzado con el
# calendario (Calendario.parquet), no de Fecha_Contabilizacion: Periodo_CCP es
# el periodo en el que la matrícula realmente cuenta para la cohorte (p.ej.
# cohorte septiembre = todas las matrículas con Periodo_CCP = septiembre).
COL_PERIODO_CCP_MATRICULAS = "Periodo_CCP"

RUTA_MATRICULAS_MES = "./Consolidado Matrículas Mes.parquet"
CANDIDATAS_PROGRAMA_MES = ["Programa Base", "Programa", "Programa_Base"]
# Grano MES = Fecha Contabilización de Factura (Periodo_CCP es solo para
# cohorte, ver construir_cohorte()).
CANDIDATAS_FECHA_MES = ["Fecha Contabilización de Factura", "Fecha de contabilización",
                        "Fecha Contabilizacion de Factura", "Fecha_Contabilizacion",
                        "Fecha de Contabilización"]
COL_CANT_MATRICULA_MES = "Cant matricula"
# Ingresos_Digital al grano MES sale de este mismo archivo (Consolidado
# Matrículas Mes), cuyo encabezado escribe "Ingreso neto" con espacio -- no
# "Ingreso_Neto" como Matriculas_Validadas.parquet (fuente de cohorte).
CANDIDATAS_INGRESO_NETO_MES = ["Ingreso_Neto", "Ingreso neto", "Ingreso Neto"]

RUTA_REGION_COHORTE = "./Consolidado Matrículas Cohorte Región.parquet"
RUTA_REGION_MES     = "./Consolidado Matrículas Mes Región.parquet"
CANDIDATAS_FECHA_REGION = ["Fecha Contabilización de Factura", "Fecha de contabilización",
                           "Fecha Contabilizacion de Factura", "Fecha de contabilizacion",
                           "Fecha_Contabilizacion"]
COL_PROGRAMA_REGION = "Programa"
COL_INGRESO_NETO_REGION = "Ingreso neto"
COL_CANT_REGION = "Cant matricula"
COL_CCP_REGION = "Periodo CCP"
COL_SEGMENTO_REGION = "Observaciones Financieras"
FILTRAR_SEGMENTO_REGION = False
SEGMENTOS_REGION = ["Región"]
COHORTE_REGION_DESDE = "periodo_ccp"   # "calendario" | "periodo_ccp"
INGRESOS_REGION_EN_MES = False

TIPOS = ["Lead", "Lead_Pagos", "Matriculas", "Inversion", "CPL", "Conversion",
         "Ingresos_Digital", "Ingresos_Region", "Matriculas_Region"]
COLS_CPL = ["CPL Facebook", "CPL Google", "CPL Linkedin", "CPL Programatica",
            "CPL TikTok", "CPL Clever", "CPL Referidos", "CPL ATL"]
COL_INGRESOS_DIGITAL = "Ingresos Digital"
COL_INGRESOS_REGION = "Ingresos Región"
COL_MATRICULAS_REGION = "Matrículas Región"

CANALES_SILVER = ["Facebook", "Google", "LinkedIn", "Tiktok"]

# ===========================================================================
# PAUTA DESDE S3
# ===========================================================================
# Antes los Silver de pauta se leían SOLO del disco (DIR_SILVER_PAUTA), así
# que esta etapa dependía de que alguien hubiera copiado ahí los parquet
# frescos. En la práctica quedaban viejos: el 3-nov-2026 los locales eran del
# 8-oct mientras los publicados ya iban al 27-oct.
#
# Ahora se siembran de S3 antes de calcular. Los archivos locales quedan como
# respaldo: si una descarga falla, cargar_inversion() usa lo que haya en disco
# (ya tolera canales ausentes).
#
# Se leen los de Dana/, que es la línea que publica el flujo de C Primario.
# LinkedIn NO está en esa lista porque no vive en Dana/: su último dato es de
# 2024-12 y es historia congelada, así que se baja aparte desde la raíz
# (PAUTA_S3_CANALES_CONGELADOS, abajo). Omitirlo del todo NO es opción: se
# lleva 31,3 M de los cortes de 2024. Clever tampoco está, y no por descuido
# -- no se paga por click, así que no tiene Silver de pauta: su inversión la calcula
# cargar_inversion_clever() con CPL_Clever.xlsx y la TRM.
#
#   METAS_PAUTA_S3=0   -> no baja nada, usa solo los locales
#   METAS_PAUTA_PREFIJO=... -> otro prefijo (p.ej. el de la raíz, sin Dana/)
PAUTA_S3_ACTIVO = os.getenv("METAS_PAUTA_S3", "1") not in ("0", "false", "False")
PAUTA_S3_PREFIJO = os.getenv("METAS_PAUTA_PREFIJO",
                             "Marketing_y_Ventas/UMV/Silver/Pauta/Dana/")
PAUTA_S3_CANALES = ["Facebook", "Google", "Tiktok"]

# CANALES CONGELADOS: historia fija que NINGÚN pipeline regenera, y que por eso
# no vive en Dana/ sino en la raíz Silver/Pauta/.
#
# LinkedIn murió en dic-2024 (272 filas, may–dic 2024, ~31,3 M COP, repartidas
# en solo tres programas: Gerencia Estratégica de RR.HH., Maestría en
# Administración de Empresas y Gerencia de Proyectos). Antes cuadraba de pura
# suerte: el directorio Silver local era 'Nueva Medallion/Silver/', donde había
# quedado tirado el LinkedIn_Silver.parquet del pipeline viejo. Cuando el flujo
# de C Primario pasó a armar su workspace desde cero, ese archivo dejó de estar
# y cargar_inversion() lo saltó CALLADO (su `continue`), así que los cortes
# jul/ago/oct-2024 perdieron 14,3 / 9,7 / 7,0 M sin que ningún conteo lo
# delatara. Es el mismo golpe que tumbó a CAC.py el 1-dic-2026, solo que allá
# reventó con NoSuchKey y acá falló en silencio.
#
# La ruta es la MISMA que ya lee Nueva Medallion/CAC/CAC.py, para que el
# histórico congelado tenga un único lugar canónico. No se pone en Dana/ a
# propósito: Dana/ es lo que PRODUCE el flujo de C Primario, y LinkedIn no lo
# produce nadie.
PAUTA_S3_PREFIJO_CONGELADO = os.getenv(
    "METAS_PAUTA_PREFIJO_CONGELADO", "Marketing_y_Ventas/UMV/Silver/Pauta/")
PAUTA_S3_CANALES_CONGELADOS = ["LinkedIn"]


def _s3_y_bucket():
    """(cliente, bucket) resolviendo credenciales en dos pasos.

    1. El ENTORNO. Es lo que exporta el flujo de C Primario antes de invocar
       este script como subproceso.
    2. Common/aws_config.py del repo, si está importable. OJO: la ruta relativa
       cambia según desde dónde corra este archivo -- en el repo es
       Metas/ -> Nueva Medallion/ -> raíz -> 'Pipeline Orquestado', pero
       vendorizado es vendor/Common/. Se prueban las dos.
    """
    import boto3
    if os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY"):
        return (boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-west-2")),
                os.getenv("S3_BUCKET"))

    aqui = Path(__file__).resolve()
    for cand in (aqui.parent.parent.parent / "Pipeline Orquestado", aqui.parent.parent):
        if (cand / "Common" / "aws_config.py").exists():
            sys.path.insert(0, str(cand))
            from Common.aws_config import (  # noqa: E402
                AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_BUCKET)
            return (boto3.client("s3", aws_access_key_id=AWS_ACCESS_KEY_ID,
                                 aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
                                 region_name=AWS_REGION), S3_BUCKET)
    raise RuntimeError(
        "no encontré credenciales de AWS: ni en el entorno "
        "(AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY/S3_BUCKET) ni un "
        "Common/aws_config.py importable")


def sembrar_pauta_de_s3(dir_destino) -> None:
    """Baja los Silver de pauta de S3 a dir_destino, donde los busca
    cargar_inversion(). No aborta si falla: deja lo local y avisa."""
    if not PAUTA_S3_ACTIVO:
        print(f"  [pauta] METAS_PAUTA_S3=0: se usan los Silver locales de "
              f"{dir_destino}")
        return

    destino = Path(dir_destino)
    destino.mkdir(parents=True, exist_ok=True)
    try:
        s3, bucket = _s3_y_bucket()
    except Exception as e:
        print(f"  [pauta] no pude armar el cliente de S3 ({e}); se usan los "
              f"Silver locales", file=sys.stderr)
        return

    def _bajar(canal, prefijo, etiqueta=""):
        key = f"{prefijo}{canal}_Silver.parquet"
        local = destino / f"{canal}_Silver.parquet"
        try:
            s3.download_file(bucket, key, str(local))
            print(f"     [OK] {canal:<10} {local.stat().st_size / 1048576:>7.1f} MB{etiqueta}")
        except Exception as e:
            existe = " (se usa la copia local)" if local.exists() else " (SIN DATO)"
            print(f"     [FALTA] {canal}: {e}{existe}", file=sys.stderr)

    print(f"  [pauta] bajando Silver de s3://{bucket}/{PAUTA_S3_PREFIJO}")
    for canal in PAUTA_S3_CANALES:
        _bajar(canal, PAUTA_S3_PREFIJO)

    # Los congelados van de la raíz, no de Dana/ (ver PAUTA_S3_CANALES_CONGELADOS).
    if PAUTA_S3_CANALES_CONGELADOS:
        print(f"  [pauta] congelados de s3://{bucket}/{PAUTA_S3_PREFIJO_CONGELADO}")
        for canal in PAUTA_S3_CANALES_CONGELADOS:
            _bajar(canal, PAUTA_S3_PREFIJO_CONGELADO, "  (histórico fijo)")
COL_COP = "Importe gastado (COP)"

# Inversión real CON IVA (31-dic-2026). False vuelve al criterio anterior.
# La pauta toma COL_COP_IVA, la misma columna que usa CAC.py. Esa columna sale
# de la bolsa mensual que se llena a mano en el Excel de cada canal: mientras el
# mes no está cargado viene vacía o igual a COL_COP, y ahí se estima COL_COP x
# (1 + IVA). No se estima antes de CORTE_INVERSION (COL_COP no es confiable en
# esos años) ni en los canales congelados (su bolsa ya es la definitiva).
INVERSION_CON_IVA = True
COL_COP_IVA = "Importe + IVA COP"
FACTOR_IVA = 1.16
PAUTA_PROGRAMA = "Programa"

# --- Programa activo/inactivo por cohorte (solo afecta consolidado_metas_cohorte) ---
# Un programa que la matriz de Aperturas NO marca Activo para esa cohorte se
# excluye de TODAS las filas (Lead, Matriculas, Inversion, CPL, Conversion,
# Ingresos_*, Matriculas_Region) del consolidado por cohorte. El grano mes NO
# se toca: esta regla es explícitamente solo para consolidado_metas_cohorte.
#
# Alcance: la matriz de Aperturas solo cubre las cohortes en HOJAS_APERTURAS_ACT
# (hoy 2025-2026). Una cohorte fuera de ese rango no se puede evaluar -> se
# CONSERVA tal cual, no se excluye. Solo se excluye (Fecha, Programa) cuando la
# cohorte SÍ está cubierta y el programa no aparece marcado Activo en ella.
FILTRAR_PROGRAMAS_INACTIVOS_COHORTE = False
RUTA_APERTURAS = "./Copia de Fechas de inicio  y fin cohortes .xlsx"
HOJAS_APERTURAS_ACT = {2025: "Aperturas 2025", 2026: "Aperturas 2026"}
FILA_ENCABEZADO_APERTURAS = 2
COL_PROGRAMA_APERTURAS = 1
COL_FIN_APERTURAS = "TOTAL APERTURA"
MESES_NUM_AP = {"ENERO": 1, "FEBRERO": 2, "MARZO": 3, "ABRIL": 4, "MAYO": 5,
                "JUNIO": 6, "JULIO": 7, "AGOSTO": 8, "SEPTIEMBRE": 9,
                "OCTUBRE": 10, "NOVIEMBRE": 11, "DICIEMBRE": 12}
# Normalización propia para cruzar contra Aperturas — MISMA regla que usan
# consolidar_leads.py / exportar_aperturas.py / silver_matriculas_standalone.py
# (con PREGRADO fuera y Esp./Mtr. expandidos). Deliberadamente distinta de
# clave_programa() de arriba, que no quita "Pregrado" ni expande abreviaturas:
# tocar clave_programa() afectaría TODOS los cruces del pipeline (leads,
# matrículas, metas, región), no solo este. Si cambian las reglas en esos
# otros scripts, replicalas también acá — no hay import entre ellos.
PALABRAS_IGNORADAS_PROG_AP = ["DE", "DEL", "LA", "EL", "LOS", "LAS", "EN", "Y",
                              "A", "PREGRADO"]
ALIAS_PROGRAMAS_APERTURAS = {
    "Especialización en Gerencia Estrategica de RRHH":
        "Especialización en Gerencia Estratégica de Recursos Humanos",
}

RUTA_TRM_CENTRAL = "./Estandarizacion_TRM.xlsx"
HOJA_TRM_CENTRAL = "Hoja1"
COL_TRM_CENTRAL = "TRM"

MESES_ES = {"enero":1,"febrero":2,"marzo":3,"abril":4,"mayo":5,"junio":6,
            "julio":7,"agosto":8,"septiembre":9,"octubre":10,"noviembre":11,"diciembre":12}
PALABRAS_IGNORADAS = ["EN", "DE", "DEL", "LA", "EL", "LOS", "LAS", "Y", "A"]

_leads_cache = None
SILVER = None


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------
def cargar_trm_central(ruta=RUTA_TRM_CENTRAL, hoja=HOJA_TRM_CENTRAL, col=COL_TRM_CENTRAL) -> dict:
    ruta = Path(ruta)
    if not ruta.exists():
        print(f"  [aviso] falta {ruta}; Clever quedará sin conversión CPL MXN->COP", file=sys.stderr)
        return {}
    df = pd.read_excel(ruta, sheet_name=hoja)
    df = df.rename(columns=lambda c: str(c).replace("\xa0", " ").strip())
    df["mnum"] = df["Mes"].astype(str).str.lower().map(MESES_ES)
    df["Mes_Key"] = df["Año"].astype(str) + "-" + df["mnum"].astype("Int64").astype(str).str.zfill(2)
    return dict(zip(df["Mes_Key"], df[col]))


def clave_programa(expr: pl.Expr) -> pl.Expr:
    patron = r"\b(" + "|".join(PALABRAS_IGNORADAS) + r")\b"
    return (expr.cast(pl.Utf8).str.to_uppercase()
                .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
                .str.replace_all(r"[^A-Z0-9 ]", " ")
                .str.replace_all(patron, " ")
                .str.replace_all(r"\s+", " ").str.strip_chars())


def a_fecha(expr: pl.Expr) -> pl.Expr:
    return expr.cast(pl.Utf8).str.slice(0, 10).str.strptime(pl.Date, "%Y-%m-%d", strict=False)


def _clave_programa_ap_txt(nombre: str) -> str:
    """Normalización de programa para el cruce con Aperturas. Ver comentario
    en PALABRAS_IGNORADAS_PROG_AP sobre por qué es una función aparte de
    clave_programa()."""
    txt = unicodedata.normalize("NFKD", str(nombre))
    txt = "".join(c for c in txt if not unicodedata.combining(c)).upper()
    txt = re.sub(r"\bESP\.?\b", "ESPECIALIZACION", txt)
    txt = re.sub(r"\bMTR\.?\b", "MAESTRIA", txt)
    txt = re.sub(r"[^A-Z0-9 ]", " ", txt)
    palabras = [w for w in txt.split() if w not in PALABRAS_IGNORADAS_PROG_AP]
    return " ".join(palabras)


def _clave_programa_ap(col: str) -> pl.Expr:
    """Misma normalización que _clave_programa_ap_txt, en expresión de Polars."""
    patron = r"\b(" + "|".join(PALABRAS_IGNORADAS_PROG_AP) + r")\b"
    return (pl.col(col).cast(pl.Utf8).str.to_uppercase()
              .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
              .str.replace_all(r"\bESP\.?\b", "ESPECIALIZACION")
              .str.replace_all(r"\bMTR\.?\b", "MAESTRIA")
              .str.replace_all(r"[^A-Z0-9 ]", " ")
              .str.replace_all(patron, " ")
              .str.replace_all(r"\s+", " ").str.strip_chars())


def cargar_programas_activos_cohorte(path=RUTA_APERTURAS) -> pl.DataFrame:
    """Combinaciones (k_prog_ap, Cohorte_Fecha) que la matriz de Aperturas
    marca Activo. Todo lo que NO esté acá se trata como inactivo -- salvo que
    la cohorte esté fuera del rango que cubre la matriz (ver
    FILTRAR_PROGRAMAS_INACTIVOS_COHORTE arriba)."""
    import datetime as _dt
    from openpyxl import load_workbook

    p = Path(path)
    if not p.exists():
        print(f"  [aviso] no existe {p}; no se filtran programas inactivos por cohorte")
        return pl.DataFrame(schema={"k_prog_ap": pl.Utf8, "Cohorte_Fecha": pl.Date})

    alias = {_clave_programa_ap_txt(k): _clave_programa_ap_txt(v)
             for k, v in ALIAS_PROGRAMAS_APERTURAS.items()}

    filas = []
    wb = load_workbook(p, read_only=True, data_only=True)
    for anio, hoja in HOJAS_APERTURAS_ACT.items():
        if hoja not in wb.sheetnames:
            print(f"  [aviso] la hoja '{hoja}' no está en {p.name}")
            continue
        datos = list(wb[hoja].iter_rows(values_only=True))
        enc = datos[FILA_ENCABEZADO_APERTURAS - 1]

        cohortes = {}
        for j, celda in enumerate(enc):
            if j < 1 or celda is None:
                continue
            txt = str(celda).upper()
            if COL_FIN_APERTURAS in txt:
                break
            mes = next((m for m in MESES_NUM_AP if m in txt), None)
            if mes:
                cohortes[j] = _dt.date(anio, MESES_NUM_AP[mes], 1)

        for fila in datos[FILA_ENCABEZADO_APERTURAS:]:
            prog = fila[COL_PROGRAMA_APERTURAS - 1]
            if prog is None or not str(prog).strip():
                break
            k = _clave_programa_ap_txt(str(prog).strip())
            k = alias.get(k, k)
            for j, coh in cohortes.items():
                if fila[j] is True:
                    filas.append({"k_prog_ap": k, "Cohorte_Fecha": coh})
        print(f"      aperturas {anio}: {len(cohortes)} cohortes, hoja '{hoja}'")

    if not filas:
        return pl.DataFrame(schema={"k_prog_ap": pl.Utf8, "Cohorte_Fecha": pl.Date})
    return (pl.DataFrame(filas)
              .unique(subset=["k_prog_ap", "Cohorte_Fecha"])
              .with_columns(pl.col("Cohorte_Fecha").cast(pl.Date)))


def excluir_programas_inactivos(t: pl.DataFrame, activos: pl.DataFrame) -> pl.DataFrame:
    """Saca, del consolidado por COHORTE, todas las filas de (Fecha, Programa)
    donde el programa no está Activo en esa cohorte -- solo para cohortes que
    la matriz de Aperturas sí cubre. Fuera de ese rango (histórico anterior a
    2025, o programas fuera de la matriz) no se toca nada: no hay con qué
    juzgarlos, y filtrar ahí borraría datos reales sin motivo."""
    if not FILTRAR_PROGRAMAS_INACTIVOS_COHORTE or activos.is_empty():
        return t

    cohortes_cubiertas = set(activos["Cohorte_Fecha"].unique().to_list())

    t2 = (t.with_columns(_clave_programa_ap("Programa").alias("_k_prog_ap"))
           .join(activos.with_columns(pl.lit(True).alias("_activo")),
                 left_on=["_k_prog_ap", "Fecha"],
                 right_on=["k_prog_ap", "Cohorte_Fecha"], how="left"))

    en_rango = pl.col("Fecha").is_in(list(cohortes_cubiertas))
    excluye = en_rango & pl.col("_activo").fill_null(False).not_()

    excluidos = (t2.filter(excluye).select(["Fecha", "Programa"]).unique()
                    .sort(["Fecha", "Programa"]))
    if excluidos.height:
        print(f"\n  Programas inactivos excluidos del consolidado por cohorte "
              f"({excluidos.height} combinaciones Fecha+Programa):")
        with pl.Config(tbl_rows=60, fmt_str_lengths=50):
            print(excluidos)

    return t2.filter(~excluye).drop(["_k_prog_ap", "_activo"])


def _clave(nombre: str) -> str:
    txt = unicodedata.normalize("NFKD", str(nombre))
    txt = "".join(c for c in txt if not unicodedata.combining(c))
    txt = txt.lower().replace("_", " ").replace("/", " ")
    return " ".join(txt.split())


def normalizar_contact(cd: pl.DataFrame) -> pl.DataFrame:
    requeridas = [CD_CANAL, CD_PROGRAMA, CD_ID_CAMPANA, CD_DATOS, CD_FECHA]
    destino = {_clave(c): c for c in requeridas}
    for viejo, nuevo in ALIAS_CONTACT.items():
        destino.setdefault(_clave(viejo), nuevo)

    renombres = {}
    for real in cd.columns:
        canon = destino.get(_clave(real))
        if canon and canon != real and canon not in cd.columns:
            renombres[real] = canon
    if renombres:
        cd = cd.rename(renombres)
        print(f"      columnas renombradas en contact details: {renombres}")

    faltan = [c for c in requeridas if c not in cd.columns]
    if faltan:
        print(f"  [aviso] Contact Details no tiene estas columnas: {faltan}", file=sys.stderr)
    return cd


# =====================================================================
# INVERSIÓN
# =====================================================================
def monto_pauta(x: pl.DataFrame, canal: str) -> pl.DataFrame:
    """Agrega 'Monto' al Silver de un canal, con o sin IVA (INVERSION_CON_IVA)."""
    cop = pl.col(COL_COP).cast(pl.Float64)
    if not INVERSION_CON_IVA:
        return x.with_columns(cop.alias("Monto"))
    if COL_COP_IVA not in x.columns:
        print(f"  [pauta] {canal}: no trae '{COL_COP_IVA}'; se estima el IVA "
              f"(x {FACTOR_IVA}) en todos los meses.", file=sys.stderr)
        return x.with_columns((cop * FACTOR_IVA).alias("Monto"))

    con_iva = pl.col(COL_COP_IVA).cast(pl.Float64)
    fecha = pl.col("Fecha").cast(pl.Date, strict=False)
    x = x.with_columns(fecha.dt.truncate("1mo").alias("_mes"))
    # Mes sin la bolsa cargada: el total con IVA no supera al total sin IVA.
    sin_bolsa = ((con_iva.sum().over("_mes") <= cop.sum().over("_mes") * 1.005)
                 & (pl.col("_mes") >= CORTE_INVERSION)
                 & pl.lit(canal not in PAUTA_S3_CANALES_CONGELADOS)).fill_null(False)
    x = x.with_columns(sin_bolsa.alias("_estimar"))
    estimados = (x.filter(pl.col("_estimar") & (cop != 0))
                  .get_column("_mes").unique().sort().to_list())
    if estimados:
        print(f"  [pauta] {canal}: IVA estimado (x {FACTOR_IVA}) en "
              f"{', '.join(m.strftime('%Y-%m') for m in estimados)}: "
              f"el Excel aún no trae la inversión con IVA de ese mes.")
    return x.with_columns(
        pl.when(pl.col("_estimar")).then(cop * FACTOR_IVA)
          .otherwise(pl.coalesce([con_iva, cop * FACTOR_IVA])).alias("Monto")
    ).drop("_mes", "_estimar")


def cargar_inversion(dir_silver_pauta, cal_pl: pl.DataFrame) -> pl.DataFrame:
    dir_silver = Path(dir_silver_pauta)
    piezas = []
    for canal in CANALES_SILVER:
        ruta = dir_silver / f"{canal}_Silver.parquet"
        # Un canal ausente se saltaba CALLADO. Eso fue exactamente lo que se
        # llevó la inversión de LinkedIn de los cortes de 2024 sin que nadie se
        # enterara (ver PAUTA_S3_CANALES_CONGELADOS): la inversión de ese canal
        # queda en CERO y el total del tablero baja, pero ningún conteo lo
        # delata porque no faltan filas, falta un archivo. Ahora avisa.
        if not ruta.exists():
            print(f"  [pauta] FALTA {ruta.name} en {dir_silver} — la inversión de "
                  f"{canal} queda en CERO y los totales por cohorte bajan sin aviso. "
                  f"Si es un canal vivo, revisa la siembra desde S3.", file=sys.stderr)
            continue
        x = pl.read_parquet(ruta)
        if COL_COP not in x.columns:
            print(f"  [pauta] {ruta.name} no trae la columna '{COL_COP}' — "
                  f"la inversión de {canal} queda en CERO.", file=sys.stderr)
            continue
        d = monto_pauta(x, canal).select([
            pl.lit(canal).alias("Canal"),
            pl.col(PAUTA_PROGRAMA).cast(pl.Utf8).alias("Programa"),
            pl.col("Fecha").cast(pl.Date, strict=False).alias("Fecha_Creacion"),
            pl.col("Monto"),
        ]).with_columns([
            pl.col("Fecha_Creacion").dt.strftime("%Y-%m").alias("Mes_Key"),
            pl.col("Programa").is_in(PROGRAMAS_BOLSA).alias("Es_Bolsa"),
        ])
        piezas.append(d)

    inv = pl.concat(piezas, how="vertical_relaxed")
    cal = cal_pl.select(["Fecha_Creacion", "Cohorte_Fecha", "Cohorte_Txt"]).unique(subset=["Fecha_Creacion"])
    return inv.join(cal, on="Fecha_Creacion", how="left")


def cargar_inversion_clever(dir_canales, cal_pl: pl.DataFrame) -> pl.DataFrame:
    indir = Path(dir_canales)
    ruta_leads = indir / "Clever.xlsx"
    ruta_cpl = indir / "CPL_Clever.xlsx"
    if not ruta_leads.exists() or not ruta_cpl.exists():
        print("  [aviso] falta Clever.xlsx o CPL_Clever.xlsx, se omite Clever", file=sys.stderr)
        return pl.DataFrame(schema={"Programa": pl.Utf8, "Fecha_Creacion": pl.Date,
                                    "Mes_Key": pl.Utf8, "Cohorte_Fecha": pl.Date,
                                    "Cohorte_Txt": pl.Utf8, "Inversion_Clever": pl.Float64})

    leads = pd.read_excel(ruta_leads, sheet_name="Leads Clever")
    cpl = pd.read_excel(ruta_cpl, sheet_name="CPL")

    leads = leads[leads["Fecha"].notna()].copy()
    leads["Fecha"] = pd.to_datetime(leads["Fecha"], errors="coerce")
    leads = leads[leads["Fecha"].notna()]
    leads["Mes_Key"] = leads["Fecha"].dt.strftime("%Y-%m")

    def _norm_nivel(s):
        s = unicodedata.normalize("NFKD", str(s))
        s = "".join(c for c in s if not unicodedata.combining(c))
        s = re.sub(r"\bpregado\b", "pregrado", s, flags=re.IGNORECASE)
        return s.strip().upper()

    def _nivel_de_programa(p):
        """El nivel se deduce del NOMBRE del programa: el campo 'Nivel Academico'
        de Clever viene inconsistente y mezclaba CPL de tres niveles."""
        s = unicodedata.normalize("NFKD", str(p))
        s = "".join(c for c in s if not unicodedata.combining(c)).strip().upper()
        if s.startswith("ESPECIALIZACION"):
            return "ESPECIALIZACION"
        if s.startswith("MAESTRIA"):
            return "MAESTRIA"
        return "PREGRADO"

    cpl["NIVEL_norm"] = cpl["NIVEL ACADEMICO"].map(_norm_nivel)
    cpl["Mes_Key"] = pd.to_datetime(cpl["FECHA"]).dt.strftime("%Y-%m")

    trm_map = cargar_trm_central()
    # Sin redondear aquí: el redondeo va una sola vez sobre el total agregado.
    cpl["CPL_COP"] = cpl["CPL MXN"] * cpl["Mes_Key"].map(trm_map)
    if INVERSION_CON_IVA:
        cpl["CPL_COP"] *= FACTOR_IVA
    cpl_map = {(r["Mes_Key"], r["NIVEL_norm"]): r["CPL_COP"] for _, r in cpl.iterrows()}

    leads["Nivel_norm"] = leads["Programa"].map(_nivel_de_programa)
    leads["CPL_COP"] = leads.apply(lambda r: cpl_map.get((r["Mes_Key"], r["Nivel_norm"])), axis=1)
    sin_cpl = leads["CPL_COP"].isna().sum()
    if sin_cpl:
        combos = sorted(set(zip(leads.loc[leads["CPL_COP"].isna(), "Mes_Key"],
                                leads.loc[leads["CPL_COP"].isna(), "Nivel_norm"])))
        print(f"  [aviso] Clever: {sin_cpl} leads sin CPL (mes/nivel no está en "
              f"CPL_Clever.xlsx) se EXCLUYEN: {combos}", file=sys.stderr)
    leads = leads[leads["CPL_COP"].notna()].copy()

    sub = leads[["Programa", "Fecha", "Mes_Key", "CPL_COP"]].copy()
    sub["Programa"] = sub["Programa"].astype(str)
    sub["Mes_Key"] = sub["Mes_Key"].astype(str)
    sub["CPL_COP"] = sub["CPL_COP"].astype("float64")
    sub["Fecha"] = sub["Fecha"].dt.strftime("%Y-%m-%d")
    cl = pl.from_pandas(sub)
    cl = cl.with_columns(
        pl.col("Fecha").str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias("Fecha_Creacion")
    ).drop("Fecha")

    cal = cal_pl.select(["Fecha_Creacion", "Cohorte_Fecha", "Cohorte_Txt"]).unique(subset=["Fecha_Creacion"])
    return cl.join(cal, on="Fecha_Creacion", how="left").rename({"CPL_COP": "Inversion_Clever"})


def clever_por_grano(clever: pl.DataFrame, grano: str) -> pl.DataFrame:
    esquema_vacio = {grano: (pl.Date if grano == "Cohorte_Fecha" else pl.Utf8),
                     "Programa": pl.Utf8, "Leads_Clever": pl.UInt32,
                     "CPL_Promedio": pl.Float64, "Inversion_Clever": pl.Float64}
    if clever.is_empty():
        return pl.DataFrame(schema=esquema_vacio)
    return (clever.group_by(["Programa", grano])
                  .agg([pl.len().alias("Leads_Clever"),
                        pl.col("Inversion_Clever").sum().round().alias("Inversion_Clever")])
                  .with_columns(
                      pl.when(pl.col("Leads_Clever") > 0)
                        .then((pl.col("Inversion_Clever") / pl.col("Leads_Clever")).round())
                        .otherwise(None).alias("CPL_Promedio"))
                  .select([grano, "Programa", "Leads_Clever", "CPL_Promedio", "Inversion_Clever"])
                  .sort([grano, "Programa"]))


def cargar_leads_generales(cd: pl.DataFrame, cal_pl: pl.DataFrame) -> pl.DataFrame:
    """Leads de las campañas generales, para el prorrateo. Sale de Contact
    Details porque necesita 'ID de campaña', que el consolidado no trae."""
    datos_norm = pl.col(CD_DATOS).cast(pl.Utf8).str.strip_chars().str.to_lowercase()
    ok_norm = [v.strip().lower() for v in VALORES_DATOS_OK]

    if FILTRAR_REPETIDOS_CONTACT_DETAILS and LC_VALIDACION_FINAL in cd.columns:
        # Solo se excluye desde VALIDACION_DESDE_REPETIDOS (jul-2026) en adelante,
        # aunque Validacion_Final venga calculado para todo el histórico -- antes
        # de esa fecha se conserva el registro aunque diga "Registro Repetido".
        en_ventana = pl.col(CD_FECHA).cast(pl.Date, strict=False) >= VALIDACION_DESDE_REPETIDOS
        es_repetido = (pl.col(LC_VALIDACION_FINAL) == "Registro Repetido").fill_null(False)
        no_repetido = ~(en_ventana & es_repetido)
        antes = cd.height
        cd = cd.filter(no_repetido)
        print(f"      Contact Details (leads generales): -{antes - cd.height:,} filas "
              f"'Registro Repetido' excluidas (desde {VALIDACION_DESDE_REPETIDOS})")
    elif FILTRAR_REPETIDOS_CONTACT_DETAILS:
        print(f"    ! '{LC_VALIDACION_FINAL}' no está en Contact Details; "
              f"no se filtran duplicados")

    base = cd.select([
        pl.col(CD_CANAL).alias("Canal"),
        pl.col(CD_PROGRAMA).alias("Programa"),
        pl.col(CD_ID_CAMPANA).alias("ID_Campana"),
        datos_norm.alias("Datos_Norm"),
        pl.col(CD_FECHA).cast(pl.Date, strict=False).alias("Fecha_Creacion"),
    ]).filter(
        pl.col("Datos_Norm").is_in(ok_norm) &
        pl.col("Canal").is_in(CANALES_PAGOS) &
        (~pl.col("Programa").cast(pl.Utf8).str.strip_chars().str.to_lowercase()
             .is_in([p.strip().lower() for p in PROGRAMAS_EXCLUIR_LEADS]))
    )

    piezas = []
    for canal, camps in CAMP_GENERAL_LEADS.items():
        for camp, desde in camps:
            filtro = (pl.col("Canal") == canal) & (pl.col("ID_Campana") == camp)
            if desde is not None:
                filtro = filtro & (pl.col("Fecha_Creacion") >= desde)
            piezas.append(base.filter(filtro))
    gen = pl.concat(piezas, how="vertical_relaxed")
    gen = gen.with_columns(pl.col("Fecha_Creacion").dt.strftime("%Y-%m").alias("Mes_Key"))

    cal = cal_pl.select(["Fecha_Creacion", "Cohorte_Fecha", "Cohorte_Txt"]).unique(subset=["Fecha_Creacion"])
    return gen.join(cal, on="Fecha_Creacion", how="left")


def bolsa_y_directa(inv: pl.DataFrame, grano: str):
    bolsa = (inv.filter(pl.col("Es_Bolsa"))
                .group_by(["Canal", grano])
                .agg(pl.col("Monto").sum().alias("Bolsa_Generales_Canal")))
    directa = (inv.filter(~pl.col("Es_Bolsa"))
                  .group_by(["Programa", grano])
                  .agg(pl.col("Monto").sum().alias("Inversion_Directa")))
    return bolsa, directa


def bolsa_sin_prorratear(bolsa: pl.DataFrame, prorrateado_por_canal: pl.DataFrame,
                          grano: str, tolerancia: float = 1.0) -> pl.DataFrame:
    """Parte de la bolsa de Campañas Generales que NO se pudo repartir a ningún programa
    porque ese Canal+periodo no tuvo NINGÚN lead de campaña general (pct_por_grano no tiene
    fila para ese Canal+grano -- el join pct.join(bolsa, how="left") que usan calcular_grano
    / inversion_real_canal / detalle_prorrateo_inversion.py parte de `pct`, así que esa
    porción de la bolsa nunca se toca y desaparece del total sin dejar rastro).

    `prorrateado_por_canal` = lo que sí se repartió, agrupado ["Canal", grano] con la
    columna "Prorrateado" (ver calcular_grano / inversion_real_canal para cómo se arma).

    Devuelve ["Canal", grano, "Monto"] -- solo las combinaciones con diferencia > tolerancia
    (para no arrastrar ruido de redondeo de floats como filas fantasma)."""
    return (bolsa.join(prorrateado_por_canal, on=["Canal", grano], how="left")
                 .with_columns(pl.col("Prorrateado").fill_null(0.0))
                 .with_columns((pl.col("Bolsa_Generales_Canal") - pl.col("Prorrateado")).alias("Monto"))
                 .filter(pl.col("Monto") > tolerancia)
                 .select(["Canal", grano, "Monto"]))


def inversion_clever_por_grano(cl: pl.DataFrame, grano: str) -> pl.DataFrame:
    return (cl.group_by(["Programa", grano])
              .agg(pl.col("Inversion_Clever").sum().alias("Inversion_Clever")))


def pct_por_grano(gen: pl.DataFrame, grano: str) -> pl.DataFrame:
    conteo = (gen.group_by(["Canal", "Programa", grano])
                 .agg(pl.len().alias("Leads_Canal_Programa")))
    total_canal = (conteo.group_by(["Canal", grano])
                         .agg(pl.col("Leads_Canal_Programa").sum().alias("Leads_Total_Canal")))
    total_general = (conteo.group_by(grano)
                           .agg(pl.col("Leads_Canal_Programa").sum().alias("Leads_Total_General")))
    return (conteo.join(total_canal, on=["Canal", grano], how="left")
                  .join(total_general, on=grano, how="left")
                  .with_columns([
                      (pl.col("Leads_Canal_Programa") / pl.col("Leads_Total_Canal"))
                        .alias("Pct_Participacion_Canal"),
                      (pl.col("Leads_Canal_Programa") / pl.col("Leads_Total_General"))
                        .alias("Pct_Del_Total_General"),
                  ]))


def con_subtotales_por_canal(detalle: pl.DataFrame, grano: str) -> pl.DataFrame:
    cols = detalle.columns
    subt = (detalle.group_by([grano, "Canal"])
                   .agg([
                       pl.col("Leads_Canal_Programa").sum().alias("Leads_Canal_Programa"),
                       pl.col("Pct_Participacion_Canal").sum().alias("Pct_Participacion_Canal"),
                       pl.col("Monto_Prorrateado_Canal").sum().alias("Monto_Prorrateado_Canal"),
                       pl.col("Bolsa_Generales_Canal").first().alias("Bolsa_Generales_Canal"),
                       pl.col("Leads_Total_Canal").first().alias("Leads_Total_Canal"),
                   ])
                   .with_columns([
                       pl.lit("(SUBTOTAL CANAL)").alias("Programa"),
                       pl.lit(None, dtype=pl.Int64).alias("Leads_Total_General"),
                       pl.lit(None, dtype=pl.Float64).alias("Pct_Del_Total_General"),
                       pl.lit(1).alias("_orden"),
                   ]))
    if "Mes_Referencia" in cols:
        subt = subt.with_columns(pl.lit(None, dtype=pl.Utf8).alias("Mes_Referencia"))
    subt = subt.select(cols + ["_orden"])

    base = detalle.with_columns(pl.lit(0).alias("_orden"))
    return (pl.concat([base, subt], how="vertical_relaxed")
              .sort([grano, "Canal", "_orden", "Programa"])
              .drop("_orden"))


def calcular_grano(inv: pl.DataFrame, gen: pl.DataFrame, grano: str, clever: pl.DataFrame = None):
    bolsa, directa = bolsa_y_directa(inv, grano)

    # Clever se suma a la inversión directa, pero se conserva aparte porque el
    # CPL lo excluye.
    if clever is not None:
        cl_g = inversion_clever_por_grano(clever, grano)
        directa = (directa.join(cl_g, on=["Programa", grano], how="full", coalesce=True)
                          .with_columns([pl.col("Inversion_Directa").fill_null(0.0),
                                         pl.col("Inversion_Clever").fill_null(0.0)])
                          .with_columns((pl.col("Inversion_Directa") +
                                         pl.col("Inversion_Clever")).alias("Inversion_Directa")))
    else:
        directa = directa.with_columns(pl.lit(0.0).alias("Inversion_Clever"))

    pct = pct_por_grano(gen, grano)

    detalle_calc = (pct.join(bolsa, on=["Canal", grano], how="left")
                       .with_columns(pl.col("Bolsa_Generales_Canal").fill_null(0.0))
                       .with_columns((pl.col("Pct_Participacion_Canal") *
                                      pl.col("Bolsa_Generales_Canal")).alias("Monto_Prorrateado_Canal"))
                       .select([grano, "Programa", "Canal", "Leads_Canal_Programa",
                                "Leads_Total_Canal", "Pct_Participacion_Canal",
                                "Leads_Total_General", "Pct_Del_Total_General",
                                "Bolsa_Generales_Canal", "Monto_Prorrateado_Canal"]))

    if grano == "Cohorte_Fecha":
        mes_ref = (gen.group_by(["Canal", "Programa", grano, "Mes_Key"])
                      .agg(pl.len().alias("_n"))
                      .sort("_n", descending=True)
                      .unique(subset=["Canal", "Programa", grano], keep="first")
                      .select(["Canal", "Programa", grano,
                               pl.col("Mes_Key").alias("Mes_Referencia")]))
        detalle_calc = detalle_calc.join(mes_ref, on=["Canal", "Programa", grano], how="left")

    # Bolsa que ningún programa pudo prorratear (Canal+periodo sin leads de campaña
    # general): se agrega como fila propia "Campañas Generales" para que el total SIEMPRE
    # cierre contra la inversión real de Pauta -- ver bolsa_sin_prorratear().
    prorrateado_por_canal = (detalle_calc.group_by(["Canal", grano])
                                         .agg(pl.col("Monto_Prorrateado_Canal").sum().alias("Prorrateado")))
    faltante = bolsa_sin_prorratear(bolsa, prorrateado_por_canal, grano)
    if faltante.height:
        fila_faltante = faltante.select([
            grano, pl.lit("Campañas Generales").alias("Programa"), "Canal",
            pl.lit(0, dtype=pl.UInt32).alias("Leads_Canal_Programa"),
            pl.lit(None, dtype=pl.UInt32).alias("Leads_Total_Canal"),
            pl.lit(None, dtype=pl.Float64).alias("Pct_Participacion_Canal"),
            pl.lit(None, dtype=pl.UInt32).alias("Leads_Total_General"),
            pl.lit(None, dtype=pl.Float64).alias("Pct_Del_Total_General"),
            pl.col("Monto").alias("Bolsa_Generales_Canal"),
            pl.col("Monto").alias("Monto_Prorrateado_Canal"),
        ])
        if grano == "Cohorte_Fecha":
            fila_faltante = fila_faltante.with_columns(pl.lit(None, dtype=pl.Utf8).alias("Mes_Referencia"))
        detalle_calc = pl.concat([detalle_calc, fila_faltante], how="diagonal_relaxed")
        print(f"  [aviso] Campañas Generales sin leads para prorratear ({grano}): "
              f"{faltante.height} combinación(es) Canal+periodo, {faltante['Monto'].sum():,.0f} COP "
              f"sin repartir -- se agregan como Programa='Campañas Generales'")

    prorrateo = (detalle_calc.group_by([grano, "Programa"])
                             .agg(pl.col("Monto_Prorrateado_Canal").sum()
                                    .alias("Prorrateo_Generales_Total")))

    inversion = (directa.join(prorrateo, on=[grano, "Programa"], how="full", coalesce=True)
                        .with_columns([pl.col("Inversion_Directa").fill_null(0.0),
                                       pl.col("Inversion_Clever").fill_null(0.0),
                                       pl.col("Prorrateo_Generales_Total").fill_null(0.0)])
                        .with_columns((pl.col("Inversion_Directa") +
                                       pl.col("Prorrateo_Generales_Total")).alias("Inversion_Final"))
                        .with_columns((pl.col("Inversion_Final") -
                                       pl.col("Inversion_Clever")).alias("Inversion_Sin_Clever"))
                        .sort([grano, "Programa"]))

    control = (detalle_calc.group_by([grano, "Canal"])
                           .agg([pl.col("Monto_Prorrateado_Canal").sum().alias("Prorrateado"),
                                 pl.col("Bolsa_Generales_Canal").max().alias("Bolsa"),
                                 pl.col("Pct_Participacion_Canal").sum().alias("Suma_Pct")])
                           .with_columns((pl.col("Bolsa") - pl.col("Prorrateado"))
                                           .alias("Bolsa_Sin_Repartir"))
                           .sort([grano, "Canal"]))

    detalle = con_subtotales_por_canal(detalle_calc.sort([grano, "Canal", "Programa"]), grano)
    return detalle, inversion, control


def exportar_excel(res_mes, res_coh, path, clever_mes=None, clever_coh=None, mapa_txt=None):
    det_m, inv_m, ctl_m = res_mes
    det_c, inv_c, ctl_c = res_coh

    def _con_txt(df):
        if mapa_txt is None or df is None or "Cohorte_Fecha" not in df.columns:
            return df
        return df.join(mapa_txt, on="Cohorte_Fecha", how="left")

    with pd.ExcelWriter(path, engine="xlsxwriter") as w:
        inv_m.to_pandas().to_excel(w, sheet_name="Inversion_Mes", index=False)
        det_m.to_pandas().to_excel(w, sheet_name="Detalle_Mes", index=False)
        ctl_m.to_pandas().to_excel(w, sheet_name="Control_Mes", index=False)
        _con_txt(inv_c).to_pandas().to_excel(w, sheet_name="Inversion_Cohorte", index=False)
        _con_txt(det_c).to_pandas().to_excel(w, sheet_name="Detalle_Cohorte", index=False)
        _con_txt(ctl_c).to_pandas().to_excel(w, sheet_name="Control_Cohorte", index=False)
        if clever_mes is not None:
            clever_mes.to_pandas().to_excel(w, sheet_name="Clever_Mes", index=False)
        if clever_coh is not None:
            _con_txt(clever_coh).to_pandas().to_excel(w, sheet_name="Clever_Cohorte", index=False)
    print(f"      Excel escrito: {path}")


def _fecha_por_mes(inversion_mes: pl.DataFrame) -> pl.DataFrame:
    # Real_CPL = Inversion_Final (incluye Clever): el CPL ya cuenta Clever
    # tanto en el numerador (inversión) como en el denominador (Lead_Pagos).
    return inversion_mes.with_columns(
        (pl.col("Mes_Key") + "-01").str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias("Fecha")
    ).select(["Fecha", "Programa",
              pl.col("Inversion_Final").alias("Real_Nuevo"),
              pl.col("Inversion_Final").alias("Real_CPL")])


def _fecha_por_cohorte(inversion_coh: pl.DataFrame) -> pl.DataFrame:
    """La cohorte ya viene como fecha, solo se renombra. No agrupar por
    Cohorte_Txt: ese texto se repite entre años.

    Real_CPL = Inversion_Final (incluye Clever): el CPL ya cuenta Clever tanto
    en el numerador (inversión) como en el denominador (Lead_Pagos)."""
    return (inversion_coh.drop_nulls("Cohorte_Fecha")
                         .select([pl.col("Cohorte_Fecha").alias("Fecha"), "Programa",
                                  pl.col("Inversion_Final").alias("Real_Nuevo"),
                                  pl.col("Inversion_Final").alias("Real_CPL")]))


def _inversion_por_llave(inv_fecha: pl.DataFrame):
    """Devuelve (inv_real, inv_cpl) agregados por Fecha+k_prog. Se agrega para
    que variantes de escritura del mismo programa no hagan fan-out en el join."""
    inv_agg = (inv_fecha.with_columns(clave_programa(pl.col("Programa")).alias("k_prog"))
                        .group_by(["Fecha", "k_prog"])
                        .agg([pl.col("Real_Nuevo").sum().alias("Real"),
                              pl.col("Real_CPL").sum().alias("Inversion_CPL")]))
    inv_real = (inv_agg.with_columns(pl.lit("Inversion").alias("Tipo"))
                       .select(["Fecha", "k_prog", "Real", "Tipo"]))
    inv_cpl = inv_agg.select(["Fecha", "k_prog", "Inversion_CPL"])
    return inv_real, inv_cpl


# =====================================================================
# Formato aditivo para Power BI
# =====================================================================
def a_formato_bi(t: pl.DataFrame) -> pl.DataFrame:
    real = (t.filter(pl.col("Tipo").is_in(TIPOS))
             .pivot(values="Real", index=["Fecha", "Programa"], on="Tipo", aggregate_function="first"))
    meta = (t.filter(pl.col("Tipo").is_in(TIPOS))
             .pivot(values="Meta", index=["Fecha", "Programa"], on="Tipo", aggregate_function="first"))
    for c in TIPOS:
        if c not in real.columns:
            real = real.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))
        if c not in meta.columns:
            meta = meta.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))
    real = real.rename({c: f"{c}_Real" for c in TIPOS})
    meta = meta.rename({c: f"{c}_Meta" for c in TIPOS})
    cols_finales = ["Fecha", "Programa"] + [f"{c}_{s}" for c in TIPOS for s in ("Real", "Meta")]
    return (real.join(meta, on=["Fecha", "Programa"], how="full", coalesce=True)
                .select(cols_finales)
                .sort(["Fecha", "Programa"]))


# =====================================================================
# LEADS — desde el consolidado de las tres fuentes
# =====================================================================
def cargar_leads_consolidado(ruta=RUTA_LEADS_CONSOLIDADO) -> pl.DataFrame:
    global _leads_cache
    if _leads_cache is not None:
        return _leads_cache

    p = Path(ruta)
    if not p.exists():
        raise FileNotFoundError(f"No existe {p.resolve()}. Corre consolidar_leads.py "
                                f"antes que este pipeline, o ajusta RUTA_LEADS_CONSOLIDADO.")
    x = pl.read_parquet(p)

    faltan = [c for c in (LC_FECHA, LC_COHORTE, LC_PROGRAMA, LC_CANAL, LC_FUENTE)
              if c not in x.columns]
    if faltan:
        raise KeyError(f"{p.name} no trae las columnas {faltan}. Columnas: {x.columns}")

    print(f"      Leads <- {p.resolve()} ({x.height:,} filas)")
    for fuente, n in x.group_by(LC_FUENTE).agg(pl.len().alias("n")).sort(LC_FUENTE).rows():
        print(f"        {fuente:16} {n:>9,}")
    n_clever_cd = x.filter((pl.col(LC_FUENTE) == "contact_details") &
                           (pl.col(LC_CANAL) == "Clever")).height
    if n_clever_cd:
        print(f"        ! canal Clever dentro de fuente=contact_details: {n_clever_cd:,} "
              f"filas -- no deberían existir (Consolidado.py ya excluye esa combinación), "
              f"revisar EXCLUIR_CANAL_POR_FUENTE")

    _leads_cache = x
    return x


def leads_reales(grano: str, solo_pagos: bool = False) -> pl.DataFrame:
    """Real de Leads. solo_pagos=True devuelve el denominador de Lead_Pagos/CPL,
    que es otro universo: Facebook/Google/Tiktok/LinkedIn/Clever (este último
    solo por fuente="clever").

    Programa_Activo (grano cohorte) NO aplica cuando solo_pagos=True: el
    denominador de Lead_Pagos/CPL cuenta TAMBIÉN los programas inactivos en
    esa cohorte. Es a propósito -- distinto del Lead normal, que sí se acota
    a Activo."""
    x = cargar_leads_consolidado()
    fuentes = FUENTES_LEADS_PAGOS if solo_pagos else FUENTES_LEADS

    f = pl.col(LC_PROGRAMA).is_not_null()
    if EXCLUIR_PROGRAMAS:
        f = f & ~(pl.col(LC_PROGRAMA).cast(pl.Utf8).str.strip_chars().str.to_lowercase()
                    .is_in([p.strip().lower() for p in EXCLUIR_PROGRAMAS]))
    if fuentes:
        f = f & pl.col(LC_FUENTE).is_in(fuentes)
    if solo_pagos:
        f = f & pl.col(LC_CANAL).is_in(CANALES_PAGOS_CPL_DENOM)
    if FILTRAR_PROGRAMA_INACTIVO_LEADS and grano == "cohorte" and not solo_pagos:
        if LC_PROG_ACTIVO in x.columns:
            f = f & (pl.col(LC_PROG_ACTIVO) == "Activo")
        else:
            print(f"    ! {LC_PROG_ACTIVO} no está en el consolidado de leads; "
                  f"no se filtra por activo", file=sys.stderr)
    if FILTRAR_REPETIDOS_CONTACT_DETAILS:
        if LC_VALIDACION_FINAL in x.columns:
            f = f & ~((pl.col(LC_FUENTE) == "contact_details")
                     & (pl.col(LC_VALIDACION_FINAL) == "Registro Repetido")).fill_null(False)
        else:
            print(f"    ! {LC_VALIDACION_FINAL} no está en el consolidado de leads; "
                  f"no se filtran repetidos de Contact Details", file=sys.stderr)

    base = x.filter(f)

    if grano == "mes":
        base = (base.drop_nulls(LC_FECHA)
                    .with_columns(pl.col(LC_FECHA).cast(pl.Date).dt.truncate("1mo").alias("Fecha")))
    else:
        fuera = base.filter(pl.col(LC_COHORTE).is_null()).height
        if fuera:
            print(f"    ! {fuera:,} leads sin cohorte en el consolidado; se ignoran")
        base = (base.drop_nulls(LC_COHORTE)
                    .with_columns(pl.col(LC_COHORTE).cast(pl.Date).alias("Fecha")))

    return (base.with_columns(clave_programa(pl.col(LC_PROGRAMA)).alias("k_prog"))
                .group_by(["Fecha", "k_prog"])
                .agg([pl.len().cast(pl.Float64).alias("Leads"),
                      pl.col(LC_PROGRAMA).first().alias("Programa_origen")]))


# =====================================================================
# MATRÍCULAS / INGRESOS / REGIÓN
# =====================================================================
def ingresos_digital_real(mat_raw: pl.DataFrame, cal_pl, grano: str) -> pl.DataFrame:
    """Real de Ingresos Digital. Grano cohorte: Periodo_CCP DIRECTO sobre
    Matriculas_Validadas.parquet, mismo criterio que Matriculas/Ventas (ver
    comentario en construir_cohorte()) -- NO se cruza día a día contra el
    Calendario, porque eso reasigna mal en los bordes de mes (cal_pl ya no se
    usa para cohorte, queda por compatibilidad de firma).

    Grano mes: `mat_raw` tiene que ser Consolidado Matrículas Mes.parquet (la
    MISMA fuente que matriculas_real_mes(), no Matriculas_Validadas.parquet) --
    su encabezado es distinto ("Programa Base", "Ingreso neto" con espacio,
    "Fecha Contabilización de Factura"), por eso las candidatas son las de
    CANDIDATAS_FECHA_MES/CANDIDATAS_PROGRAMA_MES/CANDIDATAS_INGRESO_NETO_MES
    y no las columnas fijas del esquema de cohorte."""
    vacio = pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8, "Real": pl.Float64})

    if grano == "cohorte":
        candidatas_fecha = [COL_FECHA_CONTAB_MATRICULAS, "Fecha_Contabilizacion",
                            "FechaContabilizacion", "Fecha_Contable", "FechaContable"]
        col_prog = COL_PROGRAMA_MATRICULAS if COL_PROGRAMA_MATRICULAS in mat_raw.columns else None
        col_ingreso = COL_INGRESO_NETO if COL_INGRESO_NETO in mat_raw.columns else None
    else:
        candidatas_fecha = CANDIDATAS_FECHA_MES
        col_prog = next((c for c in CANDIDATAS_PROGRAMA_MES if c in mat_raw.columns), None)
        col_ingreso = next((c for c in CANDIDATAS_INGRESO_NETO_MES if c in mat_raw.columns), None)

    col_fecha = next((c for c in candidatas_fecha if c in mat_raw.columns), None)
    if col_fecha is None or col_prog is None or col_ingreso is None:
        print(f"  [AVISO] Ingresos_Digital al grano {grano}: no encuentro columna de "
              f"fecha/programa/ingreso en la fuente ({mat_raw.columns}); queda VACÍO.",
              file=sys.stderr)
        return vacio

    ingreso_expr = (pl.col(col_ingreso).cast(pl.Utf8).str.strip_chars().replace("", None)
                      .cast(pl.Float64, strict=False).alias(col_ingreso))

    if grano == "cohorte":
        candidatas_ccp = [COL_PERIODO_CCP_MATRICULAS, "Periodo_CCP", "Periodo CCP"]
        col_ccp = next((c for c in candidatas_ccp if c in mat_raw.columns), None)
        if col_ccp is None:
            print(f"  [AVISO] Matriculas_Validadas no trae {candidatas_ccp}; "
                  f"Ingresos_Digital al grano cohorte queda VACÍO.", file=sys.stderr)
            return vacio
        base = (mat_raw.select([col_ccp, col_prog, col_ingreso])
                       .rename({col_ccp: "Fecha"})
                       .with_columns([a_fecha(pl.col("Fecha")).alias("Fecha"), ingreso_expr])
                       .drop_nulls("Fecha"))
    else:
        base = (mat_raw.select([col_fecha, col_prog, col_ingreso])
                       .with_columns([a_fecha(pl.col(col_fecha)).dt.truncate("1mo").alias("Fecha"),
                                      ingreso_expr]))

    return (base.with_columns(clave_programa(pl.col(col_prog)).alias("k_prog"))
                .group_by(["Fecha", "k_prog"])
                .agg(pl.col(col_ingreso).sum().alias("Real")))


def matriculas_real_mes() -> pl.DataFrame:
    """Real de Matrículas al grano MES. Fuente distinta a la de cohorte, así que
    los totales de mes y cohorte no tienen por qué coincidir."""
    vacio = pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8,
                                 "Real": pl.Float64, "Programa_origen": pl.Utf8})
    ruta = Path(RUTA_MATRICULAS_MES)
    if not ruta.exists():
        print(f"  [AVISO] NO existe {ruta.resolve()} — Matriculas por MES queda VACÍO.",
              file=sys.stderr)
        return vacio

    x = pl.read_parquet(ruta)
    print(f"      Matriculas MES <- {ruta.resolve()} ({x.height:,} filas)")

    col_fecha = next((c for c in CANDIDATAS_FECHA_MES if c in x.columns), None)
    col_prog = next((c for c in CANDIDATAS_PROGRAMA_MES if c in x.columns), None)
    if col_fecha is None or col_prog is None:
        falta = "fecha" if col_fecha is None else "programa"
        print(f"  [AVISO] no encuentro la columna de {falta} en {ruta.name}; queda VACÍO. "
              f"Columnas: {x.columns}", file=sys.stderr)
        return vacio
    print(f"        columnas detectadas: fecha='{col_fecha}' | programa='{col_prog}'")

    base = x.with_columns([a_fecha(pl.col(col_fecha)).dt.truncate("1mo").alias("Fecha"),
                           clave_programa(pl.col(col_prog)).alias("k_prog")])

    perdidas = base.filter(pl.col("Fecha").is_null()).height
    if perdidas:
        print(f"  [AVISO] {perdidas:,} filas de {ruta.name} con '{col_fecha}' ilegible; "
              f"se descartan.", file=sys.stderr)
    base = base.drop_nulls("Fecha")
    if base.height:
        print(f"        rango de contabilización: {base['Fecha'].min()} -> {base['Fecha'].max()}")

    if CONTEO_MATRICULAS == "filas":
        conteo = pl.len()
    else:
        base = base.with_columns(
            pl.col(COL_CANT_MATRICULA_MES).cast(pl.Utf8).str.strip_chars().replace("", None)
              .cast(pl.Float64, strict=False).alias(COL_CANT_MATRICULA_MES))
        conteo = pl.col(COL_CANT_MATRICULA_MES).sum()

    return (base.group_by(["Fecha", "k_prog"])
                .agg([conteo.cast(pl.Float64).alias("Real"),
                      pl.col(col_prog).first().alias("Programa_origen")]))


def region_real(grano: str, cal_pl=None):
    """(matriculas, ingresos) de Región. Todo lo que trae el archivo cuenta como
    Región: no se filtra por 'Observaciones Financieras'."""
    vacio = pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8,
                                 "Real": pl.Float64, "Programa_origen": pl.Utf8})
    ruta = Path(RUTA_REGION_COHORTE if grano == "cohorte" else RUTA_REGION_MES)
    if not ruta.exists():
        print(f"  [AVISO] NO existe {ruta.resolve()} — Región queda VACÍO al grano {grano}.",
              file=sys.stderr)
        return vacio, vacio

    x = pl.read_parquet(ruta)
    print(f"      Región {grano} <- {ruta.name} ({x.height:,} filas)")

    col_fecha = next((c for c in CANDIDATAS_FECHA_REGION if c in x.columns), None)
    if col_fecha is None:
        print(f"  [AVISO] no encuentro la columna de fecha en {ruta.name}. Columnas: {x.columns}",
              file=sys.stderr)
        return vacio, vacio

    if COL_SEGMENTO_REGION in x.columns:
        seg = dict(x.group_by(COL_SEGMENTO_REGION).agg(pl.len().alias("n"))
                    .sort("n", descending=True).rows())
        print(f"        '{COL_SEGMENTO_REGION}': {seg}")
        if FILTRAR_SEGMENTO_REGION:
            x = x.filter(pl.col(COL_SEGMENTO_REGION).is_in(SEGMENTOS_REGION))
            print(f"        filtrado a {SEGMENTOS_REGION}: {x.height:,} filas")

    base = x.with_columns(a_fecha(pl.col(col_fecha)).alias("Fecha_Creacion"))

    if grano == "cohorte":
        base = base.join(cal_pl, on="Fecha_Creacion", how="left")
        if COL_CCP_REGION in x.columns:
            base = base.with_columns(a_fecha(pl.col(COL_CCP_REGION)).alias("_ccp"))
            dif = base.filter(pl.col("Fecha") != pl.col("_ccp")).height
            print(f"        calendario vs '{COL_CCP_REGION}': {dif:,} de {base.height:,} "
                  f"filas caen en cohorte distinta")
            if COHORTE_REGION_DESDE == "periodo_ccp":
                base = base.with_columns(pl.col("_ccp").alias("Fecha"))
        elif COHORTE_REGION_DESDE == "periodo_ccp":
            print(f"  [AVISO] falta '{COL_CCP_REGION}' en {ruta.name}; se usa el calendario.",
                  file=sys.stderr)
        print(f"        cohorte resuelta por: {COHORTE_REGION_DESDE}")
    else:
        base = base.with_columns(pl.col("Fecha_Creacion").dt.truncate("1mo").alias("Fecha"))

    perdidas = base.filter(pl.col("Fecha").is_null()).height
    if perdidas:
        print(f"  [AVISO] {perdidas:,} filas de {ruta.name} sin fecha de {grano}; se descartan.",
              file=sys.stderr)
    base = (base.drop_nulls("Fecha")
                .with_columns(clave_programa(pl.col(COL_PROGRAMA_REGION)).alias("k_prog")))

    conteo = (pl.len() if CONTEO_MATRICULAS == "filas"
              else pl.col(COL_CANT_REGION).cast(pl.Float64, strict=False).sum())

    mat = (base.group_by(["Fecha", "k_prog"])
               .agg([conteo.cast(pl.Float64).alias("Real"),
                     pl.col(COL_PROGRAMA_REGION).first().alias("Programa_origen")]))
    ing = (base.group_by(["Fecha", "k_prog"])
               .agg([pl.col(COL_INGRESO_NETO_REGION).cast(pl.Float64, strict=False)
                       .sum().alias("Real"),
                     pl.col(COL_PROGRAMA_REGION).first().alias("Programa_origen")]))

    print(f"        -> {mat.height:,} llaves | matrículas {mat['Real'].sum():,.1f} "
          f"| ingresos ${ing['Real'].sum():,.0f}")
    return mat, ing


# =====================================================================
# PARCHE DESMONTABLE -- nombres de programa forzados
# ---------------------------------------------------------------------
# El catálogo maestro (Historico Metas / Dim_Programas) trae "Especialización
# Comunicación Corporativa" sin el "en". Mientras se corrige ahí, se fuerza acá
# el nombre correcto en la salida de metas.py.
# Para QUITAR este parche: borrar FORZAR_NOMBRE_PROGRAMA, _forzar_nombre_programa()
# y sus dos llamadas (una en construir_cohorte(), otra en actualizar_mes()).
# =====================================================================
FORZAR_NOMBRE_PROGRAMA = {
    "Especialización Comunicación Corporativa": "Especialización en Comunicación Corporativa",
}


def _forzar_nombre_programa(t: pl.DataFrame) -> pl.DataFrame:
    return t.with_columns(pl.col("Programa").replace(FORZAR_NOMBRE_PROGRAMA))


def _hoja_de(ruta: str, nombre: str) -> str:
    """Nombre REAL de la hoja de `ruta` que corresponde a `nombre`, comparando sin
    importar mayusculas ni espacios.

    "Historico Metas.xlsx" existe en dos esquemas: el que escribe
    Metas/metas_generales.py trae las hojas en minuscula ("cohorte"/"mes") y el
    viejo las traia en Titulo ("Cohorte"/"Mes"). Los dos tienen que poder leerse:
    pedir el nombre literal hacia que metas.py se cayera (construir_cohorte) o,
    peor, que leer_metas_mes() se tragara la excepcion y devolviera las metas por
    mes VACIAS sin avisar.
    """
    import openpyxl

    wb = openpyxl.load_workbook(ruta, read_only=True)
    try:
        hojas = list(wb.sheetnames)
    finally:
        wb.close()

    objetivo = nombre.replace(" ", " ").strip().casefold()
    for h in hojas:
        if h.replace(" ", " ").strip().casefold() == objetivo:
            return h
    raise ValueError(f"'{ruta}' no tiene una hoja '{nombre}' (hojas: {hojas})")


def leer_hoja_metas(hoja: str, **kwargs) -> pl.DataFrame:
    """pl.read_excel() de RUTA_EXCEL_METAS resolviendo la hoja con _hoja_de()."""
    return pl.read_excel(RUTA_EXCEL_METAS,
                         sheet_name=_hoja_de(RUTA_EXCEL_METAS, hoja), **kwargs)


# =====================================================================
# METAS
# =====================================================================
def construir_cohorte(inversion_coh, cal_pl, programas_activos=None):
    print("\n[B] Metas por COHORTE (construcción)")
    x = leer_hoja_metas(HOJA_METAS_COHORTE, infer_schema_length=0)
    x = x.rename({c: c.replace("\xa0", " ").strip() for c in x.columns})
    num = lambda c: pl.col(c).cast(pl.Utf8).str.strip_chars().replace("", None).cast(pl.Float64, strict=False)

    col_fecha_coh = next((c for c in CANDIDATAS_FECHA_COHORTE_METAS if c in x.columns), None)
    if col_fecha_coh is None:
        raise KeyError(f"'{HOJA_METAS_COHORTE}' no tiene ninguna de {CANDIDATAS_FECHA_COHORTE_METAS}. "
                       f"Columnas: {x.columns}")

    cols_extra = []
    # CR (Meta de Conversión) puede no venir -- el histórico nuevo (metas_canal,
    # generado por metas_generales.py) no la trae, ninguna fuente la calcula
    # todavía. Mismo tratamiento que ya tenía leer_metas_mes() para columnas
    # ausentes: la Meta de Conversion queda vacía en vez de reventar.
    for col_excel, tipo in [(COL_INGRESOS_DIGITAL, "Ingresos_Digital"),
                            (COL_INGRESOS_REGION, "Ingresos_Region"),
                            (COL_MATRICULAS_REGION, "Matriculas_Region"),
                            ("CR", "Conversion")]:
        if col_excel in x.columns:
            cols_extra.append(num(col_excel).alias(tipo))
        else:
            print(f"  [aviso] la hoja '{HOJA_METAS_COHORTE}' no tiene '{col_excel}'; "
                  f"la Meta de {tipo} queda vacía.", file=sys.stderr)
            cols_extra.append(pl.lit(None, dtype=pl.Float64).alias(tipo))

    # Meta de "Lead_Pagos" = suma de las columnas de canales pagos (ver
    # COLS_LEAD_META_PAGOS). Si la hoja no trae ninguna, queda vacía.
    cols_pagos_presentes = [c for c in COLS_LEAD_META_PAGOS if c in x.columns]
    if cols_pagos_presentes:
        cols_extra.append(pl.sum_horizontal([num(c) for c in cols_pagos_presentes]).alias("Lead_Pagos"))
    else:
        print(f"  [aviso] la hoja '{HOJA_METAS_COHORTE}' no tiene ninguna de "
              f"{COLS_LEAD_META_PAGOS}; la Meta de Lead_Pagos queda vacía.", file=sys.stderr)
        cols_extra.append(pl.lit(None, dtype=pl.Float64).alias("Lead_Pagos"))

    metas = x.select([
        a_fecha(pl.col(col_fecha_coh)).alias("Fecha"),
        pl.col("Programa").cast(pl.Utf8).str.strip_chars().alias("Programa"),
        num("Leads Total").alias("Lead"),
        num("Matrículas Digital").alias("Matriculas"),
        num("Inversión Total").alias("Inversion"),
        pl.mean_horizontal([num(c) for c in COLS_CPL if c in x.columns]).alias("CPL"),
        *cols_extra,
    ]).drop_nulls("Fecha").drop_nulls("Programa")
    metas = (metas.unpivot(index=["Fecha", "Programa"], variable_name="Tipo", value_name="Meta")
                  .with_columns(clave_programa(pl.col("Programa")).alias("k_prog")))
    canon = (metas.select(["k_prog", "Programa"]).unique(subset=["k_prog"], keep="first")
                  .rename({"Programa": "Programa_canon"}))

    lk = leads_reales("cohorte")
    lk_pagos = leads_reales("cohorte", solo_pagos=True)
    leads = (lk.select(["Fecha", "k_prog", "Leads", "Programa_origen"])
               .rename({"Leads": "Real"})
               .with_columns(pl.lit("Lead").alias("Tipo")))
    leads_pagos = (lk_pagos.select(["Fecha", "k_prog", "Leads", "Programa_origen"])
                          .rename({"Leads": "Real"})
                          .with_columns(pl.lit("Lead_Pagos").alias("Tipo")))

    mat = pl.read_parquet(RUTA_MATRICULAS)
    for col, val in FILTRO_MATRICULAS.items():
        mat = mat.filter(pl.col(col) == val)
    # Cohorte de Matriculas = Periodo_CCP, usado directo (no cruzado día a día
    # con el calendario). Periodo_CCP ya es una fecha de cohorte (coincide
    # exactamente con los buckets Cohorte_Fecha de Calendario.parquet); cruzarlo
    # contra el calendario diario lo reasigna mal (p.ej. 2026-03-01 cae en la
    # ventana que el calendario mapea a la cohorte de mayo, no a la de marzo).
    # Cohorte septiembre = matrículas cuyo Periodo_CCP cae en septiembre.
    col_fecha_mat = next((c for c in [COL_PERIODO_CCP_MATRICULAS, "Periodo_CCP", "Periodo CCP"]
                          if c in mat.columns), None)
    if col_fecha_mat is None:
        mat = mat.with_columns(pl.lit(None, dtype=pl.Date).alias("Fecha"))
    else:
        mat = mat.with_columns(a_fecha(pl.col(col_fecha_mat)).alias("Fecha"))
    conteo = pl.len() if CONTEO_MATRICULAS == "filas" else pl.col("Cant_Matricula").sum()
    mat = (mat.drop_nulls("Fecha")
              .with_columns(clave_programa(pl.col(COL_PROGRAMA_MATRICULAS)).alias("k_prog"))
              .group_by(["Fecha", "k_prog"])
              .agg([conteo.cast(pl.Float64).alias("Real"),
                    pl.col(COL_PROGRAMA_MATRICULAS).first().alias("Programa_origen")])
              .with_columns(pl.lit("Matriculas").alias("Tipo")))

    mat_raw_ing = pl.read_parquet(RUTA_MATRICULAS)
    for col, val in FILTRO_MATRICULAS.items():
        mat_raw_ing = mat_raw_ing.filter(pl.col(col) == val)
    ing_dig_real = ingresos_digital_real(mat_raw_ing, cal_pl, "cohorte").rename({"Real": "Real_ing"})

    mat_reg_raw, ing_reg_raw = region_real("cohorte", cal_pl)
    mat_reg_real = mat_reg_raw.select(["Fecha", "k_prog", pl.col("Real").alias("Real_mat_reg")])
    ing_reg_real = ing_reg_raw.select(["Fecha", "k_prog", pl.col("Real").alias("Real_ing_reg")])

    inv_real, inv_cpl = _inversion_por_llave(_fecha_por_cohorte(inversion_coh))

    reales = pl.concat([leads, leads_pagos, mat], how="vertical")
    llaves = (pl.concat([metas.select(["Fecha", "k_prog"]), reales.select(["Fecha", "k_prog"]),
                         inv_real.select(["Fecha", "k_prog"]), ing_dig_real.select(["Fecha", "k_prog"]),
                         ing_reg_real.select(["Fecha", "k_prog"]),
                         mat_reg_real.select(["Fecha", "k_prog"])],
                        how="vertical").unique())
    grid = llaves.join(pl.DataFrame({"Tipo": TIPOS}), how="cross")
    t = (grid.join(metas.select(["Fecha", "k_prog", "Tipo", "Meta"]),
                   on=["Fecha", "k_prog", "Tipo"], how="left")
             .join(reales.drop("Programa_origen"), on=["Fecha", "k_prog", "Tipo"], how="left"))

    t = (t.join(inv_real, on=["Fecha", "k_prog", "Tipo"], how="left", suffix="_inv")
           .with_columns(pl.when(pl.col("Tipo") == "Inversion").then(pl.col("Real_inv"))
                           .otherwise(pl.col("Real")).alias("Real")).drop("Real_inv"))
    t = (t.join(ing_dig_real, on=["Fecha", "k_prog"], how="left")
           .with_columns(pl.when(pl.col("Tipo") == "Ingresos_Digital").then(pl.col("Real_ing"))
                           .otherwise(pl.col("Real")).alias("Real")).drop("Real_ing"))
    t = (t.join(ing_reg_real, on=["Fecha", "k_prog"], how="left")
           .with_columns(pl.when(pl.col("Tipo") == "Ingresos_Region").then(pl.col("Real_ing_reg"))
                           .otherwise(pl.col("Real")).alias("Real")).drop("Real_ing_reg"))
    t = (t.join(mat_reg_real, on=["Fecha", "k_prog"], how="left")
           .with_columns(pl.when(pl.col("Tipo") == "Matriculas_Region").then(pl.col("Real_mat_reg"))
                           .otherwise(pl.col("Real")).alias("Real")).drop("Real_mat_reg"))

    t = _derivar_conv_cpl_cohorte(t, lk_pagos, inv_cpl)
    t = _cumplimiento(t, en_rango=pl.lit(True))

    origen_reg = (mat_reg_raw.select(["k_prog", "Programa_origen"])
                             .unique(subset=["k_prog"], keep="first"))
    t = (t.join(canon, on="k_prog", how="left")
          .join(origen_reg, on="k_prog", how="left")
          .with_columns(pl.coalesce(["Programa_canon", "Programa_origen", "k_prog"]).alias("Programa"))
          .select(["Fecha", "Programa", "Tipo", "Real", "Meta", "Cumplimiento"]))
    t = _forzar_nombre_programa(t)

    t = _aplicar_cortes_confianza(t).sort(["Fecha", "Programa", "Tipo"])

    if programas_activos is not None:
        t = excluir_programas_inactivos(t, programas_activos)

    return t


def _derivar_conv_cpl_cohorte(t, lk_pagos, inv_cpl):
    """Conversion = Matriculas / Lead (las 3 fuentes).
       CPL = inversión sin Clever / leads pagos sin Clever."""
    piv = (t.filter(pl.col("Tipo").is_in(["Lead", "Matriculas"]))
            .pivot(values="Real", index=["Fecha", "k_prog"], on="Tipo", aggregate_function="first"))
    for c in ("Lead", "Matriculas"):
        if c not in piv.columns:
            piv = piv.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))
    piv = (piv.join(lk_pagos.select(["Fecha", "k_prog", pl.col("Leads").alias("Lead_Pagos")]),
                    on=["Fecha", "k_prog"], how="left")
              .join(inv_cpl, on=["Fecha", "k_prog"], how="left"))
    piv = piv.with_columns([
        pl.when(pl.col("Lead").is_not_null() & (pl.col("Lead") > 0))
          .then(pl.col("Matriculas") / pl.col("Lead")).alias("Conv_real"),
        pl.when(pl.col("Lead_Pagos").is_not_null() & (pl.col("Lead_Pagos") > 0))
          .then(pl.col("Inversion_CPL") / pl.col("Lead_Pagos")).alias("CPL_real"),
    ]).select(["Fecha", "k_prog", "Conv_real", "CPL_real"])
    return (t.join(piv, on=["Fecha", "k_prog"], how="left")
             .with_columns(pl.when(pl.col("Tipo") == "Conversion").then(pl.col("Conv_real"))
                             .when(pl.col("Tipo") == "CPL").then(pl.col("CPL_real"))
                             .otherwise(pl.col("Real")).alias("Real"))
             .drop(["Conv_real", "CPL_real"]))


def leer_metas_mes():
    candidatas_fecha = ["Mes Fecha", "Fecha Mes", "Fecha", "Mes"]
    vacio = pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8, "Tipo": pl.Utf8,
                                 "Meta": pl.Float64, "Programa_canon": pl.Utf8})
    try:
        x = leer_hoja_metas(HOJA_METAS_MES, infer_schema_length=0)
    except Exception:
        return vacio
    x = x.rename({c: c.replace("\xa0", " ").strip() for c in x.columns})
    col_fecha = next((c for c in candidatas_fecha if c in x.columns), None)
    if col_fecha is None:
        return vacio

    num = lambda c: pl.col(c).cast(pl.Utf8).str.strip_chars().replace("", None).cast(pl.Float64, strict=False)
    cols_esperadas = {"Leads Total": "Lead", "Matrículas Digital": "Matriculas",
                      "Inversión Total": "Inversion", "CR": "Conversion",
                      COL_INGRESOS_DIGITAL: "Ingresos_Digital",
                      COL_MATRICULAS_REGION: "Matriculas_Region"}

    cols_metas = []
    for col_excel, tipo in cols_esperadas.items():
        if col_excel not in x.columns:
            print(f"  [aviso] la hoja '{HOJA_METAS_MES}' no tiene '{col_excel}'; "
                  f"la Meta de {tipo} queda vacía.", file=sys.stderr)
        cols_metas.append((num(col_excel) if col_excel in x.columns
                           else pl.lit(None, dtype=pl.Float64)).alias(tipo))
    cols_metas.append(pl.mean_horizontal([num(c) for c in COLS_CPL if c in x.columns]).alias("CPL"))

    cols_pagos_presentes = [c for c in COLS_LEAD_META_PAGOS if c in x.columns]
    if cols_pagos_presentes:
        cols_metas.append(pl.sum_horizontal([num(c) for c in cols_pagos_presentes]).alias("Lead_Pagos"))
    else:
        print(f"  [aviso] la hoja '{HOJA_METAS_MES}' no tiene ninguna de "
              f"{COLS_LEAD_META_PAGOS}; la Meta de Lead_Pagos queda vacía.", file=sys.stderr)
        cols_metas.append(pl.lit(None, dtype=pl.Float64).alias("Lead_Pagos"))

    metas = x.select([
        a_fecha(pl.col(col_fecha)).alias("Fecha"),
        pl.col("Programa").cast(pl.Utf8).str.strip_chars().alias("Programa"),
        *cols_metas,
    ]).drop_nulls("Fecha").drop_nulls("Programa")

    return (metas.with_columns(clave_programa(pl.col("Programa")).alias("k_prog"))
                 .unpivot(index=["Fecha", "k_prog", "Programa"],
                          on=["Lead", "Lead_Pagos", "Matriculas", "Inversion", "Conversion", "CPL",
                              "Ingresos_Digital", "Matriculas_Region"],
                          variable_name="Tipo", value_name="Meta")
                 .drop_nulls("Meta")
                 .rename({"Programa": "Programa_canon"}))


def actualizar_mes(inversion_mes):
    print("\n[C] Metas por MES (reconstrucción completa)")
    antes = pl.read_parquet(RUTA_METAS_MES_IN)
    antes = antes.with_columns(clave_programa(pl.col("Programa")).alias("k_prog"))
    # Dedup obligatorio: este archivo es también la salida, así que sin esto las
    # filas repetidas se multiplican en cada corrida.
    antes = antes.unique(subset=["Fecha", "k_prog", "Tipo"], keep="first")

    meta_existente = antes.select(["Fecha", "k_prog", "Tipo", "Meta"])
    canon = (antes.select(["k_prog", "Programa"]).unique(subset=["k_prog"], keep="first")
                  .rename({"Programa": "Programa_canon"}))

    lk = leads_reales("mes")
    lk_pagos = leads_reales("mes", solo_pagos=True)
    mat_mes = matriculas_real_mes()
    mat_reg_raw, ing_reg_raw = region_real("mes", None)

    inv_real, inv_cpl = _inversion_por_llave(_fecha_por_mes(inversion_mes))

    # Ingresos_Digital al grano mes sale de la MISMA fuente que Matriculas
    # (Consolidado Matrículas Mes.parquet), no de Matriculas_Validadas.parquet
    # (esa es la fuente de cohorte -- ver ingresos_digital_real()).
    mat_raw_mes = pl.read_parquet(RUTA_MATRICULAS_MES)
    ing_dig_real = ingresos_digital_real(mat_raw_mes, None, "mes")
    metas_mes = leer_metas_mes()

    real_lead = (lk.select(["Fecha", "k_prog", pl.col("Leads").alias("Real")])
                   .with_columns(pl.lit("Lead").alias("Tipo")))
    real_lead_pagos = (lk_pagos.select(["Fecha", "k_prog", pl.col("Leads").alias("Real")])
                              .with_columns(pl.lit("Lead_Pagos").alias("Tipo")))
    real_mat = mat_mes.select(["Fecha", "k_prog", "Real"]).with_columns(pl.lit("Matriculas").alias("Tipo"))
    real_inv = inv_real.select(["Fecha", "k_prog", "Real", "Tipo"])
    real_ing = ing_dig_real.select(["Fecha", "k_prog", "Real"]).with_columns(pl.lit("Ingresos_Digital").alias("Tipo"))
    real_mat_reg = (mat_reg_raw.select(["Fecha", "k_prog", "Real"])
                    .with_columns(pl.lit("Matriculas_Region").alias("Tipo")))
    real_ing_reg = (ing_reg_raw.select(["Fecha", "k_prog", "Real"])
                    .with_columns(pl.lit("Ingresos_Region").alias("Tipo")))

    piv = (pl.concat([real_lead, real_mat], how="vertical")
             .pivot(values="Real", index=["Fecha", "k_prog"], on="Tipo", aggregate_function="first"))
    for c in ("Lead", "Matriculas"):
        if c not in piv.columns:
            piv = piv.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))
    piv = (piv.join(lk_pagos.select(["Fecha", "k_prog", pl.col("Leads").alias("Lead_Pagos")]),
                    on=["Fecha", "k_prog"], how="left")
              .join(inv_cpl, on=["Fecha", "k_prog"], how="left"))
    piv = piv.with_columns([
        pl.when(pl.col("Lead_Pagos").is_not_null() & (pl.col("Lead_Pagos") > 0))
          .then(pl.col("Inversion_CPL") / pl.col("Lead_Pagos")).alias("CPL"),
        pl.when(pl.col("Lead").is_not_null() & (pl.col("Lead") > 0))
          .then(pl.col("Matriculas") / pl.col("Lead")).alias("Conversion"),
    ])
    real_cpl = (piv.filter(pl.col("CPL").is_not_null())
                   .select(["Fecha", "k_prog", pl.col("CPL").alias("Real")])
                   .with_columns(pl.lit("CPL").alias("Tipo")))
    real_conv = (piv.filter(pl.col("Conversion").is_not_null())
                    .select(["Fecha", "k_prog", pl.col("Conversion").alias("Real")])
                    .with_columns(pl.lit("Conversion").alias("Tipo")))

    piezas_reales = [real_lead, real_lead_pagos, real_mat, real_inv, real_ing, real_cpl, real_conv,
                     real_mat_reg]
    tipos_mes = ["Lead", "Lead_Pagos", "Matriculas", "Inversion", "CPL", "Conversion",
                 "Ingresos_Digital", "Matriculas_Region"]
    if INGRESOS_REGION_EN_MES:
        piezas_reales.append(real_ing_reg)
        tipos_mes.append("Ingresos_Region")
    reales = pl.concat(piezas_reales, how="vertical")

    llaves = (pl.concat([reales.select(["Fecha", "k_prog"]),
                         antes.filter(pl.col("Meta").is_not_null()).select(["Fecha", "k_prog"]),
                         metas_mes.select(["Fecha", "k_prog"])],
                        how="vertical").unique())
    grid = llaves.join(pl.DataFrame({"Tipo": tipos_mes}), how="cross")

    t = grid.join(reales, on=["Fecha", "k_prog", "Tipo"], how="left")
    t = t.join(meta_existente, on=["Fecha", "k_prog", "Tipo"], how="left")
    # El landing MANDA donde cubre: para cada (Fecha, Tipo) que el Excel trae,
    # la Meta sale SOLO del Excel -- un programa que Growth quito del landing
    # pierde su meta, no la hereda del consolidado previo. El coalesce con la
    # meta vieja queda unicamente para (Fecha, Tipo) que el Excel ya no trae
    # (meses historicos fuera de la grilla viva). Sin esto, las metas de
    # programas eliminados sobrevivian para siempre via RUTA_METAS_MES_IN.
    excel_cubre = (metas_mes.select(["Fecha", "Tipo"]).unique()
                           .with_columns(pl.lit(True).alias("_excel_cubre")))
    t = (t.join(metas_mes.select(["Fecha", "k_prog", "Tipo", "Meta"]).rename({"Meta": "Meta_excel"}),
                on=["Fecha", "k_prog", "Tipo"], how="left")
          .join(excel_cubre, on=["Fecha", "Tipo"], how="left")
          .with_columns(
              pl.when(pl.col("_excel_cubre"))
                .then(pl.col("Meta_excel"))
                .otherwise(pl.coalesce(["Meta_excel", "Meta"]))
                .alias("Meta"))
          .drop(["Meta_excel", "_excel_cubre"]))

    canon_excel = (metas_mes.select(["k_prog", "Programa_canon"])
                            .unique(subset=["k_prog"], keep="first")
                            .rename({"Programa_canon": "Programa_canon_excel"}))
    origen = (pl.concat([lk.select(["k_prog", "Programa_origen"]),
                         mat_mes.select(["k_prog", "Programa_origen"]),
                         mat_reg_raw.select(["k_prog", "Programa_origen"])], how="vertical")
                .unique(subset=["k_prog"], keep="first"))
    t = (t.join(canon_excel, on="k_prog", how="left")
          .join(canon, on="k_prog", how="left")
          .join(origen, on="k_prog", how="left")
          .with_columns(pl.coalesce(["Programa_canon_excel", "Programa_canon",
                                     "Programa_origen", "k_prog"]).alias("Programa"))
          .drop(["Programa_canon_excel", "Programa_canon", "Programa_origen"]))
    t = _forzar_nombre_programa(t)

    t = _cumplimiento(t, en_rango=pl.lit(True))
    t = t.select(["Fecha", "Programa", "Tipo", "Real", "Meta", "Cumplimiento"])
    t = _aplicar_cortes_confianza(t).sort(["Fecha", "Programa", "Tipo"])

    resumen = (t.filter(pl.col("Real").is_not_null())
                .group_by("Tipo")
                .agg([pl.col("Fecha").max().alias("ultimo_mes"), pl.len().alias("filas")])
                .sort("Tipo"))
    print("      Real por Tipo (grano mes):")
    for tipo, ultimo, filas in resumen.rows():
        print(f"        {tipo:18} hasta {ultimo}  ({filas:,} filas)")
    return t


def _aplicar_cortes_confianza(t: pl.DataFrame) -> pl.DataFrame:
    """Recorta filas fuera de la ventana de confianza de los datos (ver
    CORTE_INVERSION/CORTE_LEADS en el CONFIG): se ELIMINAN, no se ponen en
    null -- "el archivo solo debe tener registros de Inversion desde
    marzo-2023 y de Lead desde 2024". CPL y Conversion heredan el corte de
    Lead/Lead_Pagos porque su denominador (Lead) no existe antes de esa
    fecha, aunque el numerador (Inversion/Matriculas) sí tenga historico."""
    fuera = (
        ((pl.col("Tipo") == "Inversion") & (pl.col("Fecha") < CORTE_INVERSION))
        | (pl.col("Tipo").is_in(["Lead", "Lead_Pagos", "CPL", "Conversion"])
           & (pl.col("Fecha") < CORTE_LEADS))
    )
    return t.filter(~fuera)


def _cumplimiento(t, en_rango, tipos=None):
    afectados = pl.col("Tipo").is_in(tipos) if tipos else pl.lit(True)
    return t.with_columns(
        pl.when(afectados & en_rango & pl.col("Meta").is_null())
          .then(pl.col("Cumplimiento") if "Cumplimiento" in t.columns else pl.lit(None, dtype=pl.Float64))
          .when(pl.col("Meta").is_null() | (pl.col("Meta") == 0) | pl.col("Real").is_null())
          .then(pl.lit(None, dtype=pl.Float64))
          .otherwise(pl.col("Real") / pl.col("Meta"))
          .alias("Cumplimiento"))


# =====================================================================
# POR CANAL — Lead, Matrículas, Inversión y CPL abiertos por Canal
# ---------------------------------------------------------------------
# Mismo criterio de negocio que el consolidado a nivel Programa de arriba
# (corte de fechas, programas excluidos, Programa_Activo, prorrateo de
# "Campañas Generales"): reusa sus mismas funciones de carga, solo que aquí
# el Canal no se colapsa. Ver docstring del módulo.
# =====================================================================
def leer_metas_canal(hoja: str, candidatas_fecha: list[str]) -> pl.DataFrame:
    """Lee una hoja de Historico Metas.xlsx y despivota las columnas por canal
    de Lead/Inversion/CPL a (Fecha, k_prog, Programa_canon, Canal, Tipo, Meta)."""
    x = leer_hoja_metas(hoja, infer_schema_length=0)
    x = x.rename({c: c.replace("\xa0", " ").strip() for c in x.columns})

    col_fecha = next((c for c in candidatas_fecha if c in x.columns), None)
    if col_fecha is None:
        raise KeyError(f"'{hoja}' no tiene ninguna de {candidatas_fecha}. Columnas: {x.columns}")

    num = lambda c: (pl.col(c).cast(pl.Utf8).str.strip_chars().replace("", None)
                        .cast(pl.Float64, strict=False))

    piezas = []
    for tipo, mapping in [("Lead", MAP_LEAD_META_CANAL), ("Inversion", MAP_INVERSION_META_CANAL),
                          ("CPL", MAP_CPL_META_CANAL)]:
        presentes = {canal: col for canal, col in mapping.items() if col in x.columns}
        ausentes = {canal: col for canal, col in mapping.items() if col not in x.columns}
        if ausentes:
            print(f"  [aviso] hoja '{hoja}': faltan columnas de Meta para {tipo}: {ausentes}")
        if not presentes:
            continue
        base = x.select([
            a_fecha(pl.col(col_fecha)).alias("Fecha"),
            pl.col("Programa").cast(pl.Utf8).str.strip_chars().alias("Programa"),
            *[num(col).alias(canal) for canal, col in presentes.items()],
        ]).drop_nulls("Fecha").drop_nulls("Programa")
        largo = (base.unpivot(index=["Fecha", "Programa"], on=list(presentes.keys()),
                              variable_name="Canal", value_name="Meta")
                     .drop_nulls("Meta")
                     .with_columns([pl.lit(tipo).alias("Tipo"),
                                    clave_programa(pl.col("Programa")).alias("k_prog")]))
        piezas.append(largo)

    if not piezas:
        return pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8, "Programa": pl.Utf8,
                                    "Canal": pl.Utf8, "Tipo": pl.Utf8, "Meta": pl.Float64})
    return (pl.concat(piezas, how="vertical_relaxed")
              .rename({"Programa": "Programa_canon"})
              .select(["Fecha", "k_prog", "Programa_canon", "Canal", "Tipo", "Meta"]))


def leer_meta_matriculas_programa(hoja: str, candidatas_fecha: list[str]) -> pl.DataFrame:
    """Meta de Matriculas: Historico Metas.xlsx no la abre por canal (solo
    trae "Matrículas Digital" a nivel Programa), así que en vez de dejarla
    vacía se repite el mismo valor de programa en cada fila de Canal de ese
    Programa+Fecha (no se reparte/prorratea, se copia tal cual)."""
    x = leer_hoja_metas(hoja, infer_schema_length=0)
    x = x.rename({c: c.replace("\xa0", " ").strip() for c in x.columns})
    col_fecha = next((c for c in candidatas_fecha if c in x.columns), None)
    vacio = pl.DataFrame(schema={"Fecha": pl.Date, "k_prog": pl.Utf8,
                                 "Programa_canon": pl.Utf8, "Meta": pl.Float64})
    if col_fecha is None or "Matrículas Digital" not in x.columns:
        print(f"  [aviso] hoja '{hoja}': falta 'Matrículas Digital'; "
              f"la Meta de Matriculas queda vacía.")
        return vacio

    num = lambda c: (pl.col(c).cast(pl.Utf8).str.strip_chars().replace("", None)
                        .cast(pl.Float64, strict=False))
    return (x.select([
                a_fecha(pl.col(col_fecha)).alias("Fecha"),
                pl.col("Programa").cast(pl.Utf8).str.strip_chars().alias("Programa_canon"),
                num("Matrículas Digital").alias("Meta"),
            ])
            .drop_nulls("Fecha").drop_nulls("Programa_canon").drop_nulls("Meta")
            .with_columns(clave_programa(pl.col("Programa_canon")).alias("k_prog"))
            .unique(subset=["Fecha", "k_prog"], keep="first"))


def _filtro_leads_base_canal(x: pl.DataFrame, grano: str, solo_pagos: bool = False) -> pl.Expr:
    f = pl.col(LC_PROGRAMA).is_not_null()
    if EXCLUIR_PROGRAMAS:
        f = f & ~(pl.col(LC_PROGRAMA).cast(pl.Utf8).str.strip_chars().str.to_lowercase()
                    .is_in([p.strip().lower() for p in EXCLUIR_PROGRAMAS]))
    # Mismo criterio que leads_reales(): Programa_Activo solo aplica al grano
    # cohorte, en mes no se filtra por eso -- y NUNCA para Lead_Pagos
    # (solo_pagos=True), que a propósito cuenta también programas inactivos.
    if FILTRAR_PROGRAMA_INACTIVO_LEADS and grano == "cohorte" and not solo_pagos:
        if LC_PROG_ACTIVO in x.columns:
            f = f & (pl.col(LC_PROG_ACTIVO) == "Activo")
        else:
            print(f"    ! {LC_PROG_ACTIVO} no está en el consolidado de leads; "
                  f"no se filtra por activo", file=sys.stderr)
    return f


def _leads_con_fecha_grano_canal(base: pl.DataFrame, grano: str) -> pl.DataFrame:
    if grano == "mes":
        return (base.drop_nulls(LC_FECHA)
                    .with_columns(pl.col(LC_FECHA).cast(pl.Date).dt.truncate("1mo").alias("Fecha")))
    return (base.drop_nulls(LC_COHORTE)
                .with_columns(pl.col(LC_COHORTE).cast(pl.Date).alias("Fecha")))


def leads_reales_canal(grano: str) -> pl.DataFrame:
    """Real de Lead por (Fecha, k_prog, Canal) -- todas las fuentes, mismo
    filtro que leads_reales(solo_pagos=False)."""
    x = cargar_leads_consolidado()
    base = _leads_con_fecha_grano_canal(x.filter(_filtro_leads_base_canal(x, grano)), grano)
    return (base.with_columns(clave_programa(pl.col(LC_PROGRAMA)).alias("k_prog"))
                .group_by(["Fecha", "k_prog", LC_CANAL])
                .agg([pl.len().cast(pl.Float64).alias("Real"),
                      pl.col(LC_PROGRAMA).first().alias("Programa_origen")])
                .rename({LC_CANAL: "Canal"}))


def leads_pagos_canal(grano: str) -> pl.DataFrame:
    """Denominador de Lead_Pagos/CPL por canal: Facebook/Google/Tiktok/
    LinkedIn/Clever (mismo universo que leads_reales(solo_pagos=True)).
    No se filtra por Programa_Activo -- a propósito, cuenta también inactivos."""
    x = cargar_leads_consolidado()
    f = (_filtro_leads_base_canal(x, grano, solo_pagos=True)
         & pl.col(LC_FUENTE).is_in(FUENTES_LEADS_PAGOS)
         & pl.col(LC_CANAL).is_in(CANALES_PAGOS_CPL_DENOM))
    base = _leads_con_fecha_grano_canal(x.filter(f), grano)
    return (base.with_columns(clave_programa(pl.col(LC_PROGRAMA)).alias("k_prog"))
                .group_by(["Fecha", "k_prog", LC_CANAL])
                .agg(pl.len().cast(pl.Float64).alias("Lead_Pagos"))
                .rename({LC_CANAL: "Canal"}))


def _colapsar_por_programa_canal(df: pl.DataFrame, grano_col: str) -> pl.DataFrame:
    """(Programa, Canal, grano_col, Real) -> (Fecha, k_prog, Canal, Real,
    Programa_origen), colapsando variantes de escritura del programa (mismo
    criterio que _inversion_por_llave)."""
    if grano_col == "Mes_Key":
        df = df.with_columns(
            (pl.col("Mes_Key") + "-01").str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias("Fecha")
        )
    else:
        df = df.drop_nulls(grano_col).rename({grano_col: "Fecha"})
    return (df.with_columns(clave_programa(pl.col("Programa")).alias("k_prog"))
              .group_by(["Fecha", "k_prog", "Canal"])
              .agg([pl.col("Real").sum().alias("Real"),
                    pl.col("Programa").first().alias("Programa_origen")]))


def inversion_real_canal(inv: pl.DataFrame, gen: pl.DataFrame, clever: pl.DataFrame,
                         grano_col: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    """-> (real_total_por_canal, real_sin_clever_por_canal), ambos con columnas
    [Fecha, k_prog, Canal, Real, Programa_origen]. Mismo prorrateo que
    calcular_grano(), sin colapsar el Canal en el camino."""
    directa = (inv.filter(~pl.col("Es_Bolsa"))
                  .group_by(["Programa", "Canal", grano_col])
                  .agg(pl.col("Monto").sum().alias("Inversion_Directa")))

    bolsa, _ = bolsa_y_directa(inv, grano_col)   # bolsa ya viene por Canal
    pct = pct_por_grano(gen, grano_col)
    prorrateo_detalle = (pct.join(bolsa, on=["Canal", grano_col], how="left")
                            .with_columns(pl.col("Bolsa_Generales_Canal").fill_null(0.0))
                            .with_columns((pl.col("Pct_Participacion_Canal") *
                                           pl.col("Bolsa_Generales_Canal")).alias("Monto_Prorrateado_Canal"))
                            .select(["Programa", "Canal", grano_col, "Monto_Prorrateado_Canal"]))

    # Igual que en calcular_grano(): la bolsa de un Canal+periodo sin leads de campaña
    # general nunca entra al join de arriba (parte de `pct`) y se perdería del total --
    # se agrega como fila propia "Campañas Generales".
    prorrateado_por_canal = (prorrateo_detalle.group_by(["Canal", grano_col])
                                              .agg(pl.col("Monto_Prorrateado_Canal").sum().alias("Prorrateado")))
    faltante = bolsa_sin_prorratear(bolsa, prorrateado_por_canal, grano_col)
    if faltante.height:
        fila_faltante = faltante.select([
            pl.lit("Campañas Generales").alias("Programa"), "Canal", grano_col,
            pl.col("Monto").alias("Monto_Prorrateado_Canal"),
        ])
        prorrateo_detalle = pl.concat([prorrateo_detalle, fila_faltante], how="diagonal_relaxed")

    prorrateo = (prorrateo_detalle.group_by(["Programa", "Canal", grano_col])
                                  .agg(pl.col("Monto_Prorrateado_Canal").sum()))

    sin_clever = (directa.join(prorrateo, on=["Programa", "Canal", grano_col], how="full", coalesce=True)
                         .with_columns([pl.col("Inversion_Directa").fill_null(0.0),
                                        pl.col("Monto_Prorrateado_Canal").fill_null(0.0)])
                         .with_columns((pl.col("Inversion_Directa") +
                                        pl.col("Monto_Prorrateado_Canal")).alias("Real"))
                         .select(["Programa", "Canal", grano_col, "Real"]))

    clever_c = (clever.group_by(["Programa", grano_col])
                      .agg(pl.col("Inversion_Clever").sum().alias("Real"))
                      .with_columns(pl.lit("Clever").alias("Canal"))
                      .select(["Programa", "Canal", grano_col, "Real"]))

    total = pl.concat([sin_clever, clever_c], how="vertical_relaxed")

    return (_colapsar_por_programa_canal(total, grano_col),
            _colapsar_por_programa_canal(sin_clever, grano_col))


def cpl_real_canal(inv_total: pl.DataFrame, lead_pagos: pl.DataFrame) -> pl.DataFrame:
    """CPL = Inversion (incluye Clever) / Leads pagos (incluye Clever), por
    (Fecha, k_prog, Canal), solo para los canales pagos que entran en el
    denominador del CPL (CANALES_PAGOS_CPL_DENOM, ya incluye "Clever").
    Recibe la inversion TOTAL (no la de "sin Clever") porque el CPL ya cuenta
    Clever tanto en el numerador como en el denominador."""
    base = (inv_total.filter(pl.col("Canal").is_in(CANALES_PAGOS_CPL_DENOM))
                     .select(["Fecha", "k_prog", "Canal", pl.col("Real").alias("Inversion_CPL")]))
    piv = base.join(lead_pagos, on=["Fecha", "k_prog", "Canal"], how="full", coalesce=True)
    return (piv.with_columns(
                pl.when(pl.col("Lead_Pagos").is_not_null() & (pl.col("Lead_Pagos") > 0))
                  .then(pl.col("Inversion_CPL") / pl.col("Lead_Pagos"))
                  .otherwise(None).alias("Real"))
               .with_columns(pl.lit(None, dtype=pl.Utf8).alias("Programa_origen"))
               .select(["Fecha", "k_prog", "Canal", "Real", "Programa_origen"]))


def matriculas_reales_canal(grano: str) -> pl.DataFrame:
    """Real de Matrículas por canal, Canal = Canal_Final.
      * cohorte: Matriculas_Validadas.parquet (RUTA_MATRICULAS), fecha = Periodo_CCP.
      * mes: Matriculas_Mes_Validadas.parquet (RUTA_MATRICULAS_MES_VALIDADAS,
        Bases Parquet), fecha = Fecha_Contabilizacion truncada al mes -- mismo
        esquema que el de cohorte (sí trae Canal_Final), validado al grano mes."""
    ruta = RUTA_MATRICULAS if grano == "cohorte" else RUTA_MATRICULAS_MES_VALIDADAS
    col_fecha = (COL_PERIODO_CCP_MATRICULAS if grano == "cohorte"
                else COL_FECHA_CONTAB_MATRICULAS)

    mat = pl.read_parquet(ruta)
    for col, val in FILTRO_MATRICULAS.items():
        mat = mat.filter(pl.col(col) == val)

    mat = mat.with_columns([
        a_fecha(pl.col(col_fecha)).alias("Fecha"),
        clave_programa(pl.col(COL_PROGRAMA_MATRICULAS)).alias("k_prog"),
        pl.col("Canal_Final").cast(pl.Utf8).str.strip_chars()
          .replace("", None).fill_null("Sin Canal").alias("Canal"),
    ])
    if grano == "mes":
        mat = mat.with_columns(pl.col("Fecha").dt.truncate("1mo").alias("Fecha"))

    conteo = pl.len() if CONTEO_MATRICULAS == "filas" else pl.col("Cant_Matricula").sum()
    return (mat.drop_nulls("Fecha")
               .group_by(["Fecha", "k_prog", "Canal"])
               .agg([conteo.cast(pl.Float64).alias("Real"),
                     pl.col(COL_PROGRAMA_MATRICULAS).first().alias("Programa_origen")]))


def construir_por_canal(grano: str, inv: pl.DataFrame, gen: pl.DataFrame,
                        clever: pl.DataFrame) -> pl.DataFrame:
    """grano: 'mes' | 'cohorte'. Tabla larga Tipo x Canal x Programa x Fecha
    para Lead, Matriculas, Inversion y CPL."""
    grano_inv = "Mes_Key" if grano == "mes" else "Cohorte_Fecha"
    hoja_metas = HOJA_METAS_MES if grano == "mes" else HOJA_METAS_COHORTE
    candidatas_fecha = (CANDIDATAS_FECHA_MES_METAS_CANAL if grano == "mes"
                        else CANDIDATAS_FECHA_COHORTE_METAS)

    print(f"\n[{grano.upper()}] Metas por canal <- Historico Metas.xlsx :: '{hoja_metas}'")
    metas_canal = leer_metas_canal(hoja_metas, candidatas_fecha)
    meta_mat = leer_meta_matriculas_programa(hoja_metas, candidatas_fecha)

    print(f"[{grano.upper()}] Real de Lead por canal...")
    real_lead = leads_reales_canal(grano)
    lead_pagos = leads_pagos_canal(grano)

    print(f"[{grano.upper()}] Real de Matrículas por canal...")
    real_mat = matriculas_reales_canal(grano)

    print(f"[{grano.upper()}] Real de Inversión y CPL por canal...")
    real_inv_total, _real_inv_sin_clever = inversion_real_canal(inv, gen, clever, grano_inv)
    real_cpl = cpl_real_canal(real_inv_total, lead_pagos)

    # CPL es derivado (Inversion / Lead_Pagos) y no trae su propio nombre de
    # programa "bonito" -- se resuelve con el mismo mapa k_prog -> nombre
    # visto en Lead/Matriculas/Inversion (mismo criterio que actualizar_mes(),
    # que arma "origen" concatenando las fuentes reales).
    origen = (pl.concat([real_lead.select(["k_prog", "Programa_origen"]),
                        real_mat.select(["k_prog", "Programa_origen"]),
                        real_inv_total.select(["k_prog", "Programa_origen"])],
                       how="vertical_relaxed")
                .drop_nulls("Programa_origen")
                .unique(subset=["k_prog"], keep="first"))

    piezas = []
    for tipo, real_df in [("Lead", real_lead), ("Inversion", real_inv_total), ("CPL", real_cpl)]:
        meta_df = (metas_canal.filter(pl.col("Tipo") == tipo)
                              .select(["Fecha", "k_prog", "Canal", "Meta", "Programa_canon"]))
        t = (real_df.join(meta_df, on=["Fecha", "k_prog", "Canal"], how="full", coalesce=True)
                    .with_columns(pl.lit(tipo).alias("Tipo")))
        piezas.append(t)

    # Matriculas: la Meta es por Programa (no por canal, ver
    # leer_meta_matriculas_programa) -- se junta solo por Fecha+k_prog, así
    # que el mismo valor se repite en cada fila de Canal de ese Programa.
    t_mat = (real_mat.join(meta_mat, on=["Fecha", "k_prog"], how="full", coalesce=True)
                     .with_columns([pl.lit("Matriculas").alias("Tipo"),
                                    pl.col("Canal").fill_null("Sin Canal").alias("Canal")]))
    piezas.append(t_mat)

    t = pl.concat(piezas, how="diagonal_relaxed")
    t = _cumplimiento(t, en_rango=pl.lit(True))
    t = (t.join(origen.rename({"Programa_origen": "Programa_origen_map"}), on="k_prog", how="left")
          .with_columns(pl.coalesce(["Programa_origen", "Programa_origen_map"]).alias("Programa_origen")))
    t = t.with_columns(pl.coalesce(["Programa_canon", "Programa_origen", "k_prog"]).alias("Programa"))
    t = _aplicar_cortes_confianza(t)
    t = _forzar_nombre_programa(t)

    return (t.select(["Tipo", "Canal", "Programa", "Meta", "Real", "Cumplimiento", "Fecha"])
             .sort(["Fecha", "Tipo", "Canal", "Programa"]))


def guardar_por_canal(tabla_mes: pl.DataFrame, tabla_coh: pl.DataFrame) -> None:
    for df, ruta in [(tabla_mes, RUTA_SALIDA_CANAL_MES), (tabla_coh, RUTA_SALIDA_CANAL_COHORTE)]:
        unico = df.unique(subset=["Fecha", "Programa", "Canal", "Tipo"], keep="first")
        if unico.height != df.height:
            print(f"  [aviso] {ruta}: {df.height - unico.height:,} filas duplicadas por "
                  f"(Fecha, Programa, Canal, Tipo); se conservó una de cada una.", file=sys.stderr)
            df = unico
        Path(ruta).parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(ruta)
        print(f"\n{df.height:,} filas -> {ruta}")
        resumen = (df.filter(pl.col("Real").is_not_null())
                     .group_by("Tipo").agg([pl.col("Fecha").max().alias("ultimo"),
                                            pl.len().alias("filas")]).sort("Tipo"))
        for tipo, ultimo, filas in resumen.rows():
            print(f"    {tipo:12} hasta {ultimo}  ({filas:,} filas con Real)")


# =====================================================================
# MAIN
# =====================================================================
def main():
    global SILVER
    ap = argparse.ArgumentParser()
    ap.add_argument("--canales", default=DIR_CANALES)
    ap.add_argument("--silver-pauta", default=DIR_SILVER_PAUTA)
    ap.add_argument("--leads", default=RUTA_LEADS_CONSOLIDADO)
    args = ap.parse_args()

    globals()["RUTA_LEADS_CONSOLIDADO"] = args.leads

    # El grano de cohorte va por Cohorte_Fecha; Cohorte_Txt es solo etiqueta
    # (el texto se repite entre años).
    cal_pd = pd.read_parquet(Path(args.canales) / CALENDARIO)
    cal_pl = pl.from_pandas(cal_pd[["Fecha", "Cohorte_Fecha", "Cohorte_Txt"]]
                            .rename(columns={"Fecha": "Fecha_Creacion"})).with_columns([
        pl.col("Fecha_Creacion").cast(pl.Date),
        pl.col("Cohorte_Fecha").cast(pl.Date),
        pl.col("Cohorte_Txt").cast(pl.Utf8),
    ]).unique(subset=["Fecha_Creacion"], keep="first")
    cal_pl = cal_pl.with_columns(pl.col("Cohorte_Fecha").alias("Fecha"))

    # SILVER se usa SOLO para la inversión (necesita 'ID de campaña').
    SILVER = normalizar_contact(pl.read_parquet(RUTA_SILVER))

    print("[A] Inversión — cargando pauta y prorrateando por canal...")
    sembrar_pauta_de_s3(args.silver_pauta)
    inv = cargar_inversion(args.silver_pauta, cal_pl)
    gen = cargar_leads_generales(SILVER, cal_pl)
    clever = cargar_inversion_clever(args.canales, cal_pl)

    res_mes = calcular_grano(inv, gen, "Mes_Key", clever)
    res_coh = calcular_grano(inv, gen, "Cohorte_Fecha", clever)

    clever_mes = clever_por_grano(clever, "Mes_Key")
    clever_coh = clever_por_grano(clever, "Cohorte_Fecha")
    mapa_txt = (cal_pl.select(["Cohorte_Fecha", "Cohorte_Txt"])
                      .drop_nulls("Cohorte_Fecha")
                      .unique(subset=["Cohorte_Fecha"], keep="first"))
    exportar_excel(res_mes, res_coh, RUTA_EXCEL_INVERSION, clever_mes, clever_coh, mapa_txt)

    inversion_mes = res_mes[1]
    inversion_coh = res_coh[1]

    print("\n[A2] Programas activos por cohorte (para excluir inactivos)...")
    programas_activos = cargar_programas_activos_cohorte()

    metas_coh = construir_cohorte(inversion_coh, cal_pl, programas_activos)
    metas_mes = actualizar_mes(inversion_mes)   # grano mes: NO se filtra por activo

    for df, ruta in [(metas_mes, RUTA_SALIDA_MES), (metas_coh, RUTA_SALIDA_COHORTE)]:
        unico = df.unique(subset=["Fecha", "Programa", "Tipo"], keep="first")
        if unico.height != df.height:
            print(f"  [aviso] {ruta}: {df.height - unico.height:,} filas duplicadas por "
                  f"(Fecha, Programa, Tipo); se conservó una de cada una.", file=sys.stderr)
            df = unico
        Path(ruta).parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(ruta)
        print(f"\n{df.height:,} filas -> {ruta}")

    for df, ruta in [(metas_mes, RUTA_SALIDA_MES_BI), (metas_coh, RUTA_SALIDA_COHORTE_BI)]:
        if ruta:
            bi = a_formato_bi(df)
            Path(ruta).parent.mkdir(parents=True, exist_ok=True)
            bi.write_parquet(ruta)
            print(f"{bi.height:,} filas -> {ruta}  (aditivo BI)")

    print("\n[B2] Metas POR CANAL (mismo inv/gen/clever ya cargados arriba)...")
    canal_mes = construir_por_canal("mes", inv, gen, clever)
    canal_coh = construir_por_canal("cohorte", inv, gen, clever)
    guardar_por_canal(canal_mes, canal_coh)


if __name__ == "__main__":
    main()