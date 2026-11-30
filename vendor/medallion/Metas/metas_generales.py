"""
Consolidación de metas -> Excel (hojas: 'cohorte' y 'mes') + parquet en S3

Salida: una fila por Fecha + Programa, una columna por métrica. Además del
Excel de siempre, df_mes y df_cohorte se suben como parquet a Gold/Metas en S3
(metas_canal.parquet y metas_canal_cohorte.parquet) -- CAC.py los consume para
bajar las metas mensuales globales a Programa x Canal.

Dos motores de extracción:

  1. GRILLA (MetaConfig)      -> un bloque de cohortes en una sola hoja, con
     columnas de mes y una columna de total por cohorte.
     Usado por: matrículas (PROYECCION_METAS) e ingresos (META_INGRESOS).

  2. HOJAS (PlaneacionConfig) -> un libro donde cada hoja es un período.
     Las hojas 'MES' alimentan la hoja 'mes' y las hojas 'CH' la de 'cohorte'.
     Usado por: Planeaciones_Mensuales (leads, CPL e inversión).

Reglas de la grilla:
  - Cohortes en la fila configurada (celdas combinadas -> ancla superior izq).
  - Sub-bloques opcionales dentro del cohorte (REGIÓN / DIGITAL / TOTAL).
  - Dentro de un bloque, las columnas con nombre de mes son los meses y la
    primera con encabezado que NO es mes es el total (INICIO, 'T ENERO', ...).
  - Filas cuyo nombre contiene 'TOTAL' se omiten (son encabezados de sección).

Reglas de las planeaciones:
  - Las hojas 'Planeación de medios' se ignoran.
  - Si un mes o cohorte tiene varias hojas: primero se botan las PLANTILLAS
    (las que no traen dato en PLANEACIONES.requeridas, por defecto
    'Leads Total'), siempre que quede alguna hermana con datos; de las que
    sobreviven gana la que NO tiene días en el nombre, y si ninguna, la que
    declare más días.
    El filtro de plantillas se agregó por octubre 2026: el libro traía una
    'Planeación CAC MES Oct 2026' con solo los CPL llenos que, por ser la
    primera hoja, le ganaba el desempate a 'Planeación CAC MES Octubre 2026'
    (la real) y dejaba octubre con leads e inversión en cero.

Fechas: el año de cada mes se deduce del cohorte. Las columnas de un bloque son
cronológicas y cierran en el mes del cohorte, así que todo mes posterior en el
calendario pertenece al año anterior (ENE_26 -> OCT/NOV/DIC son de 2025).

Programas: se cruzan por clave normalizada (sin tildes, puntuación ni
mayúsculas). MAPEO_PROGRAMAS sólo cubre los nombres realmente distintos.

Histórico: METAS/PLANEACIONES son los Excel vivos y solo se usan para el
período ACTUAL y los siguientes. Todo lo anterior al corte sale de
Historico Metas.xlsx (el de Growth, bajado del landing de S3), que trae el
histórico completo desde 2021 -- ver corte_mes_actual()/corte_cohorte_actual()
y cargar_historico*() más abajo.
"""

from __future__ import annotations

import io
import re
import os
import sys
import unicodedata
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import pandas as pd
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font
from openpyxl.utils import column_index_from_string, get_column_letter

# Credenciales / región / bucket de AWS y homologación de Programa: archivos generales del
# pipeline (Documents/Trabajo/Pipeline Orquestado/Common/). Esta etapa vive fuera de esa
# carpeta (la corre main.py con cwd = Nueva Medallion/), así que se agrega al sys.path.
# Metas/ -> Nueva Medallion/ -> raíz del repo -> Pipeline Orquestado/
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "Pipeline Orquestado"))
from Common import homologacion as hom  # noqa: E402
from Common.aws_config import HACER_BACKUP, S3_BUCKET, cliente_s3, s3_key_exists  # noqa: E402

# ---------------------------------------------------------------------------
# Parámetros generales
# ---------------------------------------------------------------------------

                    # <-- ajustar
ARCHIVO_SALIDA = "./Historico Metas.xlsx"  #<-- ajustar

COL_FECHA = "Fecha"
COL_PROGRAMA = "Programa"
COL_COHORTE = "Cohorte"
FORMATO_FECHA = "DD/MM/YYYY"

INCLUIR_NOMBRE_COHORTE = True     # columna Cohorte (ENE_26) en la hoja 'cohorte'
ANIO_COHORTE_DEFECTO = 2026       # año a usar si el cohorte no lo trae en el nombre
FILTRO_ANIO: Optional[int] = None  # None = todos los años

MESES_VALIDOS = ["ENE", "FEB", "MAR", "ABR", "MAY", "JUN",
                 "JUL", "AGO", "SEP", "OCT", "NOV", "DIC"]
ORDEN_MES = {m: i for i, m in enumerate(MESES_VALIDOS)}   # 0-based
MESES_LARGOS = {"ENERO": 0, "FEBRERO": 1, "MARZO": 2, "ABRIL": 3, "MAYO": 4,
                "JUNIO": 5, "JULIO": 6, "AGOSTO": 7, "SEPTIEMBRE": 8,
                "OCTUBRE": 9, "NOVIEMBRE": 10, "DICIEMBRE": 11}

PALABRA_ENCABEZADO = "TOTAL"      # filas a omitir dentro de los programas

# ---------------------------------------------------------------------------
# Salida: metas_canal (Gold, S3) -- lo mismo que df_cohorte/df_mes, en parquet.
# CAC.py (Nueva Medallion/CAC/CAC.py) lee la versión "mes" de acá para bajar
# las metas mensuales globales a Programa x Canal (agregar_participaciones()).
# ---------------------------------------------------------------------------
# Las credenciales / región / bucket de AWS (y HACER_BACKUP) se importan arriba del archivo
# general Common/aws_config.py -- acá solo quedan las keys propias de esta etapa.
S3_KEY_METAS_CANAL_MES     = "Marketing_y_Ventas/UMV/Gold/Metas/metas_canal.parquet"
S3_KEY_METAS_CANAL_COHORTE = "Marketing_y_Ventas/UMV/Gold/Metas/metas_canal_cohorte.parquet"

# Mismo contenido que los dos parquet de arriba (histórico + grilla 2026 ya
# unidos), pero en un solo Excel con las hojas "mes" y "cohorte" -- para quien
# prefiera abrirlo directo en vez de leer el parquet.
S3_KEY_HISTORICO_METAS = "Marketing_y_Ventas/UMV/Gold/Metas/Historico Metas.xlsx"

# Copias locales opcionales (auditoría/debug). None para no escribirlas.
SALIDA_PARQUET_MES     = "./metas_canal.parquet"
SALIDA_PARQUET_COHORTE = "./metas_canal_cohorte.parquet"
SALIDA_HISTORICO_METAS = "./Historico Metas.xlsx"

S3_BACKUP_PREFIX = "Marketing_y_Ventas/UMV/Gold/Metas/_backups"

# ---------------------------------------------------------------------------
# Histórico (2025 hacia atrás): METAS/PLANEACIONES de arriba solo cubren 2026
# en adelante (son los Excel "vivos" de ese año -- PROYECCION METAS 2026,
# META INGRESOS 2026, Planeaciones Mensuales 2026). Todo lo anterior sale de
# Historico Metas.xlsx, que sí tiene el histórico completo desde 2021 (mismas
# columnas: Fecha/Cohorte Fecha, Programa, Matrículas Digital/Región, Ingresos
# Digital/Región, Leads_*, CPL_*, Inversión_*).
#
# Se filtra a ANTES del corte del período actual: de ahí en adelante manda la
# unión de los Excel vivos de arriba, no el histórico (que puede quedar
# desactualizado para el período en curso).
# ---------------------------------------------------------------------------
RUTA_HISTORICO = "../metas/Historico Metas.xlsx"   # <-- relativo a cwd = Nueva Medallion/
HOJA_HISTORICO_COHORTE = "Cohorte"
HOJA_HISTORICO_MES = "Mes"
COL_HISTORICO_FECHA_COHORTE = "Cohorte Fecha"      # la hoja Cohorte no usa "Fecha" sino esto


# ===========================================================================
# ACTUALIZACION INCREMENTAL: el corte es el PERIODO ACTUAL, no una fecha fija
# ===========================================================================
# Regla: se REGENERA desde los Excel vivos el periodo actual y los que vienen
# despues; todo lo anterior se conserva del Historico.
#
#     periodo >= corte  ->  grilla viva (planeaciones + proyeccion + ingresos)
#     periodo <  corte  ->  Historico Metas de ENTRADA (el de Growth)
#
# POR QUE NO UNA FECHA FIJA
# -------------------------
# Antes era FECHA_CORTE_HISTORICO = date(2026, 1, 1), o sea que TODO 2026 se
# recalculaba en cada corrida. Dos problemas:
#
#   1. Un periodo cerrado se puede mover si alguien edita una hoja vieja de
#      las planeaciones. Los periodos cerrados no deberian cambiar.
#   2. Un periodo sin hoja viva quedaba vacio en vez de caer al Historico.
#      Es lo que pasaba con el cohorte ENE_26: no existe una hoja
#      'Planeación CAC CH ENE 2026' (la unica ENE/CH es de medios, excluida),
#      asi que su unica fuente posible es el Historico.
#
# El corte es POR GRANO porque los granos no avanzan juntos: el mes cambia
# cada mes y la cohorte cada dos.
#
# Override para pruebas o para reprocesar hacia atras a proposito:
#     METAS_CORTE_MES=2026-01-01  METAS_CORTE_COHORTE=2026-01-01
COHORTES_MESES = (1, 3, 5, 7, 9, 11)   # ENE, MAR, MAY, JUL, SEP, NOV


def corte_mes_actual(hoy: Optional[date] = None) -> date:
    """Primer dia del mes en curso."""
    hoy = hoy or date.today()
    return date(hoy.year, hoy.month, 1)


def corte_cohorte_actual(hoy: Optional[date] = None) -> date:
    """Primer dia de la cohorte en curso. Son bimestrales y arrancan en enero,
    asi que la actual es la ultima que ya empezo: en octubre es SEP, en
    noviembre es NOV."""
    hoy = hoy or date.today()
    mes = max(m for m in COHORTES_MESES if m <= hoy.month)
    return date(hoy.year, mes, 1)


def _corte_de_entorno(var: str, defecto: date) -> date:
    crudo = os.getenv(var)
    if not crudo:
        return defecto
    try:
        return datetime.strptime(crudo.strip(), "%Y-%m-%d").date()
    except ValueError:
        print(f"  [aviso] {var}={crudo!r} no es una fecha YYYY-MM-DD; "
              f"se usa {defecto}", file=sys.stderr)
        return defecto

s3 = cliente_s3()

# ===========================================================================
# INSUMOS DESDE S3 (Landing/Metas) -- el Apps Script los deja ahí
# ===========================================================================
# Antes los cuatro Excel de entrada se leían del disco (./Metas/*.xlsx y
# ../metas/Historico Metas.xlsx), o sea que esta etapa solo corría en una
# máquina con esa estructura y con los archivos copiados a mano. Ahora se bajan
# del landing de S3, que es donde el Apps Script de metas los publica.
#
# Se descargan a STAGING_S3 y se REESCRIBEN las rutas de METAS / PLANEACIONES /
# RUTA_HISTORICO para apuntar ahí. Toda la lógica de extracción queda intacta:
# sigue leyendo rutas locales, solo que ahora las puso este bloque.
#
# USAR_S3_LANDING = False vuelve al comportamiento viejo (archivos locales),
# que sirve para correr sin red o para comparar contra una copia a mano.
USAR_S3_LANDING = os.getenv("METAS_USAR_S3_LANDING", "1") not in ("0", "false", "False")
STAGING_S3 = Path("./Metas/_landing")

# Matriz de Aperturas (TRUE/FALSE por programa x cohorte). De acá sale el
# ACTIVO LEADS de las cohortes que el Histórico de Growth todavía no trae
# -- ver activos_de_aperturas() más abajo.
RUTA_APERTURAS_ACT = "./Copia de Fechas de inicio  y fin cohortes .xlsx"
S3_KEY_APERTURAS = "Marketing_y_Ventas/UMV/Dim/Fechas/Fechas_Cohortes.xlsx"

# nombre lógico -> (key en S3, nombre con el que se guarda en STAGING_S3)
S3_LANDING = {
    "proyeccion": ("Marketing_y_Ventas/UMV/Landing/Metas/proyeccion/"
                   "proyeccion_metas_2026_scala_formulado.xlsx",
                   "PROYECCION METAS 2026_SCALA_Formulado.xlsx"),
    "meta_ingresos": ("Marketing_y_Ventas/UMV/Landing/Metas/meta_ingresos/"
                      "meta_ingresos_2026.xlsx",
                      "META INGRESOS 2026.xlsx"),
    "planeaciones": ("Marketing_y_Ventas/UMV/Landing/Metas/planeaciones/"
                     "planeaciones_mensuales_2026.xlsx",
                     "Planeaciones Mensuales 2026.xlsx"),
    # El "Historico Metas.xlsx" DE ENTRADA, el que mantiene Growth: hojas
    # 'Cohorte'/'Mes' y columna ACTIVO LEADS.
    # >>> OJO: NO es el de Gold. <<< El de Gold es la SALIDA de esta etapa.
    # Apuntar la entrada a Gold hace que la etapa se lea a sí misma y borre
    # ACTIVO LEADS para siempre (lo avisa config_metas.yaml en mayúsculas).
    "historico": ("Marketing_y_Ventas/UMV/Landing/Metas/Historico Metas.xlsx",
                  "Historico Metas ENTRADA.xlsx"),
    # Matriz de Aperturas (TRUE/FALSE por programa x cohorte). De aca sale el
    # ACTIVO LEADS de las cohortes que el Historico de Growth todavia no trae.
    "aperturas": (S3_KEY_APERTURAS,
                  "Copia de Fechas de inicio  y fin cohortes .xlsx"),
}


def bajar_insumos_de_s3() -> dict:
    """Baja los Excel de entrada del landing a STAGING_S3.

    Devuelve {nombre_logico: Path local}. Si una descarga falla se avisa y se
    deja fuera del dict: quien llama decide si puede seguir sin ese insumo
    (la grilla viva y el histórico son independientes entre sí)."""
    STAGING_S3.mkdir(parents=True, exist_ok=True)
    locales = {}
    print("[landing] Bajando insumos de s3://{}/.../Landing/Metas/".format(S3_BUCKET))
    for nombre, (key, archivo) in S3_LANDING.items():
        destino = STAGING_S3 / archivo
        try:
            s3.download_file(S3_BUCKET, key, str(destino))
            print("   [OK] {:<34} {:>8.2f} MB".format(
                nombre, destino.stat().st_size / 1048576))
            locales[nombre] = destino
        except Exception as e:
            print("   [FALTA] {}: {}".format(nombre, e), file=sys.stderr)
    return locales


def aplicar_insumos_de_s3() -> bool:
    """Reescribe las rutas de la configuración para que apunten a STAGING_S3.

    Devuelve False si no se pudo bajar algo esencial, para que main() aborte
    en vez de producir un consolidado a medias (p.ej. sin planeaciones, que
    dejaría leads/CPL/inversión de 2026 en cero sin que nadie se entere)."""
    global RUTA_HISTORICO
    locales = bajar_insumos_de_s3()

    esenciales = [n for n in ("proyeccion", "meta_ingresos", "planeaciones")
                  if n not in locales]
    if esenciales:
        print("\n  ERROR: faltan insumos esenciales del landing: {}\n"
              "  Sin ellos el consolidado saldría incompleto y en silencio.\n"
              "  Revisá que el Apps Script de metas haya corrido, o corré con\n"
              "  METAS_USAR_S3_LANDING=0 para usar los archivos locales."
              .format(esenciales), file=sys.stderr)
        return False

    # Los MetaConfig traen la ruta del Excel en .archivo; se repunta por
    # nombre de archivo para no depender del orden de la lista.
    por_archivo = {
        "PROYECCION METAS 2026_SCALA_Formulado.xlsx": locales["proyeccion"],
        "META INGRESOS 2026.xlsx": locales["meta_ingresos"],
    }
    for cfg in METAS:
        base = Path(cfg.archivo).name
        if base in por_archivo:
            cfg.archivo = str(por_archivo[base])

    PLANEACIONES.archivo = str(locales["planeaciones"])

    global RUTA_APERTURAS_ACT
    if "aperturas" in locales:
        RUTA_APERTURAS_ACT = str(locales["aperturas"])

    if "historico" in locales:
        RUTA_HISTORICO = str(locales["historico"])
    else:
        print("   [aviso] no se pudo bajar el Historico Metas DE ENTRADA del "
              "landing; se usa el local {}".format(RUTA_HISTORICO), file=sys.stderr)

    print("   insumos repuntados a {}".format(STAGING_S3))
    return True


def subir_parquet_a_s3(df: pd.DataFrame, key: str, etiqueta: str) -> None:
    if HACER_BACKUP and s3_key_exists(key):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre = key.rsplit("/", 1)[-1].rsplit(".", 1)[0]
        backup_key = f"{S3_BACKUP_PREFIX}/{nombre}_{ts}.parquet"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": key})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")

    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buf.getvalue())
    print(f"      [OK] {etiqueta} -> s3://{S3_BUCKET}/{key}  ({len(df):,} filas x {len(df.columns)} cols)")


# ===========================================================================
# ESTRUCTURA DE GROWTH para el Excel de salida
# ===========================================================================
# El Excel que escribe esta etapa es, además de un reporte, el INSUMO de
# Consolidado Leads.py y de metas.py. Y hasta el 3-nov-2026 no servía para eso:
#
#   - hojas 'cohorte'/'mes' en minúscula, cuando Consolidado Leads.py hace
#     pl.read_excel(sheet_name="Cohorte") sin resolver mayúsculas;
#   - la hoja de cohorte traía 'Fecha' + 'Cohorte' en vez de 'Cohorte Fecha';
#   - y, lo más grave, PERDÍA la columna ACTIVO LEADS, que es la que
#     Consolidado Leads.py usa para Programa_Activo.
#
# Resultado: apuntar un consumidor a este Excel fallaba con
# "no matching sheet found when sheet_name is 'Cohorte'", o peor, corría y
# dejaba Programa_Activo en 'Sin Info' para todo el mundo.
#
# ACTIVO LEADS no se puede CALCULAR acá: la mantiene Growth a mano por
# programa + cohorte. Así que se pasa through desde el Historico de ENTRADA.
# Lo mismo con 'CPL ATL' e 'Inversión ATL', que no existen en las planeaciones
# (ver los comentarios en PLANEACIONES.columnas) y solo viven en el histórico.
#
# Los PARQUET (metas_canal*) NO cambian: CAC.py los consume esperando 'Fecha'
# y este bloque solo toca el Excel.
COL_ACTIVO_LEADS = "ACTIVO LEADS"
COLS_SOLO_HISTORICO = ["CPL ATL", "Inversión ATL"]

# ===========================================================================
# ACTIVO LEADS para cohortes que el Historico de Growth todavia no tiene
# ===========================================================================
# El passthrough trae ACTIVO LEADS del Historico de Growth, pero ese archivo
# va por detras: al 3-nov-2026 llegaba hasta NOV_26, asi que el cohorte ENE_27
# quedaba con la columna vacia en las 39 filas -- y Consolidado Leads.py deja
# esos programas en 'Sin Info'.
#
# La matriz de Aperturas del archivo de fechas de cohorte tiene justamente eso:
# una celda TRUE/FALSE por programa x cohorte. Se usa para RELLENAR lo que el
# passthrough deja vacio (no para pisarlo: donde Growth puso un valor, manda
# Growth).
#
# DOS LAYOUTS DISTINTOS EN EL MISMO LIBRO
# ---------------------------------------
#   'Aperturas 2024/2025/2026' -> encabezado con 'PROGRAMAS' en la columna 0 y
#                                 las cohortes desde la columna 1.
#   'Aperturas 2027'           -> encabezado en otra fila, con 'Programa' en la
#                                 columna 2 (antes van Nivel y CECO) y dos
#                                 filas de metadatos ('Fecha de inicio',
#                                 'Periodo académico') entre el encabezado y
#                                 los datos.
# Por eso no se fija la fila ni la columna: se BUSCA la celda 'PROGRAMA(S)' y
# de ahi salen las dos. Asi el proximo año no hay que tocar nada si vuelven a
# cambiar el formato.
# (RUTA_APERTURAS_ACT y S3_KEY_APERTURAS se definen arriba, junto a S3_LANDING,
#  porque ese dict las referencia.)
MESES_AP = {"ENERO": 1, "FEBRERO": 2, "MARZO": 3, "ABRIL": 4, "MAYO": 5,
            "JUNIO": 6, "JULIO": 7, "AGOSTO": 8, "SEPTIEMBRE": 9,
            "OCTUBRE": 10, "NOVIEMBRE": 11, "DICIEMBRE": 12}
# Etiquetas de la columna Programa que NO son programas.
NO_PROGRAMA_AP = ("FECHA DE INICIO", "PERIODO ACADEMICO", "PERIODO ACADÉMICO")


def _cohortes_de_fila(fila, c_prog: int, anio: int) -> dict:
    """{indice de columna: fecha de cohorte} leyendo los meses de una fila,
    a la derecha de la columna de Programa y hasta el primer TOTAL."""
    cohortes = {}
    for j in range(c_prog + 1, len(fila or [])):
        if fila[j] is None:
            continue
        t = normalizar(fila[j])
        if "TOTAL" in t:
            break
        mes = next((m for m in MESES_AP if m in t), None)
        if mes:
            cohortes[j] = date(anio, MESES_AP[mes], 1)
    return cohortes


def _ubicar_encabezado_aperturas(datos, anio: int):
    """(fila donde estan las cohortes, columna de Programa, cohortes) o None.

    La etiqueta 'PROGRAMA(S)' y los nombres de cohorte NO siempre viven en la
    misma fila: en 'Aperturas 2027' si, pero en 'Aperturas 2025/2026' la
    etiqueta esta una fila arriba de los 'CH ENERO / CH MARZO / ...'. Asi que
    se ubica la etiqueta y despues se busca, en esa fila o en las dos
    siguientes, la que traiga nombres de mes."""
    for i, fila in enumerate(datos[:12]):
        for j, celda in enumerate(fila or []):
            if celda is None:
                continue
            if normalizar(celda) in ("PROGRAMA", "PROGRAMAS"):
                for k in range(i, min(i + 3, len(datos))):
                    cohortes = _cohortes_de_fila(datos[k], j, anio)
                    if cohortes:
                        return k, j, cohortes
                return None
    return None


def activos_de_aperturas(ruta: str) -> pd.DataFrame:
    """La matriz de Aperturas -> (Cohorte Fecha, Programa, ACTIVO LEADS).

    TRUE -> 'ACTIVO', FALSE -> 'NO ACTIVO'. Se recorren TODAS las hojas
    'Aperturas <año>' del libro; el año sale del nombre de la hoja."""
    vacio = pd.DataFrame(columns=[COL_HISTORICO_FECHA_COHORTE, COL_PROGRAMA,
                                  COL_ACTIVO_LEADS])
    p = Path(ruta)
    if not p.exists():
        print(f"      [aviso] no existe {p}; ACTIVO LEADS no se rellena desde "
              f"Aperturas", file=sys.stderr)
        return vacio

    wb = load_workbook(p, read_only=True, data_only=True)
    filas = []
    for hoja in wb.sheetnames:
        n = normalizar(hoja)
        if not n.startswith("APERTURAS "):
            continue          # saltea 'Forecast Aperturas 2024' y las demas
        a = RE_ANIO.search(n)
        if not a:
            continue
        anio = int(a.group(1))

        datos = list(wb[hoja].iter_rows(values_only=True))
        ubic = _ubicar_encabezado_aperturas(datos, anio)
        if ubic is None:
            print(f"      [aviso] '{hoja}': no pude ubicar la columna 'Programa' "
                  f"con columnas de cohorte; se omite", file=sys.stderr)
            continue
        f_enc, c_prog, cohortes = ubic

        n_prog = 0
        for fila in datos[f_enc + 1:]:
            if not fila or c_prog >= len(fila) or fila[c_prog] is None:
                continue
            crudo = str(fila[c_prog]).strip()
            t = normalizar(crudo)
            if not crudo or "TOTAL" in t or t in NO_PROGRAMA_AP:
                continue
            prog = canonizar(crudo)
            n_prog += 1
            for j, fecha in cohortes.items():
                if j >= len(fila) or fila[j] is None:
                    continue
                v = normalizar(fila[j])
                estado = "ACTIVO" if v in ("TRUE", "VERDADERO", "SI", "SÍ") else \
                         "NO ACTIVO" if v in ("FALSE", "FALSO", "NO") else None
                if estado:
                    filas.append({COL_HISTORICO_FECHA_COHORTE: fecha,
                                  COL_PROGRAMA: prog, COL_ACTIVO_LEADS: estado})
        print(f"      Aperturas {anio}: {n_prog} programas x {len(cohortes)} cohortes")
    wb.close()

    if not filas:
        return vacio
    out = pd.DataFrame(filas)
    out[COL_HISTORICO_FECHA_COHORTE] = pd.to_datetime(
        out[COL_HISTORICO_FECHA_COHORTE]).dt.normalize()
    return out.drop_duplicates(
        subset=[COL_HISTORICO_FECHA_COHORTE, COL_PROGRAMA], keep="first")

HOJA_SALIDA_COHORTE = "Cohorte"
HOJA_SALIDA_MES = "Mes"


def _passthrough_del_historico(df: pd.DataFrame, ruta_hist: str, hoja: str,
                               col_fecha_hist: str, col_fecha_df: str,
                               columnas: list[str]) -> pd.DataFrame:
    """Trae `columnas` del Historico de ENTRADA cruzando por fecha + programa.

    Las que no estén en el origen se crean vacías: es mejor una columna vacía
    que una columna ausente, porque el consumidor chequea presencia."""
    presentes = [c for c in columnas if c]
    if not presentes:
        return df

    p = Path(ruta_hist)
    if not p.exists():
        print(f"      [aviso] no existe {p}: {presentes} quedan vacías", file=sys.stderr)
        for c in presentes:
            df[c] = pd.NA
        return df

    try:
        hist = pd.read_excel(p, sheet_name=hoja)
    except Exception as e:
        print(f"      [aviso] no pude leer {p.name} hoja '{hoja}' ({e}); "
              f"{presentes} quedan vacías", file=sys.stderr)
        for c in presentes:
            df[c] = pd.NA
        return df

    faltan = [c for c in presentes if c not in hist.columns]
    if faltan:
        print(f"      [aviso] {p.name} hoja '{hoja}' no trae {faltan}; "
              f"se crean vacías", file=sys.stderr)
    traer = [c for c in presentes if c in hist.columns]

    if col_fecha_hist not in hist.columns or COL_PROGRAMA not in hist.columns:
        print(f"      [aviso] {p.name} hoja '{hoja}' no trae "
              f"'{col_fecha_hist}'/'{COL_PROGRAMA}'; {presentes} quedan vacías",
              file=sys.stderr)
        for c in presentes:
            df[c] = pd.NA
        return df

    izq = hist[[col_fecha_hist, COL_PROGRAMA] + traer].copy()
    izq[col_fecha_hist] = pd.to_datetime(izq[col_fecha_hist], errors="coerce").dt.normalize()
    izq = izq.rename(columns={col_fecha_hist: "_f"})
    izq["_p"] = izq[COL_PROGRAMA].astype(str).str.strip().str.upper()
    izq = izq.drop(columns=[COL_PROGRAMA]).drop_duplicates(subset=["_f", "_p"], keep="first")

    df = df.copy()
    df["_f"] = pd.to_datetime(df[col_fecha_df], errors="coerce").dt.normalize()
    df["_p"] = df[COL_PROGRAMA].astype(str).str.strip().str.upper()
    df = df.merge(izq, on=["_f", "_p"], how="left").drop(columns=["_f", "_p"])

    for c in presentes:
        if c not in df.columns:
            df[c] = pd.NA

    for c in traer:
        n = int(df[c].notna().sum())
        print(f"      {c:<16} {n:>7,} de {len(df):,} filas con dato "
              f"(del Historico de entrada)")
    return df


def _encabezados_landing(ruta_hist: str, hoja: str) -> list[str]:
    """Nombres de columna, EN ORDEN, de una hoja del Historico de ENTRADA."""
    p = Path(ruta_hist)
    if not p.exists():
        return []
    try:
        wb = load_workbook(p, read_only=True, data_only=True)
        try:
            # El nombre de hoja de Growth puede venir en otra caja ('Mes'/'mes')
            real = next((h for h in wb.sheetnames
                         if normalizar(h) == normalizar(hoja)), None)
            if real is None:
                return []
            fila = next(wb[real].iter_rows(min_row=1, max_row=1, values_only=True), ())
        finally:
            wb.close()
    except Exception as e:
        print(f"      [aviso] no pude leer los encabezados de {p.name} "
              f"hoja '{hoja}' ({e})", file=sys.stderr)
        return []
    return [str(c).strip() for c in fila if c is not None and str(c).strip()]


def _alinear_con_landing(df: pd.DataFrame, ruta_hist: str, hoja: str,
                         llaves: list[str]) -> pd.DataFrame:
    """Deja `df` con EXACTAMENTE las columnas, y en el mismo orden, de la hoja
    equivalente del Historico de ENTRADA (landing).

    El orden de columnas de la salida no se escribe acá: se copia del archivo
    de Growth. Hasta el 11-nov-2026 se armaba a mano ("llaves primero, el resto
    como venía") y la salida de Gold NO coincidía con el landing: 'CR' quedaba
    de última cuando en el landing va 7ª (después de Ingresos Región), y
    'CPL ATL' / 'Inversión ATL' se pegaban al final en vez de ir detrás de
    'CPL Referidos' / 'Inversión Referidos'. Un consumidor que lea por
    POSICIÓN leía otra métrica.

    Columnas del landing que no calculamos -> se crean vacías (mejor vacía que
    ausente: el consumidor chequea presencia). Columnas nuestras que el landing
    no tiene -> se descartan, avisando, porque la estructura manda."""
    cols = _encabezados_landing(ruta_hist, hoja)
    if not cols:
        print(f"      [aviso] sin encabezados del landing para '{hoja}': se usa "
              f"el orden interno (llaves primero)", file=sys.stderr)
        resto = [c for c in df.columns if c not in llaves]
        return df[[c for c in llaves if c in df.columns] + resto]

    faltan = [c for c in cols if c not in df.columns]
    sobran = [c for c in df.columns if c not in cols]
    if faltan:
        print(f"      [aviso] hoja '{hoja}': el landing trae {faltan} y acá no "
              f"se calculan; se escriben vacías", file=sys.stderr)
    if sobran:
        print(f"      [aviso] hoja '{hoja}': {sobran} no están en el landing; "
              f"se descartan para no alterar la estructura", file=sys.stderr)

    out = df.reindex(columns=cols)
    print(f"      hoja '{hoja}': {len(cols)} columnas alineadas con el landing")
    return out


def a_estructura_growth(df_cohorte: pd.DataFrame, df_mes: pd.DataFrame,
                        ruta_hist: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """df_cohorte/df_mes -> la estructura que esperan los consumidores.

    Cohorte: 'Cohorte Fecha' + 'Programa' + 'ACTIVO LEADS' + metricas.
    Mes:     'Fecha' + 'Programa' + metricas.
    Las dos con 'CPL ATL' e 'Inversión ATL' pasadas del histórico."""
    print("\n[estructura] Armando el Excel con la estructura de Growth...")

    coh = df_cohorte.rename(columns={COL_FECHA: COL_HISTORICO_FECHA_COHORTE})
    # 'Cohorte' (ENE_26) es una etiqueta y no está en el esquema de Growth.
    coh = coh.drop(columns=[COL_COHORTE], errors="ignore")

    coh = _passthrough_del_historico(
        coh, ruta_hist, HOJA_HISTORICO_COHORTE, COL_HISTORICO_FECHA_COHORTE,
        COL_HISTORICO_FECHA_COHORTE, [COL_ACTIVO_LEADS] + COLS_SOLO_HISTORICO)

    # --- ACTIVO LEADS: rellenar lo que el Historico no cubre ---------------
    # Solo donde quedo vacio. Donde Growth puso un valor, manda Growth.
    faltantes_antes = int(coh[COL_ACTIVO_LEADS].isna().sum())
    if faltantes_antes:
        ap = activos_de_aperturas(RUTA_APERTURAS_ACT)
        if not ap.empty:
            izq = ap.rename(columns={COL_ACTIVO_LEADS: "_ap"})
            izq["_p"] = izq[COL_PROGRAMA].astype(str).str.strip().str.upper()
            izq = izq[[COL_HISTORICO_FECHA_COHORTE, "_p", "_ap"]]

            coh["_f"] = pd.to_datetime(
                coh[COL_HISTORICO_FECHA_COHORTE], errors="coerce").dt.normalize()
            coh["_p"] = coh[COL_PROGRAMA].astype(str).str.strip().str.upper()
            coh = coh.merge(
                izq.rename(columns={COL_HISTORICO_FECHA_COHORTE: "_f"}),
                on=["_f", "_p"], how="left")
            coh[COL_ACTIVO_LEADS] = coh[COL_ACTIVO_LEADS].fillna(coh["_ap"])
            coh = coh.drop(columns=["_f", "_p", "_ap"])

            quedan = int(coh[COL_ACTIVO_LEADS].isna().sum())
            print(f"      ACTIVO LEADS rellenado desde Aperturas: "
                  f"{faltantes_antes - quedan:,} de {faltantes_antes:,} filas "
                  f"que estaban vacías ({quedan:,} siguen sin dato)")

    mes = _passthrough_del_historico(
        df_mes.copy(), ruta_hist, HOJA_HISTORICO_MES, COL_FECHA, COL_FECHA,
        COLS_SOLO_HISTORICO)

    # Orden de columnas: se COPIA del Historico de ENTRADA (landing), no se
    # escribe a mano. Ver _alinear_con_landing().
    coh = _alinear_con_landing(coh, ruta_hist, HOJA_HISTORICO_COHORTE,
                               [COL_HISTORICO_FECHA_COHORTE, COL_PROGRAMA, COL_ACTIVO_LEADS])
    mes = _alinear_con_landing(mes, ruta_hist, HOJA_HISTORICO_MES,
                               [COL_FECHA, COL_PROGRAMA])
    return coh, mes


def subir_excel_a_s3(df_cohorte: pd.DataFrame, df_mes: pd.DataFrame, key: str, etiqueta: str) -> bytes:
    """Un solo Excel con las hojas 'Cohorte' y 'Mes', en la estructura que
    esperan Consolidado Leads.py y metas.py. Devuelve los bytes ya escritos,
    para reusarlos si se quiere guardar una copia local sin volver a
    serializar."""
    if HACER_BACKUP and s3_key_exists(key):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre = key.rsplit("/", 1)[-1].rsplit(".", 1)[0]
        backup_key = f"{S3_BACKUP_PREFIX}/{nombre}_{ts}.xlsx"
        s3.copy_object(Bucket=S3_BUCKET, Key=backup_key, CopySource={"Bucket": S3_BUCKET, "Key": key})
        print(f"      Backup previo: s3://{S3_BUCKET}/{backup_key}")

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl", datetime_format=FORMATO_FECHA) as w:
        df_cohorte.to_excel(w, sheet_name=HOJA_SALIDA_COHORTE, index=False)
        df_mes.to_excel(w, sheet_name=HOJA_SALIDA_MES, index=False)
    data = buf.getvalue()

    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=data)
    print(f"      [OK] {etiqueta} -> s3://{S3_BUCKET}/{key}  "
          f"(cohorte {len(df_cohorte):,} filas · mes {len(df_mes):,} filas)")
    return data


# ---------------------------------------------------------------------------
# Cruce de programas
# ---------------------------------------------------------------------------
# Los tres archivos usan nomenclaturas distintas. El cruce se hace por clave
# normalizada; abajo sólo van los nombres que la normalización no resuelve.
#
# >>> PENDIENTE DE VALIDACIÓN <<<
# Deducidas comparando nombres, NO contra un catálogo oficial ni contra el
# Centro de Costo. Revisar sobre todo las marcadas con (!).

# Un solo mapa de alias para todo el pipeline: Common/homologacion.py (ALIAS_PROGRAMAS).
# Antes esta tabla vivía acá con 35 entradas y Matrículas Silver tenía otra con 1, y cada
# una apuntaba a una escritura distinta del mismo programa ("Especialización en gestión
# Psicosocial..." vs "Especialización en Gestión Psicosocial..."). Ahora los destinos son
# los nombres del catálogo oficial (Dim_Programas / Estandarizacion_Programas.xlsx).
MAPEO_PROGRAMAS: dict[str, str] = hom.ALIAS_PROGRAMAS
APLICAR_MAPEO = True


# ---------------------------------------------------------------------------
# Configuración: metas en grilla
# ---------------------------------------------------------------------------

@dataclass
class MetaConfig:
    nombre: str                       # nombre de la columna en la salida
    archivo: str
    hoja: str
    fila_cohortes: int
    fila_meses: int
    fila_primer_programa: int
    col_programas: int = 1
    fila_subbloque: Optional[int] = None      # fila REGIÓN / DIGITAL / TOTAL
    filtro_subbloque: Optional[str] = None    # cuál sub-bloque tomar
    marcador_inicio: Optional[str] = None     # el bloque arranca DESPUÉS de esta fila
    marcador_fin: Optional[str] = None        # el bloque termina ANTES de esta fila
    decimales: int = 0
    moneda: bool = False


METAS: list[MetaConfig] = [
    MetaConfig("Matrículas Digital", "./Metas/PROYECCION METAS 2026_SCALA_Formulado.xlsx",
               "METAS 2026 Dig+Reg", fila_cohortes=1, fila_meses=2,
               fila_primer_programa=6, col_programas=1,
               marcador_fin="TOTAL REGION"),
    MetaConfig("Matrículas Región", "./Metas/PROYECCION METAS 2026_SCALA_Formulado.xlsx",
               "METAS 2026 Dig+Reg", fila_cohortes=1, fila_meses=2,
               fila_primer_programa=6, col_programas=1,
               marcador_inicio="TOTAL REGION", marcador_fin="TOTAL REGION (GENERAL)"),
    MetaConfig("Ingresos Digital", "./Metas/META INGRESOS 2026.xlsx", "DIGITAL + REGIÓN",
               fila_cohortes=2, fila_subbloque=3, filtro_subbloque="DIGITAL",
               fila_meses=4, fila_primer_programa=5, col_programas=2,
               decimales=2, moneda=True),
    MetaConfig("Ingresos Región", "./Metas/META INGRESOS 2026.xlsx", "DIGITAL + REGIÓN",
               fila_cohortes=2, fila_subbloque=3, filtro_subbloque="REGION",
               fila_meses=4, fila_primer_programa=5, col_programas=2,
               decimales=2, moneda=True),
]


# ---------------------------------------------------------------------------
# Configuración: planeaciones (una hoja por período)
# ---------------------------------------------------------------------------

@dataclass
class PlaneacionConfig:
    archivo: str
    fila_header: int = 3
    fila_primer_programa: int = 4
    col_programas: int = 1
    excluir: str = "PLANEACION DE MEDIOS"     # hojas a ignorar (normalizado)
    # nombre de salida -> (letra de columna, decimales, es_moneda)
    columnas: dict[str, tuple[str, int, bool]] = field(default_factory=dict)
    # Columnas que una hoja "de verdad" tiene que traer con dato. Si TODAS
    # vienen vacías o en cero, la hoja es una plantilla en blanco y se
    # descarta frente a sus hermanas del mismo período (ver elegir_hojas).
    requeridas: tuple[str, ...] = ("Leads Total",)


PLANEACIONES = PlaneacionConfig(
    archivo="./Metas/Planeaciones Mensuales 2026.xlsx",
    columnas={
        # --- Leads (el origen los llama 'New Leads Plan de Medios' y canales) ---
        # 2 decimales: redondear a entero pierde precisión al sumar 39 programas
        "Leads Total":            ("H", 2, False),
        "Leads Facebook":         ("I", 2, False),
        "Leads Google":           ("J", 2, False),
        "Leads Linkedin":         ("K", 2, False),
        "Leads Programatica":     ("L", 2, False),   # origen: 'Ultima Hora COL'
        "Leads TikTok":           ("M", 2, False),
        "Leads Clever":           ("N", 2, False),
        "Leads ATL":              ("O", 2, False),
        "Leads Org. RRSS":        ("P", 2, False),
        "Leads Org. Inbound":     ("Q", 2, False),
        "Leads Org. Web":         ("R", 2, False),   # origen: 'Org. Página Web'
        "Leads Referidos total":  ("S", 2, False),
        "Leads Referidos Pauta":  ("T", 2, False),
        "Leads Referidos Org.":   ("U", 2, False),
        # --- CPL proyectado (COP) ---
        "CPL Facebook":           ("X",  0, True),
        "CPL Google":             ("Y",  0, True),
        "CPL Linkedin":           ("Z",  0, True),
        "CPL Programatica":       ("AA", 0, True),
        "CPL TikTok":             ("AB", 0, True),
        "CPL Clever":             ("AC", 0, True),
        "CPL Referidos":          ("AD", 0, True),
        # "CPL ATL":              -> no existe en el origen
        # --- Inversión mensual (COP) ---
        "Inversión Facebook":     ("AG", 0, True),
        "Inversión Google":       ("AH", 0, True),
        "Inversión Linkedin":     ("AI", 0, True),
        "Inversión Programatica": ("AJ", 0, True),
        "Inversión TikTok":       ("AK", 0, True),
        "Inversión Clever":       ("AL", 0, True),
        "Inversión Referidos":    ("AM", 0, True),
        # "Inversión ATL":        -> no existe en el origen
        "Inversión Total":        ("AN", 0, True),   # origen: 'Mensual/Prog.'
    },
)


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------

def normalizar(texto) -> str:
    """Mayúsculas, sin tildes, sin espacios duplicados."""
    if texto is None:
        return ""
    s = unicodedata.normalize("NFKD", str(texto).strip())
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", s).upper()


# Clave de cruce de programas: la MISMA que usan Contact Details Silver y Matrículas Silver
# (Common/homologacion.py). La versión anterior de este archivo NO quitaba "de/en/la/..." ni
# expandía "Esp."/"Mtr.", así que el mismo programa generaba una clave distinta acá que en
# el resto del pipeline y terminaba escrito distinto en cada tabla.
clave_programa = hom.clave_programa_txt


def es_fila_encabezado(nombre) -> bool:
    return PALABRA_ENCABEZADO in normalizar(nombre)


def a_numero(valor):
    if valor is None or valor == "" or isinstance(valor, bool):
        return None
    if isinstance(valor, (int, float)):
        return float(valor)
    try:
        return float(str(valor).strip().replace(".", "").replace(",", "."))
    except ValueError:
        return None


def indice_mes(texto) -> Optional[int]:
    n = normalizar(texto)
    return ORDEN_MES[n] if n in ORDEN_MES else MESES_LARGOS.get(n)


def parse_cohorte(nombre: str) -> Optional[tuple[int, int]]:
    """'ENE_26' -> (2026, 0); 'ENERO' -> (ANIO_COHORTE_DEFECTO, 0)."""
    m = re.match(r"^\s*([A-Za-zÁÉÍÓÚÑáéíóúñ]+)[_\-\s]*(\d{2,4})?\s*$", str(nombre).strip())
    if not m:
        return None
    idx = indice_mes(m.group(1))
    if idx is None:
        return None
    if m.group(2) is None:
        return ANIO_COHORTE_DEFECTO, idx
    anio = int(m.group(2))
    return (2000 + anio if anio < 100 else anio), idx


def etiqueta_cohorte(fecha: date) -> str:
    return f"{MESES_VALIDOS[fecha.month - 1]}_{fecha.year % 100:02d}"


# --- Catálogo de programas: nombre canónico único por clave ------------------
# La escritura canónica sale del catálogo OFICIAL (Dim_Programas, hoja E_Programas, más los
# alias de Dim_Programas_Matriculas y de ALIAS_PROGRAMAS) -- el mismo que usan las dos etapas
# de Silver. Antes el canónico era "el primer nombre que apareciera en los Excel de metas",
# así que metas_canal.parquet quedaba con una escritura propia ("MaestrÍa en Marketing
# Digital") que no cruzaba con las demás tablas en Power BI.

CATALOGO: dict[str, str] = {}   # clave -> nombre canónico ya usado (para el conteo final)
_MAPEO_CLAVE = {clave_programa(k): v for k, v in MAPEO_PROGRAMAS.items()}
_CATALOGO_OFICIAL: dict[str, str] | None = None   # clave -> nombre oficial (lazy)
_SIN_CATALOGO: dict[str, int] = {}                # programas que no cruzan, para avisar


def catalogo_oficial() -> dict[str, str]:
    """clave normalizada -> escritura oficial del programa. Se carga una sola vez."""
    global _CATALOGO_OFICIAL
    if _CATALOGO_OFICIAL is None:
        try:
            _CATALOGO_OFICIAL = hom.mapa_programas(s3=s3)
        except Exception as e:
            print(f"  [aviso] no se pudo cargar el catálogo oficial de programas ({e}); "
                  f"se usan los nombres tal como vienen en los Excel de metas")
            _CATALOGO_OFICIAL = {}
    return _CATALOGO_OFICIAL


def canonizar(nombre: str) -> str:
    """Nombre de programa -> escritura oficial del catálogo. Si no cruza, se deja tal cual
    (no se inventa un nombre) y se anota para avisarlo al final."""
    crudo = str(nombre).strip()
    k = clave_programa(crudo)
    oficial = catalogo_oficial().get(k)
    if oficial is not None:
        return CATALOGO.setdefault(k, oficial)
    # el catálogo ya trae los alias, pero si no se pudo cargar queda este respaldo
    destino = _MAPEO_CLAVE.get(k, crudo) if APLICAR_MAPEO else crudo
    k_destino = clave_programa(destino)
    oficial = catalogo_oficial().get(k_destino)
    if oficial is not None:
        return CATALOGO.setdefault(k_destino, oficial)
    if crudo:
        _SIN_CATALOGO[crudo] = _SIN_CATALOGO.get(crudo, 0) + 1
    return CATALOGO.setdefault(k_destino, destino)


def avisar_programas_sin_catalogo() -> None:
    if not _SIN_CATALOGO:
        return
    print(f"  ! {len(_SIN_CATALOGO)} programa(s) de los Excel de metas NO están en el catálogo "
          f"oficial (quedaron con el nombre crudo, revisar):")
    for nombre, n in sorted(_SIN_CATALOGO.items(), key=lambda kv: -kv[1]):
        print(f"      {nombre!r:<55} ({n} ocurrencia(s))")


# ---------------------------------------------------------------------------
# Motor 1: grilla
# ---------------------------------------------------------------------------

@dataclass
class Bloque:
    cohorte: str
    col_ini: int
    col_fin: int
    fecha: Optional[date] = None
    etiqueta: str = ""
    col_total: Optional[int] = None
    meses: list[tuple[int, int]] = field(default_factory=list)
    fechas_mes: dict[int, date] = field(default_factory=dict)


def anclas_de_fila(ws, fila, col_ini, col_fin, excluir=()) -> list[tuple[int, str]]:
    """Celdas no vacías de una fila. En celdas combinadas openpyxl deja el valor
    sólo en el ancla superior izquierda, que es justo el inicio de cada bloque."""
    salida = []
    for c in range(col_ini, col_fin + 1):
        v = ws.cell(fila, c).value
        if v is None or str(v).strip() == "" or normalizar(v) in excluir:
            continue
        salida.append((c, str(v).strip()))
    return salida


def asignar_fechas(bloque: Bloque) -> None:
    ref = parse_cohorte(bloque.cohorte)
    if ref is None:
        return
    anio_ref, idx_ref = ref
    bloque.fecha = date(anio_ref, idx_ref + 1, 1)
    bloque.etiqueta = etiqueta_cohorte(bloque.fecha)
    for idx, col in bloque.meses:
        bloque.fechas_mes[col] = date(anio_ref - 1 if idx > idx_ref else anio_ref,
                                      idx + 1, 1)


def dividir_bloque(ws, cfg, cohorte, col_ini, col_fin) -> Bloque:
    """Columnas de mes + primera columna que no es mes = total del cohorte."""
    b = Bloque(cohorte=cohorte, col_ini=col_ini, col_fin=col_fin)
    for c in range(col_ini, col_fin + 1):
        enc = ws.cell(cfg.fila_meses, c).value
        if enc is None or str(enc).strip() == "":
            continue
        idx = indice_mes(enc)
        if idx is not None:
            b.meses.append((idx, c))
        else:
            b.col_total = c          # INICIO / 'T ENERO' / 'TOTAL CH'
            break
    if b.col_total:
        b.col_fin = b.col_total
    asignar_fechas(b)
    return b


def leer_bloques(ws, cfg: MetaConfig) -> list[Bloque]:
    cohortes = anclas_de_fila(ws, cfg.fila_cohortes, 1, ws.max_column,
                              excluir=("COHORTE", "PROGRAMA"))
    bloques = []
    for i, (col, nombre) in enumerate(cohortes):
        fin = cohortes[i + 1][0] - 1 if i + 1 < len(cohortes) else ws.max_column
        if cfg.fila_subbloque is None:
            bloques.append(dividir_bloque(ws, cfg, nombre, col, fin))
            continue
        subs = anclas_de_fila(ws, cfg.fila_subbloque, col, fin)
        objetivo = normalizar(cfg.filtro_subbloque)
        for j, (sc, sn) in enumerate(subs):
            if normalizar(sn) != objetivo:
                continue
            sfin = subs[j + 1][0] - 1 if j + 1 < len(subs) else fin
            bloques.append(dividir_bloque(ws, cfg, nombre, sc, sfin))
    return [b for b in bloques if b.fecha is not None]


def filas_de_programas(ws, cfg: MetaConfig) -> list[tuple[int, str]]:
    ini = normalizar(cfg.marcador_inicio) if cfg.marcador_inicio else None
    fin = normalizar(cfg.marcador_fin) if cfg.marcador_fin else None
    activo, filas, vacias = ini is None, [], 0
    for r in range(cfg.fila_primer_programa, ws.max_row + 1):
        crudo = ws.cell(r, cfg.col_programas).value
        nombre = str(crudo).strip() if crudo is not None else ""
        norm = normalizar(nombre)
        if not activo:
            if norm == ini:
                activo = True
            continue
        if fin is not None and norm == fin:
            break
        if norm == "":
            vacias += 1
            if fin is None and vacias >= 3:
                break
            continue
        vacias = 0
        if not es_fila_encabezado(nombre):
            filas.append((r, nombre))
    return filas


def extraer_grilla(wb, cfg: MetaConfig):
    ws = wb[cfg.hoja]
    bloques = leer_bloques(ws, cfg)
    programas = filas_de_programas(ws, cfg)
    if not programas:
        raise ValueError(f"[{cfg.nombre}] sin filas de programa.")
    red = (lambda x: round(x, cfg.decimales)) if cfg.decimales else round

    filas_c = []
    for b in bloques:
        if b.col_total is None:
            continue
        if FILTRO_ANIO is not None and b.fecha.year != FILTRO_ANIO:
            continue
        vals = {canonizar(p): a_numero(ws.cell(r, b.col_total).value)
                for r, p in programas}
        if all(v is None for v in vals.values()):
            print(f"  - cohorte {b.etiqueta} vacío "
                  f"({get_column_letter(b.col_total)}) -> se descarta")
            continue
        for prog, v in vals.items():
            filas_c.append({COL_FECHA: b.fecha, COL_COHORTE: b.etiqueta,
                            COL_PROGRAMA: prog, cfg.nombre: red(v or 0.0)})

    cols_fecha: dict[date, list[int]] = {}
    for b in bloques:
        for idx, col in b.meses:
            f = b.fechas_mes.get(col)
            if f is None or (FILTRO_ANIO is not None and f.year != FILTRO_ANIO):
                continue
            if all(a_numero(ws.cell(r, col).value) is None for r, _ in programas):
                print(f"  - columna {get_column_letter(col)} "
                      f"({MESES_VALIDOS[idx]}, {b.etiqueta}) vacía -> se descarta")
                continue
            cols_fecha.setdefault(f, []).append(col)

    filas_m = []
    for f in sorted(cols_fecha):
        for r, prog in programas:
            total = sum(a_numero(ws.cell(r, c).value) or 0.0 for c in cols_fecha[f])
            filas_m.append({COL_FECHA: f, COL_PROGRAMA: canonizar(prog),
                            cfg.nombre: red(total)})

    dfc = pd.DataFrame(filas_c).groupby([COL_FECHA, COL_COHORTE, COL_PROGRAMA],
                                        as_index=False).sum()
    dfm = pd.DataFrame(filas_m).groupby([COL_FECHA, COL_PROGRAMA],
                                        as_index=False).sum()
    print(f"  programas={len(programas)} cohortes={dfc[COL_COHORTE].nunique()} "
          f"fechas={dfm[COL_FECHA].nunique()} "
          f"total_cohorte={dfc[cfg.nombre].sum():,.0f} "
          f"total_mes={dfm[cfg.nombre].sum():,.0f}")
    return dfc, dfm, [canonizar(p) for _, p in programas]


# ---------------------------------------------------------------------------
# Motor 2: planeaciones (una hoja por período)
# ---------------------------------------------------------------------------

RE_MES = re.compile(r"\b(ENE|FEB|MAR|ABR|MAYO|MAY|JUN|JUL|AGO|SEP|OCT|NOV|DIC)")
RE_DIAS = re.compile(r"\((\d+)")
# Año de 4 dígitos con prefijo 20. NO un \d{2,4} suelto: los nombres traen
# 'CH NOV SN4P 2026' y engancharía el '4' de SN4P.
RE_ANIO = re.compile(r"\b(20\d{2})\b")


def clasificar_hoja(titulo: str) -> Optional[tuple[str, int, int, Optional[int]]]:
    """-> (tipo 'CH'|'MES', anio, indice_mes 0-based, dias) o None si se ignora.

    EL AÑO SALE DEL NOMBRE DE LA HOJA
    ---------------------------------
    Antes esta función no devolvía año y extraer_planeaciones() armaba la fecha
    con ANIO_COHORTE_DEFECTO fijo. Resultado: 'Planeación CAC CH ENE 2027'
    terminaba en el cohorte 2026-01-01 -- o sea que la planeación de enero 2027
    se publicaba como si fuera la de enero 2026, y 2027 no aparecía en ninguna
    salida. Encontrado el 3-nov-2026.

    Peor: la llave de elegir_hojas() era (tipo, mes), así que 'CH ENE 2026' y
    'CH ENE 2027' COLISIONABAN y una le ganaba el desempate a la otra. Ahora la
    llave lleva el año.

    Se exige el año de 4 dígitos con el prefijo 20: los nombres traen cosas como
    'CH NOV SN4P 2026', donde un \\d{2,4} suelto engancharía el '4' de SN4P.

    Excel corta los nombres de hoja en 31 caracteres, y eso puede comerse el
    año ('Planeación CAC MES Sep SN4P 2026' -> '...SN4P 202'). En ese caso se
    cae a ANIO_COHORTE_DEFECTO y SE AVISA, porque es la vía por la que un
    período de otro año se disfraza del año por defecto."""
    n = normalizar(titulo)
    tipo = "CH" if re.search(r"\bCH\s*[A-Z]{0,3}", n) else "MES"
    m = RE_MES.search(n if tipo == "MES" else n[n.index("CH"):])
    if m is None:
        m = RE_MES.search(n)
    if m is None:
        return None
    idx = indice_mes(m.group(1))
    if idx is None:
        return None

    a = RE_ANIO.search(n)
    if a:
        anio = int(a.group(1))
    else:
        anio = ANIO_COHORTE_DEFECTO
        print(f"  ! hoja '{titulo}': no pude leer el año del nombre "
              f"(¿lo cortó el límite de 31 caracteres de Excel?); "
              f"se asume {anio}", file=sys.stderr)

    d = RE_DIAS.search(n)
    return tipo, anio, idx, int(d.group(1)) if d else None


def hoja_es_plantilla(ws, cfg: PlaneacionConfig) -> bool:
    """True si la hoja no trae NI UN valor en las columnas de cfg.requeridas
    (plantilla en blanco). Pasó con octubre 2026: el libro tenía una
    'Planeación CAC MES Oct 2026' con solo los CPL llenos y las columnas de
    leads e inversión por canal vacías, y al ser la primera hoja del libro le
    ganaba el desempate a 'Planeación CAC MES Octubre 2026', que sí traía todo.
    Resultado: octubre quedaba con leads e inversión en cero."""
    if not cfg.requeridas:
        return False
    cols = [column_index_from_string(cfg.columnas[n][0])
            for n in cfg.requeridas if n in cfg.columnas]
    if not cols:
        return False
    r = cfg.fila_primer_programa
    while r <= ws.max_row:
        crudo = ws.cell(r, cfg.col_programas).value
        nombre = str(crudo).strip() if crudo is not None else ""
        if nombre == "":
            break
        if not es_fila_encabezado(nombre):
            for ci in cols:
                if a_numero(ws.cell(r, ci).value):
                    return False
        r += 1
    return True


def elegir_hojas(wb, cfg: PlaneacionConfig) -> dict[tuple[str, int, int], str]:
    """Prioridad ante duplicados: primero se botan las hojas plantilla (sin
    dato en cfg.requeridas) siempre que quede alguna hermana con datos;
    de las que sobreviven, la hoja SIN días en el nombre, y si no hay
    ninguna, la que declare más días.

    La llave es (tipo, anio, mes): con (tipo, mes) 'CH ENE 2026' y
    'CH ENE 2027' colisionaban y una desaparecía en silencio."""
    candidatas: dict[tuple[str, int, int], list[tuple[str, Optional[int]]]] = {}
    for t in wb.sheetnames:
        if cfg.excluir in normalizar(t):
            continue
        info = clasificar_hoja(t)
        if info is None:
            print(f"  ! hoja '{t}' no clasificable -> se ignora")
            continue
        tipo, anio, idx, dias = info
        candidatas.setdefault((tipo, anio, idx), []).append((t, dias))

    elegidas = {}
    for llave, opciones in sorted(candidatas.items()):
        etiqueta = f"{llave[0]} {MESES_VALIDOS[llave[2]]}_{llave[1] % 100:02d}"
        if len(opciones) > 1:
            vacia = {t: hoja_es_plantilla(wb[t], cfg) for t, _ in opciones}
            con_datos = [(t, d) for t, d in opciones if not vacia[t]]
            plantillas = [t for t, _ in opciones if vacia[t]]
            if con_datos and plantillas:
                print(f"  ! {etiqueta}: {len(plantillas)} hoja(s) plantilla (sin "
                      f"{'/'.join(cfg.requeridas)}) {plantillas} -> se descartan")
                opciones = con_datos
            elif not con_datos:
                print(f"  ! {etiqueta}: TODAS las hojas vienen sin "
                      f"{'/'.join(cfg.requeridas)}; se desempata igual", file=sys.stderr)
        sin_dias = [t for t, d in opciones if d is None]
        if sin_dias:
            elegida = sin_dias[0]
            motivo = "sin días"
            if len(sin_dias) > 1:
                print(f"  ! {etiqueta}: "
                      f"{len(sin_dias)} hojas sin días {sin_dias} -> se toma la 1ª")
        else:
            elegida, dias = max(opciones, key=lambda x: x[1])
            motivo = f"{dias} días (máximo)"
        if len(opciones) > 1:
            descartadas = [t for t, _ in opciones if t != elegida]
            print(f"  {etiqueta}: '{elegida}' ({motivo}); "
                  f"descartadas {descartadas}")
        elegidas[llave] = elegida
    return elegidas


def extraer_planeaciones(cfg: PlaneacionConfig):
    wb = load_workbook(cfg.archivo, data_only=True)
    elegidas = elegir_hojas(wb, cfg)
    indices = {n: column_index_from_string(l) for n, (l, _, _) in cfg.columnas.items()}

    filas_c, filas_m, orden = [], [], []
    for (tipo, anio, idx), titulo in sorted(elegidas.items()):
        ws = wb[titulo]
        # El año sale del nombre de la hoja (ver clasificar_hoja). Antes era
        # ANIO_COHORTE_DEFECTO fijo y la planeación de ENE 2027 se publicaba
        # como ENE 2026.
        fecha = date(anio, idx + 1, 1)
        if FILTRO_ANIO is not None and fecha.year != FILTRO_ANIO:
            continue
        r = cfg.fila_primer_programa
        n = 0
        while r <= ws.max_row:
            crudo = ws.cell(r, cfg.col_programas).value
            nombre = str(crudo).strip() if crudo is not None else ""
            if nombre == "":
                break
            if not es_fila_encabezado(nombre):
                prog = canonizar(nombre)
                if prog not in orden:
                    orden.append(prog)
                fila = {COL_FECHA: fecha, COL_PROGRAMA: prog}
                for salida, (_, dec, _m) in cfg.columnas.items():
                    v = a_numero(ws.cell(r, indices[salida]).value) or 0.0
                    fila[salida] = round(v, dec) if dec else round(v)
                if tipo == "CH":
                    fila[COL_COHORTE] = etiqueta_cohorte(fecha)
                    filas_c.append(fila)
                else:
                    filas_m.append(fila)
                n += 1
            r += 1
        print(f"  {tipo} {etiqueta_cohorte(fecha)}: '{titulo}' -> {n} programas")

    dfc = pd.DataFrame(filas_c)
    dfm = pd.DataFrame(filas_m)
    if not dfc.empty:
        dfc = dfc.groupby([COL_FECHA, COL_COHORTE, COL_PROGRAMA], as_index=False).sum()
    if not dfm.empty:
        dfm = dfm.groupby([COL_FECHA, COL_PROGRAMA], as_index=False).sum()
    return dfc, dfm, orden


# ---------------------------------------------------------------------------
# Unión y escritura
# ---------------------------------------------------------------------------

def ordenar_y_rellenar(df: pd.DataFrame, orden_programas, columnas) -> pd.DataFrame:
    """Completa columnas faltantes con 0, y ordena por Fecha + rango de
    programa (según `orden_programas`, programas no vistos van al final)."""
    df = df.copy()
    faltan = [c for c in columnas if c not in df.columns]
    for c in faltan:
        df[c] = 0
    df[columnas] = df[columnas].fillna(0)
    rank = {p: i for i, p in enumerate(orden_programas)}
    df["_r"] = df[COL_PROGRAMA].map(rank).fillna(len(rank))
    df = df.sort_values([COL_FECHA, "_r", COL_PROGRAMA]).drop(columns="_r")
    return df.reset_index(drop=True)


def _solo_faltantes(candidato: pd.DataFrame, ya_presente: pd.DataFrame, llave: list[str]) -> pd.DataFrame:
    """Filas de `candidato` cuya llave NO está en `ya_presente` (anti-join).
    Usado para que el histórico rellene huecos sin duplicar filas que ya
    trae la grilla viva para la misma (Fecha, Programa)."""
    if candidato.empty or ya_presente.empty:
        return candidato
    marcado = candidato.merge(ya_presente[llave].drop_duplicates(), on=llave,
                              how="left", indicator=True)
    return marcado[marcado["_merge"] == "left_only"].drop(columns="_merge")


def _rellenar_con_historico(vivo: pd.DataFrame, hist: pd.DataFrame, llave: list[str],
                            columnas: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Une histórico y grilla viva al nivel de CELDA, no de fila.

    Por qué no basta el anti-join por llave
    ---------------------------------------
    La grilla 2026 arrastra los meses de cola del año anterior (oct/nov/dic
    2025, que son el arranque de ventas de la cohorte ENE-26) y arma la rejilla
    completa de programas para ellos. Con el anti-join por (Fecha, Programa),
    esas llaves existían en el lado vivo y la fila del histórico se descartaba
    ENTERA -- pero el lado vivo solo trae Matrículas e Ingresos para esa cola:
    Leads, CPL, Inversión y CR venían en 0. Resultado: se perdían las metas de
    leads/inversión de oct-dic 2025 que el histórico de Growth sí tiene (~690
    celdas, 196 mil leads y $5.797 millones de inversión).

    Ahora: las llaves que NO están en el vivo se devuelven para concatenarse
    igual que antes, y en las que SÍ están se cruza celda por celda con el
    histórico ganando, y el dato vivo sobreviviendo solo donde el histórico
    viene vacío.

    Por qué gana el histórico y no el dato vivo
    -------------------------------------------
    Es la misma regla del corte incremental: antes del corte manda el
    histórico de Growth. Para estos meses de cola el valor que trae la
    grilla viva NO es la meta del mes, es solo el aporte de la cohorte 2026 que
    arranca ventas ahí -- en oct-2025 la grilla pone 6 matrículas para Gerencia
    de Proyectos (lo que ese programa espera cerrar de la cohorte ENE-26)
    mientras el histórico pone 297,9, que es la meta del mes completo
    (incluye la cohorte NOV-25). Dejar ganar al dato vivo hundía la meta de
    matrículas de oct-2025 de 1.610 a 268,31.

    Al revés sí funciona: donde el histórico no tiene nada (p.ej. Ingresos
    Digital, que Growth no abre para esos meses) queda el valor vivo.

    El 0 cuenta como vacío a propósito: así es como las dos fuentes escriben
    "no hay meta" (ordenar_y_rellenar() hace fillna(0) sobre toda la grilla),
    no hay forma de distinguirlo de un cero legítimo.

    No puede tocar el período en curso ni los siguientes:
    cargar_historico_cohorte/mes filtran el histórico a ANTES del corte, así
    que de ahí en adelante no hay nada del histórico que pueda imponerse y
    manda la grilla viva.

    Devuelve (vivo ya rellenado, filas del histórico que faltan por agregar).
    """
    if hist.empty or vivo.empty:
        return vivo, hist

    nuevas = _solo_faltantes(hist, vivo, llave)

    # Con llaves repetidas en el vivo el reindex no es 1 a 1: se deja el
    # comportamiento viejo (solo anti-join) en vez de arriesgar un cruce malo.
    if vivo.duplicated(subset=llave).any():
        print(f"   AVISO: el lado vivo trae {llave} duplicadas; no se rellena por celda")
        return vivo, nuevas

    solapan = hist.drop_duplicates(subset=llave).merge(
        vivo[llave].drop_duplicates(), on=llave, how="inner"
    )
    if solapan.empty:
        return vivo, nuevas

    cols = [c for c in columnas if c in vivo.columns and c in solapan.columns]
    vivo = vivo.set_index(llave)
    del_hist = solapan.set_index(llave).reindex(vivo.index)

    rellenadas = 0
    for c in cols:
        actual = pd.to_numeric(vivo[c], errors="coerce")
        candidato = pd.to_numeric(del_hist[c], errors="coerce")
        # el histórico manda donde tiene dato; el vivo sobrevive donde no
        manda_hist = candidato.notna() & (candidato != 0)
        cambia = manda_hist & ((actual.isna()) | (actual != candidato))
        if cambia.any():
            vivo[c] = actual.where(~manda_hist, candidato)
            rellenadas += int(cambia.sum())

    if rellenadas:
        # los períodos salen de las llaves que REALMENTE se solapan, no del
        # reindex (que arrastra todas las fechas del lado vivo y hacía parecer
        # que se tocaba 2026)
        periodos = sorted({str(f)[:7] for f in solapan[COL_FECHA].dropna().unique()})
        print(f"   histórico impuso {rellenadas:,} celdas sobre el lado vivo "
              f"en {len(solapan):,} llaves solapadas ({', '.join(periodos)})")

    return vivo.reset_index(), nuevas


def agregar_conversion(df: pd.DataFrame) -> pd.DataFrame:
    """CR -- % de leads que se convirtieron en matrícula (Matrículas Digital /
    Leads Total). Es la columna "CR" que metas.py (construir_cohorte /
    leer_metas_mes) busca como Meta de Conversión. Se calcula acá, pareja para
    TODO el histórico + la grilla 2026 -- el Historico Metas.xlsx viejo traía
    un "CR" propio, pero no hay garantía de que usara esta misma fórmula, así
    que no se hereda: se recalcula con el mismo criterio para toda la tabla."""
    df = df.copy()
    leads = pd.to_numeric(df["Leads Total"], errors="coerce")
    matriculas = pd.to_numeric(df["Matrículas Digital"], errors="coerce")
    df["CR"] = (matriculas / leads).where(leads > 0)
    return df


def unir(dfs, llaves, orden_programas, columnas) -> pd.DataFrame:
    dfs = [d for d in dfs if not d.empty]
    out = dfs[0]
    for df in dfs[1:]:
        out = out.merge(df, on=llaves, how="outer")
    out = ordenar_y_rellenar(out, orden_programas, columnas)
    return out[llaves + columnas]


def cargar_historico(ruta: str, hoja: str, columnas: list[str], corte: date,
                     col_fecha_origen: str = COL_FECHA) -> pd.DataFrame:
    """Historico Metas.xlsx (una hoja, grano Cohorte o Mes) -> mismo esquema
    de columnas que la unión de Excel vivos, filtrado a ANTES de `corte`.
    Programas pasan por canonizar() para cruzar con el mismo catálogo que usan
    METAS/PLANEACIONES."""
    p = Path(ruta)
    if not p.exists():
        print(f"  [aviso] no existe histórico ({p}); no se agrega nada anterior "
              f"a {corte:%Y-%m}")
        return pd.DataFrame(columns=[COL_FECHA, COL_PROGRAMA] + columnas)

    df = pd.read_excel(p, sheet_name=hoja)
    df = df.rename(columns=lambda c: str(c).replace("\xa0", " ").strip())
    if col_fecha_origen != COL_FECHA:
        df = df.rename(columns={col_fecha_origen: COL_FECHA})

    df[COL_FECHA] = pd.to_datetime(df[COL_FECHA], errors="coerce")
    df = df[df[COL_FECHA].notna() & (df[COL_FECHA] < pd.Timestamp(corte))].copy()
    df[COL_FECHA] = df[COL_FECHA].dt.date
    df[COL_PROGRAMA] = df[COL_PROGRAMA].map(canonizar)

    for c in columnas:
        if c not in df.columns:
            df[c] = 0.0
    df[columnas] = df[columnas].apply(pd.to_numeric, errors="coerce").fillna(0.0)

    return (df[[COL_FECHA, COL_PROGRAMA] + columnas]
              .groupby([COL_FECHA, COL_PROGRAMA], as_index=False).sum())


def cargar_historico_mes(ruta: str, hoja: str, columnas: list[str],
                         corte: date) -> pd.DataFrame:
    return cargar_historico(ruta, hoja, columnas, corte, col_fecha_origen=COL_FECHA)


def cargar_historico_cohorte(ruta: str, hoja: str, columnas: list[str],
                             corte: date) -> pd.DataFrame:
    dfm = cargar_historico(ruta, hoja, columnas, corte,
                           col_fecha_origen=COL_HISTORICO_FECHA_COHORTE)
    if INCLUIR_NOMBRE_COHORTE and not dfm.empty:
        dfm.insert(1, COL_COHORTE, dfm[COL_FECHA].map(etiqueta_cohorte))
    return dfm


def dar_formato(ruta: Path, monedas: set[str], porcentajes: set[str] = frozenset()) -> None:
    wb = load_workbook(ruta)
    for ws in wb.worksheets:
        enc = {c.column_letter: str(c.value or "") for c in ws[1]}
        for c in ws[1]:
            c.font = Font(name="Arial", bold=True)
            c.alignment = Alignment(horizontal="center", vertical="center",
                                    wrap_text=True)
        for col in ws.columns:
            letra = col[0].column_letter
            es_moneda = enc.get(letra) in monedas
            es_pct = enc.get(letra) in porcentajes
            largos = [min(len(enc.get(letra, "")), 18)] + \
                     [len(f"{c.value:,.0f}") if isinstance(c.value, (int, float))
                      else len(str(c.value)) for c in col[1:] if c.value is not None]
            ws.column_dimensions[letra].width = min(max(max(largos) + 3, 12), 55)
            for c in col[1:]:
                c.font = Font(name="Arial")
                if isinstance(c.value, (date, pd.Timestamp)):
                    c.number_format = FORMATO_FECHA
                    c.alignment = Alignment(horizontal="center")
                elif isinstance(c.value, (int, float)):
                    if es_pct:
                        c.number_format = "0.0%"
                    else:
                        c.number_format = "$ #,##0" if es_moneda else "#,##0"
                    c.alignment = Alignment(horizontal="right" if (es_moneda or es_pct) else "center")
        ws.freeze_panes = "D2" if ws.max_column > 6 else "A2"
        ws.auto_filter.ref = ws.dimensions
        ws.row_dimensions[1].height = 30
    wb.save(ruta)


def _exigir_escribible(ruta: str) -> None:
    """Falla ANTES de calcular si el Excel de salida está bloqueado.

    Si alguien lo tiene abierto en Excel, pandas revienta con PermissionError
    recién al escribir -- o sea después de bajar los insumos, leer las 42 hojas
    de planeaciones y armar el consolidado. Tres minutos de trabajo tirados por
    algo que se detecta en el segundo 0. Pasó el 3-nov-2026."""
    p = Path(ruta)
    if not p.exists():
        return
    try:
        with open(p, "r+b"):
            pass
    except PermissionError:
        raise SystemExit(
            f"\n  ERROR: '{p}' está bloqueado (¿abierto en Excel?).\n"
            f"  Cerralo y volvé a correr: el script escribe ahí antes de subir a S3."
        )


def main() -> None:
    _exigir_escribible(ARCHIVO_SALIDA)
    if USAR_S3_LANDING and not aplicar_insumos_de_s3():
        raise SystemExit(1)

    cohortes, meses, orden = [], [], []
    cache: dict[str, object] = {}

    for cfg in METAS:
        if cfg.archivo not in cache:
            cache[cfg.archivo] = load_workbook(cfg.archivo, data_only=True)
        print(f"\n[{cfg.nombre}] {cfg.archivo} :: '{cfg.hoja}'")
        dfc, dfm, o = extraer_grilla(cache[cfg.archivo], cfg)
        cohortes.append(dfc); meses.append(dfm)
        orden += [p for p in o if p not in orden]

    print(f"\n[Planeaciones] {PLANEACIONES.archivo}")
    dfc, dfm, o = extraer_planeaciones(PLANEACIONES)
    cohortes.append(dfc); meses.append(dfm)
    orden += [p for p in o if p not in orden]

    columnas = [c.nombre for c in METAS] + list(PLANEACIONES.columnas)
    llaves_c = [COL_FECHA, COL_COHORTE, COL_PROGRAMA] if INCLUIR_NOMBRE_COHORTE \
        else [COL_FECHA, COL_PROGRAMA]
    if not INCLUIR_NOMBRE_COHORTE:
        cohortes = [d.drop(columns=COL_COHORTE, errors="ignore") for d in cohortes]

    df_cohorte = unir(cohortes, llaves_c, orden, columnas)
    df_mes = unir(meses, [COL_FECHA, COL_PROGRAMA], orden, columnas)

    # --- corte incremental ------------------------------------------------
    corte_m = _corte_de_entorno("METAS_CORTE_MES", corte_mes_actual())
    corte_c = _corte_de_entorno("METAS_CORTE_COHORTE", corte_cohorte_actual())
    print(f"\n[Incremental] se regenera desde los Excel vivos el período actual "
          f"y los siguientes; lo anterior sale del Histórico.")
    print(f"   corte mes     : {corte_m:%Y-%m}  (mes en curso)")
    print(f"   corte cohorte : {corte_c:%Y-%m}  (cohorte en curso)")

    # El lado vivo NO se recorta.
    #
    # Mi primera versión de esto lo recortaba a >= corte, y fue un error: para
    # los períodos anteriores al corte el Histórico pasaba a ser la ÚNICA
    # fuente, incluso donde no tiene nada. El Histórico de Growth trae
    # oct/nov/dic-2026 con las 39 filas pero todos los valores en CERO (solo
    # está poblado hasta septiembre), así que octubre-2026 quedó sin metas:
    # 0 leads, 0 inversión, 0 matrículas, cuando la planeación viva sí las
    # tiene. Lo reportó Caro el 3-nov-2026.
    #
    # La precedencia la resuelve _rellenar_con_historico() celda por celda:
    # antes del corte gana el Histórico DONDE TIENE DATO, y el valor vivo
    # sobrevive donde el Histórico viene vacío (y el 0 cuenta como vacío).
    # Eso da las dos propiedades a la vez: un período cerrado no se mueve si
    # alguien edita una hoja vieja, y ningún período queda en blanco.
    print(f"   vivo cohorte  : {len(df_cohorte):,} filas · vivo mes: {len(df_mes):,} filas")
    print(f"   (la precedencia va celda por celda en _rellenar_con_historico)")

    print(f"\n[Histórico] {RUTA_HISTORICO}")
    hist_cohorte = cargar_historico_cohorte(RUTA_HISTORICO, HOJA_HISTORICO_COHORTE,
                                            columnas, corte_c)
    hist_mes = cargar_historico_mes(RUTA_HISTORICO, HOJA_HISTORICO_MES,
                                    columnas, corte_m)
    if not hist_mes.empty:
        orden += [p for p in hist_mes[COL_PROGRAMA].unique().tolist() if p not in orden]
    if not INCLUIR_NOMBRE_COHORTE:
        hist_cohorte = hist_cohorte.drop(columns=COL_COHORTE, errors="ignore")

    # El histórico SOLO rellena huecos, pero hueco por CELDA, no por fila: los
    # meses de cola que ya trae la grilla 2026 (oct/nov/dic 2025, arrastrados
    # por la cohorte ENE_26) se quedan con el dato vivo donde lo tienen y caen
    # al histórico en las columnas que el vivo deja en 0 (Leads, CPL, Inversión,
    # CR). Las llaves que no están en el vivo se concatenan como antes.
    # Ver _rellenar_con_historico() para por qué el anti-join solo no alcanzaba.
    llave_mes = [COL_FECHA, COL_PROGRAMA]
    df_mes, hist_mes = _rellenar_con_historico(df_mes, hist_mes, llave_mes, columnas)
    df_cohorte, hist_cohorte = _rellenar_con_historico(df_cohorte, hist_cohorte, llave_mes, columnas)
    print(f"   cohorte: {len(hist_cohorte)} filas nuevas · mes: {len(hist_mes)} filas nuevas "
          f"(descartadas por solaparse con la grilla 2026 ya contadas arriba)")

    df_cohorte = ordenar_y_rellenar(
        pd.concat([hist_cohorte, df_cohorte], ignore_index=True), orden, columnas
    )[llaves_c + columnas]
    df_mes = ordenar_y_rellenar(
        pd.concat([hist_mes, df_mes], ignore_index=True), orden, columnas
    )[[COL_FECHA, COL_PROGRAMA] + columnas]

    dups_mes = df_mes.duplicated(subset=llave_mes).sum()
    dups_coh = df_cohorte.duplicated(subset=llave_mes).sum()
    if dups_mes or dups_coh:
        raise SystemExit(
            f"\n  ERROR: quedaron llaves (Fecha, Programa) duplicadas tras unir histórico + "
            f"grilla viva (mes={dups_mes}, cohorte={dups_coh}). No se escribe nada."
        )

    df_cohorte = agregar_conversion(df_cohorte)
    df_mes = agregar_conversion(df_mes)

    monedas = {c.nombre for c in METAS if c.moneda} | \
              {n for n, (_, _, m) in PLANEACIONES.columnas.items() if m}
    porcentajes = {"CR"}

    # El Excel va con la estructura de Growth (hojas 'Cohorte'/'Mes',
    # 'Cohorte Fecha', ACTIVO LEADS) porque es el insumo de Consolidado
    # Leads.py y metas.py. Los parquet de abajo NO: siguen con 'Fecha' porque
    # es lo que CAC.py espera.
    coh_excel, mes_excel = a_estructura_growth(df_cohorte, df_mes, RUTA_HISTORICO)

    with pd.ExcelWriter(ARCHIVO_SALIDA, engine="openpyxl",
                        datetime_format=FORMATO_FECHA) as w:
        coh_excel.to_excel(w, sheet_name=HOJA_SALIDA_COHORTE, index=False)
        mes_excel.to_excel(w, sheet_name=HOJA_SALIDA_MES, index=False)
    dar_formato(ARCHIVO_SALIDA, monedas, porcentajes)

    print(f"\nOK -> {ARCHIVO_SALIDA}")
    print(f"   cohorte: {len(df_cohorte)} filas x {len(df_cohorte.columns)} columnas")
    print(f"   mes:     {len(df_mes)} filas x {len(df_mes.columns)} columnas")
    print(f"   programas en catálogo: {len(CATALOGO)}")
    avisar_programas_sin_catalogo()

    print("\n[metas_canal] Subiendo a S3 (Gold/Metas)...")
    if SALIDA_PARQUET_MES:
        df_mes.to_parquet(SALIDA_PARQUET_MES, index=False)
        print(f"   local -> {SALIDA_PARQUET_MES}")
    if SALIDA_PARQUET_COHORTE:
        df_cohorte.to_parquet(SALIDA_PARQUET_COHORTE, index=False)
        print(f"   local -> {SALIDA_PARQUET_COHORTE}")
    subir_parquet_a_s3(df_mes, S3_KEY_METAS_CANAL_MES, "metas_canal (mes)")
    subir_parquet_a_s3(df_cohorte, S3_KEY_METAS_CANAL_COHORTE, "metas_canal (cohorte)")

    datos_excel = subir_excel_a_s3(coh_excel, mes_excel, S3_KEY_HISTORICO_METAS,
                                   "Historico Metas")
    if SALIDA_HISTORICO_METAS:
        Path(SALIDA_HISTORICO_METAS).write_bytes(datos_excel)
        print(f"   local -> {SALIDA_HISTORICO_METAS}")


if __name__ == "__main__":
    main()