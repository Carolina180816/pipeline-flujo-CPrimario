#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
HOMOLOGACIÓN GENERAL — Canal y Programa  (Pipeline Orquestado / Common / homologacion.py)
====================================================================================================
DESCRIPTION: único lugar donde se decide CÓMO SE ESCRIBE un canal y un programa. Lo importan todas
las etapas del pipeline (Silver de Contact Details, Silver de Matrículas cohorte/mes, Metas) y
también los scripts sueltos de corrección sobre parquets locales, para que las mismas dos columnas
salgan escritas IGUAL en todas las tablas.

Reemplaza tres implementaciones que convivían con reglas distintas:
  - contact_details_silver.py      tenía su propia clave de programa, sin alias
  - matriculas_silver_common.py    tenía otra clave (misma idea) + ALIAS_PROGRAMAS con 1 entrada
  - Metas/metas_generales.py       tenía una tercera clave (NO quitaba "de/en/la", NO expandía
                                   "Esp."/"Mtr.") + MAPEO_PROGRAMAS con 35 entradas y su propio
                                   catálogo "el primero que llega manda"
El resultado era el mismo programa escrito de tres formas según la tabla ("Especialización En
Desarrollo De Software" / "Especialización en Desarrollo de Software"), y Power BI contándolos como
programas distintos. Ahora hay una sola clave, un solo mapa de alias, y la escritura canónica sale
del catálogo oficial (Dim_Programas / Estandarizacion_Programas.xlsx).

----------------------------------------------------------------------------------------------------
CANAL  (pendientes 1 y 2 del documento "Pendientes_Homologacion_Canal_S3.docx")
----------------------------------------------------------------------------------------------------
1. Homologación de escritura: el mismo canal real quedaba escrito distinto según el periodo o la
   fuente ("Orgánico Pagina WEB" vs "Orgánico Página Web", "REMARKETING" vs "Remarketing"). Se
   normaliza cada valor (mayúsculas, sin tildes, sin puntuación ni espacios) y se funde en la
   escritura canónica de CANONICO_CANAL. Lo que no esté en el mapa NO se adivina: se deja tal cual
   y se avisa para revisarlo a mano.
2. Reglas ID_Origen -> Canal con vigencia: ID_Origen "ULTIMA-HORA" con Fecha_Creacion de
   septiembre de 2026 en adelante es "Medios Digitales", sin importar qué Canal haya quedado
   guardado. Antes de esa fecha NO se toca (pudo significar otra cosa). Son reglas con fecha de
   corte, no un simple reemplazo: ver REGLAS_ORIGEN_CANAL.

----------------------------------------------------------------------------------------------------
PROGRAMA
----------------------------------------------------------------------------------------------------
3. clave_programa(): llave comparable (mayúsculas, sin tildes ni puntuación, sin "de/del/la/el/
   los/las/en/y/a/Pregrado", "Esp." -> "Especialización", "Mtr." -> "Maestría"). Es la MISMA en
   todas las etapas, así que el mismo programa cruza igual desde cualquier fuente.
4. ALIAS_PROGRAMAS: nombres que la normalización no resuelve sola ("Inteligncia de negocios",
   "Big Data" -> "Especialización en Big Data"). Van a un nombre del catálogo oficial.
5. catalogo_programas(): llave -> escritura canónica + Nivel_Academico / Orden_Programa, leído de
   Dim_Programas (hoja E_Programas) y Dim_Programas_Matriculas (hoja E_Programas_Matriculas, que
   aporta más alias crudos). Esa escritura es la que termina en TODAS las tablas.

Ejecutar como script para ver los mapas resueltos (útil al agregar un canal o un programa nuevo):
    python "Pipeline Orquestado/Common/homologacion.py"

DEPENDENCIES (pip):
  - polars (las funciones de DataFrame), boto3 (solo para leer el catálogo desde S3)
====================================================================================================
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import polars as pl

# ====================================================================================================
# CANAL — escritura canónica
# ====================================================================================================
# canónico -> variantes conocidas que deben fundirse en él.
#
# La comparación ya ignora mayúsculas, tildes, puntuación y espacios (ver clave_canal), así que la
# lista de variantes es solo documentación de los casos que aparecieron en las bases; lo que hay
# que mantener al día son las CLAVES del diccionario: son los únicos nombres de canal válidos.
#
# Los nombres salen de Estandarizacion_Canales.xlsx (hoja E_Canales -> Dim_Canales) más los que
# produce la cascada de canal de contact_details_silver.py y los estados que usa el tablero.
CANONICO_CANAL: dict[str, list[str]] = {
    # --- pauta ---
    "Facebook":              [],
    "Google":                [],
    "Clever":                [],
    "Tiktok":                ["Tik Tok", "TikTok"],
    "LinkedIn":              ["Linkedln", "Linked In"],
    "Programática":          [],
    "ATL":                   [],
    "Medios Digitales":      [],
    "Remarketing":           ["REMARKETING"],
    # --- orgánico ---
    "Orgánico RR-SS":        ["Orgánico RRSS", "Organico RRSS", "Orgánico RR SS"],
    "Orgánico Página Web":   ["Orgánico Pagina WEB", "Organico Pagina Web"],
    "Orgánico Uniminuto":    [],
    "Orgánico MK Directo":   [],
    "Orgánico Inbound":      [],
    # --- Dim_Canales trae "Inbound" aparte de "Orgánico Inbound".
    # >>> SUPUESTO: se dejan como canales distintos. Si el negocio confirma que son el mismo,
    # >>> basta borrar esta entrada y sumar "Inbound" a las variantes de "Orgánico Inbound". <<<
    "Inbound":               [],
    "Inbound Vacio":         [],
    # --- presencial / referidos / otros ---
    "Referidos":             [],
    "Charlas":               [],
    "Field":                 [],
    "Many Leads":            [],
    "Open Day":              [],
    # --- estados, no canales de verdad, pero viven en la misma columna ---
    "Verificar":             [],
    "Otros":                 [],
    "Sin Clasificar":        [],
    "Sin Canal":             [],
}


ORIGEN_POR_CANAL = {
    "Google": "Google",
    "Facebook": "Facebook",
    "Orgánico Página Web": "Organico SEO",
    "Orgánico RR-SS": "Organico Social",
    "Inbound Vacio": "Inbound",
    "Clever": "CleverClick",
    "Sin Clasificar": "Sin Identificar",
    "Inbound": "Inbound",
    "Charlas": "Charlas",
    "Referidos": "Referidos",
    "Orgánico MK Directo": "Organico",
    "Orgánico Uniminuto": "University Site",
    "Tiktok": "TikTok",
    "Otros": "Otros",
    "ATL": "ATL",
    "Programática": "Programatica",
    "LinkedIn": "LinkedIn",
    "Medios Digitales": "Medios Digitales",
    "Many Leads": "Organico Many Leads",
    "Field": "Field",
}


def agregar_origen_homologado(df: pl.DataFrame) -> pl.DataFrame:
    """Aplica los nombres de Leads y deriva Origen_Homologado desde Canal."""
    canal = pl.col("Canal").replace({"Orgánico Inbound": "Inbound", "Sin Clasificar": "Otros"})
    return df.with_columns(
        pl.when(canal.is_in(list(ORIGEN_POR_CANAL))).then(canal)
        .otherwise(pl.lit("Otros")).alias("Canal")
    ).with_columns(pl.col("Canal").replace_strict(ORIGEN_POR_CANAL).alias("Origen_Homologado"))


# ====================================================================================================
# CANAL — reglas ID_Origen -> Canal con fecha de vigencia
# ====================================================================================================
@dataclass(frozen=True)
class ReglaOrigen:
    """Fuerza el Canal de las filas cuyo ID_Origen coincide (comparación exacta: trim +
    mayúsculas) y cuya fecha cae dentro de la vigencia. `desde` es inclusive, `hasta`
    exclusive; None = sin límite por ese lado."""
    id_origen: str
    canal: str
    desde: date | None = None
    hasta: date | None = None
    nota: str = ""

    def vigencia_txt(self) -> str:
        if self.desde and self.hasta:
            return f"{self.desde:%Y-%m-%d} <= fecha < {self.hasta:%Y-%m-%d}"
        if self.desde:
            return f"fecha >= {self.desde:%Y-%m-%d}"
        if self.hasta:
            return f"fecha < {self.hasta:%Y-%m-%d}"
        return "sin límite de fecha"


REGLAS_ORIGEN_CANAL: list[ReglaOrigen] = [
    ReglaOrigen(
        id_origen="ULTIMA-HORA",
        canal="Medios Digitales",
        desde=date(2026, 9, 1),
        nota="Antes de sep/2026 el valor pudo significar otra cosa: esas filas se dejan intactas.",
    ),
]

# Columna de fecha que decide la vigencia (fecha de creación del lead/contacto; es la que ya usa
# el pipeline para derivar Canal a partir de ID_Origen).
COL_FECHA_VIGENCIA = "Fecha_Creacion"


# ====================================================================================================
# PROGRAMA — clave y alias
# ====================================================================================================
PALABRAS_IGNORADAS_PROG = ["DE", "DEL", "LA", "EL", "LOS", "LAS", "EN", "Y", "A", "PREGRADO"]

# Nombre crudo -> nombre del catálogo oficial (Dim_Programas). Solo van los que la clave
# normalizada NO resuelve sola. Vienen de juntar MAPEO_PROGRAMAS (Metas) + ALIAS_PROGRAMAS
# (Matrículas Silver); las 4 entradas que la normalización ya resolvía se eliminaron.
#
# >>> PENDIENTE DE VALIDACIÓN (heredado de Metas): las marcadas con (!) se dedujeron comparando
# >>> nombres, no contra un catálogo oficial ni contra el Centro de Costo. <<<
ALIAS_PROGRAMAS: dict[str, str] = {
    # ---- Pregrado ----
    "Ingeniería de Desarrollo de Software":   "Ingeniería de Software",             # (!)
    "Licenciatura en Pedagogía Infantil":     "Licenciatura en Educación Infantil",  # (!)
    # ---- Especialización (en Metas llegan sin el nivel adelante) ----
    "Economía social y solidaria":            "Especialización en Economía Social y Solidaria",
    "Gerencia de Proyectos":                  "Especialización en Gerencia de Proyectos",
    "Gestion psicosoc contexto del trabajo":  "Especialización en Gestión Psicosocial en Contextos de Trabajo",
    "Seguridad Informática":                  "Especialización en Seguridad Informática",
    "Juego y desarrollo socioemocional":      "Especialización en Juego y Desarrollo Socioemocional",
    "Gestión Cultural":                       "Especialización en Gestión Cultural",
    "Comunicación Corporativa":               "Especialización Comunicación Corporativa",
    "Gerencia estrategica de recursos Humano": "Especialización en Gerencia Estratégica de Recursos Humanos",
    "Especialización en Gerencia Estrategica de RRHH": "Especialización en Gerencia Estratégica de Recursos Humanos",
    "Desarrollo de Software":                 "Especialización en Desarrollo de Software",  # (!)
    "Inteligencia Artificial":                "Especialización en Inteligencia Artificial",
    "Alto Gobierno":                          "Especialización en Alto Gobierno",
    "Big Data":                               "Especialización en Big Data",
    "Empredimiento":                          "Especialización en Emprendimiento",
    "Gerencia Comercial":                     "Especialización en Gerencia Comercial",
    # ---- Maestría ----
    "Educación":                              "Maestría en Educación",               # (!)
    "Educación Inclusiva e Intercultural":    "Maestría en Educación Inclusiva e Intercultural",
    "Psicología de las organizaciones y del trabajo": "Maestría en Psicología de las Organizaciones y del Trabajo",
    "Gerencia de Instituciones Educativas":   "Maestría en Gerencia de Instituciones Educativas",
    "Gestión de la Tecnología Educativa":     "Maestría en Gestión de la Tecnología Educativa",
    "Transformación Digital":                 "Maestría en Transformación Digital",
    "Inteligncia de negocios":                "Maestría en Inteligencia de Negocios",
    "Gerencia de la Seguridad y la Salud en el Trabajo": "Maestría en Gerencia de la Seguridad y Salud en el Trabajo",
    "Gerencia de la Salud":                   "Maestría en Gerencia de la Salud",
    "M Administración de Empresas":           "Maestría en Administración de Empresas",  # (!)
    "Maestría en Adminsitración de Empresas": "Maestría en Administración de Empresas",
    "Marketing Digital":                      "Maestría en Marketing Digital",
    "Gestión de Cambio":                      "Maestría en Gestión del Cambio",
    "Desarrollo, Paz y Ciudadanía":           "Maestría en Paz, Desarrollo y Ciudadanía",
}

# Programa crudo que no cruza con el catálogo (lo usa Contact Details Silver; Matrículas y
# Metas prefieren conservar el nombre crudo -- ver el parámetro `no_mapeado` de
# homologar_programa()).
PROGRAMA_NO_MAPEADO = "Otro Programa"

# Catálogo oficial: Dim en S3, con el Excel de estandarización como respaldo si S3 no responde.
S3_KEY_DIM_PROGRAMAS            = "Marketing_y_Ventas/UMV/Dim/Programas/Dim_Programas.parquet"
S3_KEY_DIM_PROGRAMAS_MATRICULAS = "Marketing_y_Ventas/UMV/Dim/Programas/Dim_Programas_Matriculas.parquet"
S3_KEY_DIM_CANALES              = "Marketing_y_Ventas/UMV/Dim/Canales/Dim_Canales.parquet"

EXCEL_PROGRAMAS = "Estandarizacion_Programas.xlsx"
HOJA_PROGRAMAS            = "E_Programas"
HOJA_PROGRAMAS_MATRICULAS = "E_Programas_Matriculas"
# Common/ -> Pipeline Orquestado/ -> raíz del repo -> Nueva Medallion/
DIR_NUEVA_MEDALLION = Path(__file__).resolve().parent.parent.parent / "Nueva Medallion"

COL_DIM_PROGRAMA        = "Programa"
COL_DIM_NIVEL           = "Nivel_Academico"
COL_DIM_ORDEN           = "Orden_Programa"
COL_DIM_ORDEN_NIVEL     = "Orden_Nivel_Academico"
COL_DIM_MAT_BASE        = "Programa_Base_Matriculas"
COL_DIM_MAT_REAL        = "Programa_Real"


# ====================================================================================================
# normalización
# ====================================================================================================
def _sin_tildes(texto) -> str:
    s = unicodedata.normalize("NFKD", "" if texto is None else str(texto))
    return "".join(c for c in s if not unicodedata.combining(c))


def clave_canal(valor) -> str:
    """Canal -> llave comparable: mayúsculas, sin tildes, sin puntuación ni espacios.
    Así "Orgánico Pagina WEB", "Orgánico Página Web" y "ORGANICO PAGINAWEB" son la misma llave."""
    return re.sub(r"[^A-Z0-9]", "", _sin_tildes(valor).upper())


def limpiar_texto(valor) -> str:
    """Trim + espacios internos colapsados (sin cambiar mayúsculas ni tildes)."""
    return " ".join(str(valor).split())


def clave_programa_txt(nombre) -> str:
    """Programa -> llave comparable: mayúsculas, sin tildes ni puntuación, sin palabras vacías
    ni el prefijo 'Pregrado'; "Esp."/"Mtr." expandidos. MISMA regla en todas las etapas."""
    txt = _sin_tildes(nombre).upper()
    txt = re.sub(r"\bESP\.?\b", "ESPECIALIZACION", txt)
    txt = re.sub(r"\bMTR\.?\b", "MAESTRIA", txt)
    txt = re.sub(r"[^A-Z0-9 ]", " ", txt)
    return " ".join(w for w in txt.split() if w not in PALABRAS_IGNORADAS_PROG)


def expr_clave_programa(col: str) -> pl.Expr:
    """clave_programa_txt() como expresión de Polars (misma regla, para columnas grandes)."""
    patron = r"\b(" + "|".join(PALABRAS_IGNORADAS_PROG) + r")\b"
    return (pl.col(col).cast(pl.Utf8).fill_null("").str.to_uppercase()
              .str.normalize("NFKD").str.replace_all(r"[̀-ͯ]", "")
              .str.replace_all(r"\bESP\.?\b", "ESPECIALIZACION")
              .str.replace_all(r"\bMTR\.?\b", "MAESTRIA")
              .str.replace_all(r"[^A-Z0-9 ]", " ")
              .str.replace_all(patron, " ")
              .str.replace_all(r"\s+", " ").str.strip_chars())


def _mapa_canal() -> dict[str, str]:
    mapa: dict[str, str] = {}
    for canonico, variantes in CANONICO_CANAL.items():
        mapa[clave_canal(canonico)] = canonico
        for variante in variantes:
            mapa[clave_canal(variante)] = canonico
    return mapa


MAPA_CANAL = _mapa_canal()


def canonizar_canal(valor, sin_mapear: dict[str, int] | None = None, n: int = 1) -> str | None:
    """Canal crudo -> escritura canónica. Si no está en el mapa se devuelve limpio (trim +
    espacios) y se anota en `sin_mapear` para avisar; nunca se adivina. Vacío -> None."""
    if valor is None:
        return None
    limpio = limpiar_texto(valor)
    if limpio == "":
        return None
    canonico = MAPA_CANAL.get(clave_canal(limpio))
    if canonico is not None:
        return canonico
    if sin_mapear is not None:
        sin_mapear[limpio] = sin_mapear.get(limpio, 0) + n
    return limpio


# ====================================================================================================
# CANAL — aplicación sobre DataFrames de Polars
# ====================================================================================================
def homologar_canal(df: pl.DataFrame, columnas: list[str] | str,
                    reportar: bool = True, etiqueta: str = "") -> tuple[pl.DataFrame, int]:
    """Funde las variantes de escritura de cada columna de canal en su forma canónica.
    Devuelve (df, filas_cambiadas). Idempotente: correrlo de nuevo no cambia nada."""
    columnas = [columnas] if isinstance(columnas, str) else columnas
    presentes = [c for c in columnas if c in df.columns]
    if reportar and (faltan := [c for c in columnas if c not in df.columns]):
        print(f"      [homologación Canal] {etiqueta} no trae {faltan}: se omiten")
    if not presentes:
        return df, 0

    sin_mapear: dict[str, int] = {}
    cambios = 0
    for columna in presentes:
        # Se resuelve sobre los valores únicos: rápido aunque la tabla tenga millones de filas.
        conteo = {fila[columna]: fila["len"]
                  for fila in df.group_by(columna).len().iter_rows(named=True)
                  if fila[columna] is not None}
        traduccion = {valor: canonizar_canal(valor, sin_mapear, n)
                      for valor, n in conteo.items()}
        distintos = {k: v for k, v in traduccion.items() if k != v}
        if not distintos:
            continue
        n = sum(conteo[k] for k in distintos)
        cambios += n
        df = df.with_columns(
            pl.col(columna).cast(pl.Utf8)
              .replace_strict(traduccion, default=None, return_dtype=pl.Utf8).alias(columna)
        )
        if reportar:
            print(f"      [homologación Canal] '{columna}': {n:,} filas en "
                  f"{len(distintos)} variante(s)")
            for antes, despues in sorted(distintos.items(), key=lambda kv: str(kv[0])):
                print(f"        {antes!r:<30} -> {despues!r}")

    if reportar and sin_mapear:
        print("      [homologación Canal] ! valores fuera de CANONICO_CANAL (se dejaron tal "
              "cual, revisar):")
        for valor, n in sorted(sin_mapear.items(), key=lambda kv: -kv[1]):
            print(f"        {valor!r:<30} ({n:,} filas)")
    if reportar and cambios == 0:
        print(f"      [homologación Canal] {etiqueta or 'tabla'}: sin cambios (ya homologado)")
    return df, cambios


def aplicar_reglas_origen(df: pl.DataFrame, pares: list[tuple[str, str]],
                          fecha_col: str = COL_FECHA_VIGENCIA,
                          reglas: list[ReglaOrigen] | None = None,
                          reportar: bool = True) -> tuple[pl.DataFrame, int]:
    """Aplica REGLAS_ORIGEN_CANAL: para cada par (columna_ID_Origen, columna_Canal), donde el
    ID_Origen coincide con la regla Y la fecha cae en la vigencia, fuerza el canal de la regla.
    No toca ninguna otra fila ni columna. Devuelve (df, filas_cambiadas)."""
    reglas = REGLAS_ORIGEN_CANAL if reglas is None else reglas
    if fecha_col not in df.columns:
        if reportar:
            print(f"      [reglas ID_Origen] ! la tabla no trae '{fecha_col}': no se aplican")
        return df, 0

    fecha = pl.col(fecha_col).cast(pl.Datetime, strict=False)
    cambios = 0
    for origen_col, canal_col in pares:
        if origen_col not in df.columns or canal_col not in df.columns:
            if reportar:
                print(f"      [reglas ID_Origen] ! falta '{origen_col}' o '{canal_col}': se omite")
            continue
        origen = pl.col(origen_col).cast(pl.Utf8).str.strip_chars().str.to_uppercase()
        for regla in reglas:
            cond = origen == regla.id_origen.upper()
            if regla.desde is not None:
                cond = cond & (fecha >= pl.lit(datetime.combine(regla.desde, datetime.min.time())))
            if regla.hasta is not None:
                cond = cond & (fecha < pl.lit(datetime.combine(regla.hasta, datetime.min.time())))

            n = df.filter(cond & pl.col(canal_col).ne_missing(pl.lit(regla.canal))).height
            fuera = df.filter((origen == regla.id_origen.upper()) & ~cond.fill_null(False)).height
            if reportar and fuera:
                print(f"      [reglas ID_Origen] '{origen_col}' == {regla.id_origen!r} fuera de "
                      f"vigencia ({regla.vigencia_txt()}): {fuera:,} filas intactas")
            if n == 0:
                continue
            df = df.with_columns(
                pl.when(cond).then(pl.lit(regla.canal)).otherwise(pl.col(canal_col)).alias(canal_col)
            )
            cambios += n
            if reportar:
                print(f"      [reglas ID_Origen] '{origen_col}' == {regla.id_origen!r} y "
                      f"{regla.vigencia_txt()}: {n:,} filas -> '{canal_col}' = {regla.canal!r}")
    return df, cambios


def homologar_canal_completo(df: pl.DataFrame, columnas: list[str] | str,
                             pares_origen: list[tuple[str, str]] | None = None,
                             fecha_col: str = COL_FECHA_VIGENCIA,
                             etiqueta: str = "", reportar: bool = True) -> tuple[pl.DataFrame, int]:
    """Los dos pasos de canal en el orden correcto: primero las reglas de ID_Origen (que fuerzan
    un canal ya canónico) y después la homologación de escritura (que limpia lo que venga del
    Excel o del histórico). Es lo que llaman las etapas de Silver antes de subir a S3."""
    total = 0
    if pares_origen:
        df, n = aplicar_reglas_origen(df, pares_origen, fecha_col, reportar=reportar)
        total += n
    df, n = homologar_canal(df, columnas, reportar=reportar, etiqueta=etiqueta)
    return df, total + n


# ====================================================================================================
# PROGRAMA — catálogo canónico
# ====================================================================================================
def _leer_dim(key: str, hoja: str, excel: str, s3=None) -> pl.DataFrame | None:
    """Lee una Dim desde S3; si no se puede, cae al Excel de estandarización local."""
    try:
        import io
        import sys
        if __package__ in (None, ""):      # corriendo este archivo directo, no como Common.x
            sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        from Common import aws_config
        s3 = s3 or aws_config.cliente_s3()
        obj = s3.get_object(Bucket=aws_config.S3_BUCKET, Key=key)
        return pl.read_parquet(io.BytesIO(obj["Body"].read()))
    except Exception as e:
        ruta = DIR_NUEVA_MEDALLION / excel
        if ruta.exists():
            print(f"      [catálogo Programa] S3 no disponible ({type(e).__name__}); "
                  f"leyendo {ruta.name} / '{hoja}'")
            try:
                return pl.read_excel(source=ruta, sheet_name=hoja)
            except Exception as e2:
                print(f"      [catálogo Programa] ! tampoco se pudo leer el Excel: {e2}")
                return None
        print(f"      [catálogo Programa] ! no se pudo leer {key}: {e}")
        return None


def catalogo_programas(dim: pl.DataFrame | None = None,
                       dim_matriculas: pl.DataFrame | None = None,
                       s3=None, reportar: bool = True) -> pl.DataFrame:
    """Catálogo oficial de programas: una fila por llave normalizada.

    Columnas: k_prog, Programa (escritura canónica), Nivel_Academico, Orden_Programa,
              Orden_Nivel_Academico.

    Fuentes, en orden de prioridad (la primera que define una llave gana):
      1. Dim_Programas            -> los 42 nombres oficiales (hoja E_Programas)
      2. Dim_Programas_Matriculas -> alias crudos de Matrículas (Programa_Base_Matriculas ->
                                     Programa_Real, que ya es un nombre oficial)
      3. ALIAS_PROGRAMAS          -> alias escritos a mano para lo que no resuelve la llave
    """
    if dim is None:
        dim = _leer_dim(S3_KEY_DIM_PROGRAMAS, HOJA_PROGRAMAS, EXCEL_PROGRAMAS, s3)
    if dim is None or COL_DIM_PROGRAMA not in dim.columns:
        raise SystemExit("[homologación Programa] no se pudo cargar Dim_Programas: sin catálogo "
                         "oficial no se puede homologar Programa.")

    def _col(df: pl.DataFrame, nombre: str, dtype=pl.Int64) -> pl.Expr:
        return pl.col(nombre).cast(dtype, strict=False) if nombre in df.columns \
            else pl.lit(None, dtype=dtype)

    oficial = (dim.select([
                    expr_clave_programa(COL_DIM_PROGRAMA).alias("k_prog"),
                    pl.col(COL_DIM_PROGRAMA).cast(pl.Utf8).alias("Programa"),
                    _col(dim, COL_DIM_NIVEL, pl.Utf8).alias("Nivel_Academico"),
                    _col(dim, COL_DIM_ORDEN).alias("Orden_Programa"),
                    _col(dim, COL_DIM_ORDEN_NIVEL).alias("Orden_Nivel_Academico"),
                ])
                .filter(pl.col("k_prog") != "")
                .unique(subset=["k_prog"], keep="first"))

    # Atributos por llave del nombre canónico, para resolver los alias de los pasos 2 y 3.
    por_clave = {fila["k_prog"]: fila for fila in oficial.iter_rows(named=True)}

    extras: list[dict] = []
    vistos = set(oficial["k_prog"])

    def _sumar_alias(crudo: str, destino: str, fuente: str) -> None:
        k = clave_programa_txt(crudo)
        if not k or k in vistos:
            return
        atributos = por_clave.get(clave_programa_txt(destino))
        if atributos is None:
            if reportar:
                print(f"      [catálogo Programa] ! alias {fuente} apunta a un programa fuera del "
                      f"catálogo oficial: {crudo!r} -> {destino!r} (se ignora)")
            return
        extras.append({**atributos, "k_prog": k})
        vistos.add(k)

    if dim_matriculas is None:
        dim_matriculas = _leer_dim(S3_KEY_DIM_PROGRAMAS_MATRICULAS, HOJA_PROGRAMAS_MATRICULAS,
                                   EXCEL_PROGRAMAS, s3)
    if dim_matriculas is not None and {COL_DIM_MAT_BASE, COL_DIM_MAT_REAL} <= set(dim_matriculas.columns):
        for fila in dim_matriculas.select([COL_DIM_MAT_BASE, COL_DIM_MAT_REAL]).iter_rows(named=True):
            if fila[COL_DIM_MAT_BASE] and fila[COL_DIM_MAT_REAL]:
                _sumar_alias(fila[COL_DIM_MAT_BASE], fila[COL_DIM_MAT_REAL], "Dim_Programas_Matriculas")

    for crudo, destino in ALIAS_PROGRAMAS.items():
        _sumar_alias(crudo, destino, "ALIAS_PROGRAMAS")

    catalogo = oficial if not extras else pl.concat([oficial, pl.DataFrame(extras).select(oficial.columns)])
    if reportar:
        print(f"      [catálogo Programa] {oficial.height} programas oficiales + "
              f"{len(extras)} alias = {catalogo.height} llaves")
    return catalogo


def mapa_programas(catalogo: pl.DataFrame | None = None, **kwargs) -> dict[str, str]:
    """llave normalizada -> escritura canónica (para código que no usa Polars, como Metas)."""
    catalogo = catalogo if catalogo is not None else catalogo_programas(**kwargs)
    return dict(zip(catalogo["k_prog"].to_list(), catalogo["Programa"].to_list()))


def canonizar_programa(nombre, mapa: dict[str, str], sin_mapear: dict[str, int] | None = None,
                       n: int = 1) -> str | None:
    """Programa crudo -> escritura canónica del catálogo. Si no cruza se devuelve limpio (trim +
    espacios) y se anota en `sin_mapear`; nunca se inventa un nombre. Vacío -> None."""
    if nombre is None:
        return None
    limpio = limpiar_texto(nombre)
    if limpio == "":
        return None
    canonico = mapa.get(clave_programa_txt(limpio))
    if canonico is not None:
        return canonico
    if sin_mapear is not None:
        sin_mapear[limpio] = sin_mapear.get(limpio, 0) + n
    return limpio


def homologar_programa(df: pl.DataFrame, col_origen: str, catalogo: pl.DataFrame,
                       col_destino: str = "Programa",
                       columnas_extra: dict[str, str] | None = None,
                       no_mapeado: str | None = None,
                       reportar: bool = True) -> pl.DataFrame:
    """Cruza `col_origen` (programa crudo) contra el catálogo y escribe la forma canónica en
    `col_destino`. `columnas_extra` pide además atributos del catálogo, p.ej.
    {"Orden_Programa": "Orden_Programa", "Nivel_Academico": "Nivel Academico"}.

    `no_mapeado`: qué poner cuando el programa crudo no cruza con el catálogo.
      None (por defecto) -> se conserva el nombre crudo (criterio de Matrículas/Metas)
      un texto            -> ese texto, p.ej. PROGRAMA_NO_MAPEADO (criterio de Contact Details)
    Crudo vacío/null -> siempre null.
    """
    if col_origen not in df.columns:
        if reportar:
            print(f"      [homologación Programa] ! la tabla no trae '{col_origen}': se omite")
        return df

    pedidas = {"Programa": col_destino, **(columnas_extra or {})}
    disponibles = {c: d for c, d in pedidas.items() if c in catalogo.columns}
    cat = catalogo.select(["k_prog"] + list(disponibles)).rename(
        {c: f"__cat_{d}" for c, d in disponibles.items()})

    crudo = pl.col(col_origen).cast(pl.Utf8).str.strip_chars()
    vacio = crudo.is_null() | (crudo.fill_null("") == "")

    df = df.with_columns(expr_clave_programa(col_origen).alias("__k_prog"))
    n_antes = df.height
    df = df.join(cat, left_on="__k_prog", right_on="k_prog", how="left")
    if df.height != n_antes:
        raise SystemExit(f"[homologación Programa] el cruce con el catálogo duplicó filas "
                         f"({n_antes:,} -> {df.height:,}): hay llaves repetidas en el catálogo.")

    respaldo = pl.lit(no_mapeado) if no_mapeado is not None else limpiar_texto_expr(col_origen)
    asignaciones = [
        pl.when(vacio).then(None)
          .otherwise(pl.coalesce([pl.col("__cat_" + col_destino), respaldo]))
          .alias(col_destino)
    ]
    for destino in list(disponibles.values()):
        if destino == col_destino:
            continue
        asignaciones.append(pl.when(vacio).then(None)
                              .otherwise(pl.col("__cat_" + destino)).alias(destino))
    df = df.with_columns(asignaciones)

    if reportar:
        sin_cruce = (df.filter(~vacio & pl.col("__cat_" + col_destino).is_null())
                       .group_by(col_origen).len().sort("len", descending=True))
        if sin_cruce.height:
            print(f"      [homologación Programa] ! {int(sin_cruce['len'].sum()):,} filas en "
                  f"{sin_cruce.height} programa(s) fuera del catálogo oficial "
                  f"({'se dejan tal cual' if no_mapeado is None else repr(no_mapeado)}):")
            for fila in sin_cruce.head(25).iter_rows(named=True):
                print(f"        {fila[col_origen]!r:<45} ({fila['len']:,} filas)")
            if sin_cruce.height > 25:
                print(f"        ... y {sin_cruce.height - 25} más")

    return df.drop([c for c in df.columns if c.startswith("__cat_")] + ["__k_prog", "k_prog"],
                   strict=False)


def limpiar_texto_expr(col: str) -> pl.Expr:
    """limpiar_texto() como expresión de Polars."""
    return (pl.col(col).cast(pl.Utf8).str.replace_all(r"\s+", " ").str.strip_chars())


# ====================================================================================================
# inspección manual
# ====================================================================================================
def main() -> int:
    print("=" * 100)
    print("CANAL -- escritura canónica")
    print("=" * 100)
    for canonico, variantes in CANONICO_CANAL.items():
        extra = f"   <- {variantes}" if variantes else ""
        print(f"  {canonico:<24} [{clave_canal(canonico)}]{extra}")

    print(f"\n{'=' * 100}\nCANAL -- reglas ID_Origen -> Canal\n{'=' * 100}")
    for regla in REGLAS_ORIGEN_CANAL:
        print(f"  ID_Origen == {regla.id_origen!r} y {regla.vigencia_txt()}  ->  {regla.canal!r}")
        if regla.nota:
            print(f"      {regla.nota}")

    print(f"\n{'=' * 100}\nPROGRAMA -- catálogo canónico\n{'=' * 100}")
    try:
        catalogo = catalogo_programas()
    except SystemExit as e:
        print(f"  {e}")
        return 1
    oficiales = catalogo.unique(subset=["Programa"], keep="first").sort(
        ["Orden_Nivel_Academico", "Orden_Programa"], nulls_last=True)
    for fila in oficiales.iter_rows(named=True):
        print(f"  {fila['Programa']:<62} {fila['Nivel_Academico'] or '':<18}")
    print(f"\n  {catalogo.height} llaves -> {oficiales.height} programas canónicos")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
