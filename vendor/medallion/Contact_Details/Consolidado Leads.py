"""
Consolidado canónico de leads — UMV
====================================
Une tres fuentes (Contact Details, Clever, Referidos) en un modelo común.

Modelo canónico de salida (una fila = un lead):
    lead_id        str    ID generado por nosotros (determinístico, hash)
    fuente         str    contact_details | clever | referidos
    source_row_id  str    trazabilidad hacia la fila original
    Fecha          date
    Dia            int
    Mes            int
    Mes_Txt        str    Enero..Diciembre (convención de los Excel)
    Anio           int
    Programa       str
    Canal          str
    Cohorte_Fecha  date   (del Calendario)
    Cohorte_Txt    str    (del Calendario)

Reglas aplicadas:
  - Referidos deja de contabilizarse desde 2025-10-01 (a partir de ahí los
    referidos llegan por Contact Details con ID de origen de referidos).
  - Referidos es una base AGREGADA: se expande a una fila por lead.
  - Clever siempre tiene Canal = "Clever".
  - La Cohorte sale SIEMPRE de Calendario.parquet por la Fecha del lead.
"""

from __future__ import annotations

import argparse
import re
import unicodedata
from datetime import date
from pathlib import Path

import polars as pl

from Common import homologacion as hom

# ──────────────────────────────────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────────────────────────────────
PATH_CONTACT_DETAILS = "../Contact_Details_Consolidado.parquet"
PATH_CALENDARIO = "../Bases Parquet/Calendario.parquet"
PATH_CLEVER = "./Clever.xlsx"
HOJA_CLEVER = "Leads Clever"
PATH_REFERIDOS = "Referidos.xlsx"
HOJA_REFERIDOS = "Leads Referidos"

PATH_SALIDA = "Consolidado_Leads.parquet"

# Programa activo/inactivo: sale de Historico Metas.xlsx, hoja "Cohorte",
# donde Growth ya calcula esto por programa+cohorte en la columna "ACTIVO
# LEADS" (ACTIVO | NO ACTIVO | vacío). Reemplaza la vieja matriz de Aperturas.
PATH_HISTORICO_METAS = "../metas/Historico Metas.xlsx"
HOJA_HISTORICO_METAS = "Cohorte"
COL_HM_COHORTE  = "Cohorte Fecha"
COL_HM_PROGRAMA = "Programa"
COL_HM_ACTIVO   = "ACTIVO LEADS"

# Alias manuales: programa del Excel de aperturas -> programa como llega en los
# leads. Solo hace falta cuando la normalización no basta (siglas, nombres
# abreviados). La comparación se hace sobre el nombre normalizado, así que no
# importan tildes ni mayúsculas en ninguno de los dos lados.
ALIAS_PROGRAMAS = {
    "Especialización en Gerencia Estrategica de RRHH":
        "Especialización en Gerencia Estratégica de Recursos Humanos",
}

# Corte: los leads de Referidos dejan de contarse desde esta fecha (inclusive)
CORTE_REFERIDOS = pl.date(2025, 10, 1)

# Cohortes <= mayo 2025 se consideran Activo SIEMPRE, sin mirar la matriz de
# Aperturas (la matriz nació para controlar aperturas nuevas hacia adelante;
# no aplica retroactivamente a cohortes ya cerradas). Desde junio 2025 en
# adelante rige la matriz tal cual (ver enriquecer()).
CORTE_ACTIVO_OBLIGATORIO = pl.date(2025, 3, 1)

# Columna de Referidos que define cuántos leads representa cada fila.
# El script de producción usa "Leads Organicos" (Leads Pauta viene todo en 0).
COL_LEADS_REFERIDOS = "Leads Organicos"

# Filtro de datos completos en Contact Details. Prendido porque este
# consolidado alimenta el Real de Leads del pipeline de metas, que antes
# filtraba Completos dentro de leads_reales().
FILTRAR_DATOS_COMPLETOS = True
COL_DATOS_COMPLETOS = "Datos Completos/Incompletos"
VALOR_DATOS_COMPLETOS = "Completos"

# Nombres de columna en cada fuente
COLS_CD = {"fecha": "Fecha de creación", "programa": "Programa", "canal": "Canal"}

# ──────────────────────────────────────────────────────────────────────────
# Validación de registros (Ocurrencia/Validación por Documento/Email/Telefono)
# ──────────────────────────────────────────────────────────────────────────
# Mismo criterio que contact_details_silver.py (Airflow). Se agregan como
# columnas extra (Ocurrencia_*/Validacion_*/Validacion_Final) -- NO reemplazan
# dedup_key/dup_rank/Estado, que sigue siendo el mecanismo de duplicados
# vigente de este consolidado (llave combinada por fuente, global). Esto es
# un segundo criterio, más fino (por campo, por mes).
#
# Y a diferencia de dedup_key/Estado (que solo ANOTAN), este criterio SÍ
# FILTRA: los leads de fuente=contact_details marcados "Registro Repetido"
# se descartan del consolidado (ver filtrar_repetidos_contact_details). Clever
# y Referidos no se tocan -- el criterio es específico de Contact Details.
#
# SOLO corre para leads con Fecha >= VALIDACION_DESDE: antes de esa fecha las
# 7 columnas quedan en null y por lo tanto nada se filtra ahí (el criterio
# "Desde mes julio 2026" es el mismo corte que ya usa el proceso de Contact
# Details en Excel).
VALIDACION_DESDE = date(2026, 7, 1)

# Documento/Telefono/Email en este consolidado YA vienen normalizados por
# _norm_doc/_norm_tel/_norm_email (alfanumérico mayúsculas, solo dígitos,
# minúsculas sin alias, respectivamente) -- a diferencia de Contact Details
# Silver, acá NO hace falta re-derivar texto crudo ni dígitos por separado.
COL_VAL_IDENTIDAD = "Documento"
COL_VAL_EMAIL = "Email"
COL_VAL_TELEFONO = "Telefono"
COL_VAL_FECHA = "Fecha"   # esta tabla no trae hora -- el desempate cae en lead_id

MIN_DIGITOS_IDENTIDAD = 6
MIN_DIGITOS_TELEFONO = 7

# Mismos patrones que contact_details_silver.py -- verificados ahí al 100%
# contra el modelo de julio 2026, no cambiar sin volver a correr esa comparación.
RE_REPETIDOS_IDENTIDAD = r"^(0+|1+|2+|3+|4+|5+|6+|7+|8+|9+|[1-9]0{5,})$"
RE_SEC_IDENTIDAD = (
    r"^(123456(7(8(9(0)?)?)?)?|987654321|3001234567|1234567891|123456489|12345679)$"
)
RE_REPETIDOS_TELEFONO = r"^(0+|1+|2+|3+|4+|5+|6+|7+|8+|9+)$"
RE_SEC_TELEFONO = r"^(1234567890|9876543210|0123456789|3000000000|3001234567|3111111111|3001234569)$"
RE_EMAIL_INVALIDO = (
    r"(notiene|notienecorreo|notengo|noregistra|noregistro|noinforma|"
    r"nomaneja|pendiente|xxx|noregstra|prueba|sinmail|^[a-z]{1,2}@)"
)

LBL_UNICO_VAL = "Registro Único"
LBL_PRIMERO_VAL = "Primer Registro"
LBL_REPETIDO_VAL = "Registro Repetido"

# Identidad — solo Contact Details la tiene. Se busca la primera candidata que
# exista en el archivo; si no hay ninguna, la columna queda en null y esas
# filas no se pueden deduplicar.
# La comparación de estos nombres ignora mayúsculas, tildes, espacios, guiones
# y underscores: "Número de identificación" == "numero_de_identificacion".
CANDIDATAS_NOMBRE = ["Nombre completo", "Nombres", "Nombre", "Nombre del lead",
                     "Primer nombre", "Nombre contacto", "Nombre del contacto"]
CANDIDATAS_APELLIDO = ["Apellidos", "Apellido", "Primer apellido"]
CANDIDATAS_DOCUMENTO = ["Numero_de_identidad", "Numero de identidad",
                        "Numero de identificacion", "Numero_Identificacion",
                        "Identificacion", "No identificacion", "Documento",
                        "Documento de identidad", "Cedula", "NumeroDocumento"]
CANDIDATAS_EMAIL = ["Email", "Correo", "Correo electronico", "E-mail", "Mail",
                    "Correo del lead"]
CANDIDATAS_TELEFONO = ["Celular", "Telefono", "Movil", "Numero de contacto",
                       "Numero de celular", "Telefono celular"]

# Clever no marca datos completos/incompletos, así que su equivalente es exigir
# estos campos. La fila que no los tenga TODOS no cuenta como lead.
# Ojo: "no tenerlo" = venir ESTRICTAMENTE vacío. Ver _presencia().
CAMPOS_OBLIGATORIOS_CLEVER = ["Nombre", "Telefono", "Email"]

# Columna propia de cohorte de Clever (su Excel la trae como "CH").
CANDIDATAS_CH = ["CH", "Cohorte", "Cohorte CH", "Corte"]

# Mapa campo canónico -> candidatas, para poder mirar la columna CRUDA cuando
# lo que se quiere saber es si el dato existe (no cómo se normaliza).
CANDIDATAS = {
    "Nombre": CANDIDATAS_NOMBRE,
    "Apellido": CANDIDATAS_APELLIDO,
    "Documento": CANDIDATAS_DOCUMENTO,
    "Email": CANDIDATAS_EMAIL,
    "Telefono": CANDIDATAS_TELEFONO,
    "CH": CANDIDATAS_CH,
}

# Llave de duplicado POR FUENTE: TODOS los campos de la lista tienen que
# coincidir. Si a una fila le falta cualquiera, no hay llave y se marca Unico
# (no se puede afirmar que sea duplicado de nadie).
# La llave lleva el nombre de la fuente adentro, así que la deduplicación es
# dentro de cada fuente: no cruza Contact Details con Clever.
CAMPOS_DUPLICADO = {
    "contact_details": ["Nombre", "Documento", "Email", "Cohorte_Fecha", "Programa"],
    "clever":          ["Telefono", "Nombre", "Email", "CH", "Programa"],
    "referidos":       None,   # base agregada: no hay persona que deduplicar
}
COLS_CLEVER = {"fecha": "Fecha", "programa": "Programa"}
COLS_REF = {"fecha": "Fecha", "programa": "Programa", "canal": "Canal"}

# Programas que no cuentan como lead en ninguna fuente. La comparación es
# insensible a mayúsculas y a espacios sobrantes, pero NO adivina variantes:
# "false" y "FALSO" son valores distintos y los dos tienen que estar listados.
# Excel en español escribe FALSO; Power Query / DAX escriben false.
EXCLUIR_PROGRAMAS = ["Otro Programa", "false", "FALSO"]

# Canales que no cuentan como lead. Misma comparación que los programas:
# insensible a mayúsculas y espacios, pero sin adivinar variantes.
EXCLUIR_CANALES = ["Sin Clasificar", "prueba", "Inbound Vacio", "Open Day", "REMARKETING", "Verificar"]

# Canales que se descartan en UNA fuente porque llegan por otra. Clever se
# toma solo del Excel de Clever: las filas de Contact Details con canal Clever
# son el mismo lead entrando dos veces. 
EXCLUIR_CANAL_POR_FUENTE = {
    "contact_details": ["Clever"],
}

# Vigencia histórica de canales (documento Evolutivo de Leads).
# Fuera de su ventana, el canal NO se contabiliza. desde/hasta son inclusive;
# None = sin límite por ese lado. "fuente" acota la regla a una sola fuente.
VIGENCIA_CANALES = [
    # Deja de contabilizarse desde enero 2024.
    {"canal": "Organico Uniminuto", "desde": None, "hasta": "2023-12-31"},
    # LinkedIn arranca en mayo 2024 y NO tiene cierre. La ventana se cerro en
    # "2024-10-31" el 8-nov-2026 y eso saco del conteo leads posteriores que
    # siempre habian contado (5 en cohortes cerradas: SEP_25, NOV_25, CH 4_26
    # y dos en CH 5_26). Reabierta el 24-nov-2026 para que la historia cuadre.
    {"canal": "LinkedIn", "desde": "2024-05-01", "hasta": None},
    # Excepción documentada: solo octubre y noviembre de 2024.
    # Referidos por Contact Details existe SOLO desde octubre 2025; antes de esa
    # fecha los referidos vienen de la base Referidos (ver CORTE_REFERIDOS).
    # Sin esta regla, los meses anteriores se contarían dos veces.
    {"canal": "Referidos", "desde": "2025-10-01", "hasta": None,
     "fuente": "contact_details"},
]

# Canales del método actual (tabla del Evolutivo). Con SOLO_CANALES_VIGENTES en
# True se descarta cualquier canal que no esté acá — incluidos los que no
# aparecen en el documento (Many Leads, REMARKETING, Verificar, Inbound Vacio).
# Queda apagado: son categorías reales del CRM y botarlas es una decisión de
# negocio, no de limpieza.
SOLO_CANALES_VIGENTES = False
CANALES_VIGENTES = [
    "Facebook", "Google", "Clever", "Tiktok", "LinkedIn", "Referidos",
    "Organico Inbound", "Organico Pagina Web", "Organico RR-SS",
    "Organico MK Directo", "Charlas", "Medios Digitales", "Field",
]

# Imprime cuántas filas saca cada valor, por fuente. Es una pasada extra sobre
# los datos: apágalo si molesta en producción.
DIAGNOSTICO_EXCLUIDOS = True

# Palabras que se ignoran al comparar nombres de programa.
PALABRAS_IGNORADAS_PROG = ["DE", "DEL", "LA", "EL", "LOS", "LAS", "EN", "Y", "A",
                           "PREGRADO"]

MESES = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo", 6: "Junio",
    7: "Julio", 8: "Agosto", 9: "Septiembre", 10: "Octubre", 11: "Noviembre",
    12: "Diciembre",
}

ESQUEMA_CANONICO = ["fuente", "source_row_id", "Fecha", "Programa", "Canal",
                    "Nombre", "Documento", "Email", "Telefono", "CH"]


# ──────────────────────────────────────────────────────────────────────────
# Utilidades
# ──────────────────────────────────────────────────────────────────────────
def _norm_texto(col: str) -> pl.Expr:
    """Limpia espacios y convierte cadenas vacías en null explícito."""
    return (
        pl.col(col)
        .cast(pl.Utf8, strict=False)
        .str.strip_chars()
        .replace({"": None, "-": None})
    )


def _norm_nombre_expr(expr: pl.Expr, modo_clever: bool = False) -> pl.Expr:
    """Mayúsculas, sin tildes, sin puntuación, espacios colapsados.

    modo_clever=False es el comportamiento histórico, intacto para
    contact_details.

    modo_clever=True corrige dos cosas, solo para la fuente Clever:
      1. NFKD va ANTES de to_uppercase. Al revés, un nombre escrito en Unicode
         estilizado ('𝗗𝗮𝗻𝗶𝗲𝗹𝗮', copiado de WhatsApp o del CRM) se convierte a
         minúsculas ASCII y el filtro [^A-Z0-9 ] lo borra entero, dejando a lo
         sumo la inicial. Con el orden corregido queda 'DANIELA'.
      2. Si la normalización igual lo deja vacío (versalitas, alfabeto no
         latino), se conserva el texto crudo. Sirve igual como llave de
         duplicado y, sobre todo, evita que el nombre se vuelva null.
    """
    base = expr.cast(pl.Utf8, strict=False)

    if not modo_clever:
        return (base.str.to_uppercase()
                  .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
                  .str.replace_all(r"[^A-Z0-9 ]", " ")
                  .str.replace_all(r"\s+", " ").str.strip_chars()
                  .replace({"": None}))

    base = base.str.strip_chars()
    norm = (base.str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
                .str.to_uppercase()
                .str.replace_all(r"[^A-Z0-9 ]", " ")
                .str.replace_all(r"\s+", " ").str.strip_chars()
                .replace({"": None}))
    return pl.coalesce([norm, base.replace({"": None})])


def _norm_nombre(col: str, modo_clever: bool = False) -> pl.Expr:
    return _norm_nombre_expr(pl.col(col), modo_clever)


def _norm_tel(col: str) -> pl.Expr:
    """Solo dígitos. No convierte a E.164: no hay país en la fuente."""
    return (pl.col(col).cast(pl.Utf8, strict=False)
              .str.replace_all(r"\D", "")
              .replace({"": None}))


def _norm_doc(col: str) -> pl.Expr:
    """Solo alfanuméricos, en mayúsculas: quita puntos, guiones y espacios."""
    return (pl.col(col).cast(pl.Utf8, strict=False).str.to_uppercase()
              .str.replace_all(r"[^A-Z0-9]", "")
              .replace({"": None}))


def _norm_email(col: str) -> pl.Expr:
    """Minúsculas, sin espacios, sin alias +etiqueta."""
    return (pl.col(col).cast(pl.Utf8, strict=False).str.strip_chars().str.to_lowercase()
              .str.replace(r"\+[^@]*@", "@")
              .replace({"": None}))


def _clave_col(nombre: str) -> str:
    """Normaliza un nombre de columna: sin tildes, sin separadores, minúsculas."""
    txt = unicodedata.normalize("NFKD", str(nombre))
    txt = "".join(c for c in txt if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]", "", txt.lower())


def _primera(columnas: list[str], candidatas: list[str]) -> str | None:
    """Primera candidata presente, comparando por nombre normalizado."""
    mapa = {_clave_col(c): c for c in columnas}
    for cand in candidatas:
        real = mapa.get(_clave_col(cand))
        if real is not None:
            return real
    return None


def _presencia(columnas: list[str], campos: list[str]) -> list[pl.Expr]:
    """¿La fuente trae algo escrito en este campo? Mira el texto CRUDO.

    Cuenta como presente todo lo que no esté ESTRICTAMENTE vacío: una coma, un
    guion o 'N/A' son contenido. La normalización existe para construir la
    llave de duplicado (que necesita solo dígitos, solo A-Z), no para decidir
    si el lead existe: _norm_tel('N/A') devuelve null y eso NO significa que la
    fila venga sin teléfono.

    Para "Nombre" basta con que venga el nombre O el apellido.
    """
    exprs = []
    for campo in campos:
        cols = [_primera(columnas, CANDIDATAS[campo])]
        if campo == "Nombre":
            cols.append(_primera(columnas, CANDIDATAS_APELLIDO))
        cols = [c for c in cols if c]

        if cols:
            e = pl.any_horizontal([
                pl.col(c).cast(pl.Utf8, strict=False).str.strip_chars()
                  .str.len_chars() > 0
                for c in cols])
        else:
            e = pl.lit(False)
        exprs.append(e.fill_null(False).alias(f"_tiene_{campo}"))
    return exprs


def _identidad(columnas: list[str], fuente: str = "") -> list[pl.Expr]:
    """Expresiones Nombre/Documento/Email; null si la fuente no las trae.
    Si hay Nombre y Apellido por separado, se concatenan."""
    exprs, detectado = [], {}
    modo_clever = (fuente == "clever")

    col_nom = _primera(columnas, CANDIDATAS_NOMBRE)
    col_ape = _primera(columnas, CANDIDATAS_APELLIDO)
    if col_nom and col_ape:
        nombre = _norm_nombre_expr(
            pl.concat_str([pl.col(col_nom).cast(pl.Utf8).fill_null(""),
                           pl.col(col_ape).cast(pl.Utf8).fill_null("")], separator=" "),
            modo_clever)
        detectado["Nombre"] = f"{col_nom} + {col_ape}"
    elif col_nom:
        nombre = _norm_nombre(col_nom, modo_clever)
        detectado["Nombre"] = col_nom
    else:
        nombre = pl.lit(None, dtype=pl.Utf8)
    exprs.append(nombre.alias("Nombre"))

    for alias, candidatas, norm in (("Documento", CANDIDATAS_DOCUMENTO, _norm_doc),
                                    ("Email", CANDIDATAS_EMAIL, _norm_email),
                                    ("Telefono", CANDIDATAS_TELEFONO, _norm_tel),
                                    ("CH", CANDIDATAS_CH, _norm_texto)):
        real = _primera(columnas, candidatas)
        exprs.append(norm(real).alias(alias) if real
                     else pl.lit(None, dtype=pl.Utf8).alias(alias))
        if real:
            detectado[alias] = real

    if fuente:
        campos = CAMPOS_DUPLICADO.get(fuente) or []
        faltan = [c for c in campos
                  if c in ("Nombre", "Documento", "Email", "Telefono", "CH")
                  and c not in detectado]
        print(f"  identidad en {fuente}: " +
              (", ".join(f"{k} <- '{v}'" for k, v in detectado.items()) or "ninguna"))
        if faltan:
            print(f"    [aviso] sin {', '.join(faltan)}: esas filas NO pueden "
                  f"marcarse como duplicadas. Columnas disponibles: {sorted(columnas)}")
    return exprs


def _clave_programa_txt(nombre: str) -> str:
    """Nombre de programa -> llave comparable: mayúsculas, sin tildes, sin
    puntuación, sin palabras vacías ni el prefijo 'Pregrado'."""
    txt = unicodedata.normalize("NFKD", str(nombre))
    txt = "".join(c for c in txt if not unicodedata.combining(c)).upper()
    txt = re.sub(r"\bESP\.?\b", "ESPECIALIZACION", txt)
    txt = re.sub(r"\bMTR\.?\b", "MAESTRIA", txt)
    txt = re.sub(r"[^A-Z0-9 ]", " ", txt)
    palabras = [w for w in txt.split() if w not in PALABRAS_IGNORADAS_PROG]
    return " ".join(palabras)


def _clave_programa(col: str) -> pl.Expr:
    """Misma normalización que _clave_programa_txt, en expresión de Polars."""
    patron = r"\b(" + "|".join(PALABRAS_IGNORADAS_PROG) + r")\b"
    return (pl.col(col).cast(pl.Utf8).str.to_uppercase()
              .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
              .str.replace_all(r"\bESP\.?\b", "ESPECIALIZACION")
              .str.replace_all(r"\bMTR\.?\b", "MAESTRIA")
              .str.replace_all(r"[^A-Z0-9 ]", " ")
              .str.replace_all(patron, " ")
              .str.replace_all(r"\s+", " ").str.strip_chars())


def cargar_aperturas(path=PATH_HISTORICO_METAS) -> pl.DataFrame:
    """Historico Metas.xlsx, hoja "Cohorte" -> tabla larga (k_prog,
    Cohorte_Fecha, Programa_Activo). Growth ya calcula el estado por
    programa+cohorte ahí mismo, en la columna "ACTIVO LEADS":
    ACTIVO -> Activo, NO ACTIVO -> No Activo, vacío -> se descarta (queda
    'Sin Info' aguas abajo, en enriquecer(), igual que una combinación que
    no aparece en la tabla)."""
    p = Path(path)
    schema_vacio = {"k_prog": pl.Utf8, "Cohorte_Fecha": pl.Date, "Programa_Activo": pl.Utf8}
    if not p.exists():
        print(f"  [aviso] no existe {p}; Programa_Activo quedará en 'Sin Info'")
        return pl.DataFrame(schema=schema_vacio)

    df = pl.read_excel(p, sheet_name=HOJA_HISTORICO_METAS)
    faltan = [c for c in (COL_HM_COHORTE, COL_HM_PROGRAMA, COL_HM_ACTIVO) if c not in df.columns]
    if faltan:
        print(f"  [aviso] {p.name} (hoja '{HOJA_HISTORICO_METAS}') no trae {faltan}; "
              f"Programa_Activo quedará en 'Sin Info'")
        return pl.DataFrame(schema=schema_vacio)

    # Los alias se comparan normalizados en los dos lados.
    alias = {_clave_programa_txt(k): _clave_programa_txt(v)
             for k, v in ALIAS_PROGRAMAS.items()}

    estado_raw = pl.col(COL_HM_ACTIVO).cast(pl.Utf8).str.strip_chars().str.to_uppercase()
    tabla = (
        df.select(
            pl.col(COL_HM_PROGRAMA).cast(pl.Utf8).alias("_prog"),
            pl.col(COL_HM_COHORTE).cast(pl.Date, strict=False).alias("Cohorte_Fecha"),
            pl.when(estado_raw == "ACTIVO").then(pl.lit("Activo"))
              .when(estado_raw == "NO ACTIVO").then(pl.lit("No Activo"))
              .otherwise(None)
              .alias("Programa_Activo"),
        )
        .filter(pl.col("_prog").is_not_null() & pl.col("Cohorte_Fecha").is_not_null()
                & pl.col("Programa_Activo").is_not_null())
        .with_columns(_clave_programa("_prog").replace(alias).alias("k_prog"))
        .select("k_prog", "Cohorte_Fecha", "Programa_Activo")
        .unique(subset=["k_prog", "Cohorte_Fecha"], keep="first")
    )
    print(f"  Historico Metas (Cohorte): {tabla.height:,} combinaciones programa+cohorte "
          f"({(tabla['Programa_Activo'] == 'Activo').sum():,} Activo, "
          f"{(tabla['Programa_Activo'] == 'No Activo').sum():,} No Activo)")
    return tabla


def _a_fecha(col: str) -> pl.Expr:
    """Normaliza a Date, sin hora."""
    return pl.col(col).cast(pl.Date, strict=False)


# ──────────────────────────────────────────────────────────────────────────
# Fuente 1 — Contact Details
# ──────────────────────────────────────────────────────────────────────────
def cargar_contact_details(path: Path) -> pl.LazyFrame:
    lf = pl.scan_parquet(path)
    columnas = lf.collect_schema().names()

    # NO filtrar por "Canal_en_vigencia". El silver dejo de emitir esa columna
    # (24-nov-2026) justo porque reclasificaba canales y movia historia cerrada.
    # El filtro estaba escrito a la defensiva -- "si la columna existe" -- y por
    # eso se activo solo el dia que el silver empezo a producirla, sin que nadie
    # tocara este archivo. La exclusion correcta es EXCLUIR_CANALES, mas abajo.

    if FILTRAR_DATOS_COMPLETOS:
        lf = lf.filter(pl.col(COL_DATOS_COMPLETOS) == VALOR_DATOS_COMPLETOS)

    return (
        lf.with_row_index("_i")
        .select(
            pl.lit("contact_details").alias("fuente"),
            ("CD-" + pl.col("_i").cast(pl.Utf8)).alias("source_row_id"),
            _a_fecha(COLS_CD["fecha"]).alias("Fecha"),
            _norm_texto(COLS_CD["programa"]).alias("Programa"),
            _norm_texto(COLS_CD["canal"]).alias("Canal"),
            *_identidad(columnas, "contact_details"),
        )
        .filter(pl.col("Fecha").is_not_null())
    )


# ──────────────────────────────────────────────────────────────────────────
# Fuente 2 — Clever
# ──────────────────────────────────────────────────────────────────────────
def cargar_clever(path: Path, hoja: str) -> pl.LazyFrame:
    df = pl.read_excel(path, sheet_name=hoja)

    # En Clever el Canal es fijo; si la hoja ya lo trae, se respeta.
    canal = (
        _norm_texto("Canal").fill_null("Clever")
        if "Canal" in df.columns
        else pl.lit("Clever")
    )

    return (
        df.lazy()
        .with_row_index("_i")
        .select(
            pl.lit("clever").alias("fuente"),
            ("CLV-" + pl.col("_i").cast(pl.Utf8)).alias("source_row_id"),
            _a_fecha(COLS_CLEVER["fecha"]).alias("Fecha"),
            _norm_texto(COLS_CLEVER["programa"]).alias("Programa"),
            canal.alias("Canal"),
            *_identidad(df.columns, "clever"),
            # Presencia calculada del texto crudo: es lo que decide si la fila
            # cuenta como lead. _exigir_campos consume estas columnas y las
            # descarta después.
            *_presencia(df.columns, CAMPOS_OBLIGATORIOS_CLEVER),
        )
        .filter(pl.col("Fecha").is_not_null())
        .pipe(_exigir_campos, CAMPOS_OBLIGATORIOS_CLEVER, "clever")
    )


def _exigir_campos(lf: pl.LazyFrame, campos: list[str], fuente: str) -> pl.LazyFrame:
    """Descarta las filas que vengan ESTRICTAMENTE vacías en TODOS los
    `campos` a la vez (con que tenga uno solo, se conserva). Se evalúa sobre
    las columnas _tiene_* que produce _presencia(), o sea sobre el texto
    crudo: una coma o un guion cuentan como dato."""
    if not campos:
        return lf
    cols = [f"_tiene_{c}" for c in campos]
    ninguno = pl.all_horizontal([~pl.col(c) for c in cols])
    fuera = lf.filter(ninguno).select(pl.len()).collect().item()
    if fuera:
        print(f"  {fuente}: {fuera:,} filas descartadas por venir vacías en "
              f"TODOS de {', '.join(campos)}")
    return lf.filter(~ninguno).drop(cols)


# ──────────────────────────────────────────────────────────────────────────
# Fuente 3 — Referidos (base agregada → se expande a una fila por lead)
# ──────────────────────────────────────────────────────────────────────────
def cargar_referidos(path: Path, hoja: str) -> pl.LazyFrame:
    df = pl.read_excel(path, sheet_name=hoja)

    lf = (
        df.lazy()
        .with_row_index("_i")
        .select(
            pl.col("_i"),
            _a_fecha(COLS_REF["fecha"]).alias("Fecha"),
            _norm_texto(COLS_REF["programa"]).alias("Programa"),
            _norm_texto(COLS_REF["canal"]).fill_null("Referidos").alias("Canal"),
            pl.col(COL_LEADS_REFERIDOS).cast(pl.Int64, strict=False).fill_null(0).alias("_n"),
        )
        .filter(pl.col("Fecha").is_not_null())
        .filter(pl.col("Fecha") < CORTE_REFERIDOS)   # ← regla de octubre 2025
        .filter(pl.col("_n") > 0)
    )

    # Expansión: una fila agregada con n leads se convierte en n filas.
    return (
        lf.with_columns(pl.int_ranges(0, pl.col("_n")).alias("_k"))
        .explode("_k")
        .select(
            pl.lit("referidos").alias("fuente"),
            pl.concat_str(
                [pl.lit("REF-"), pl.col("_i").cast(pl.Utf8), pl.lit("-"), pl.col("_k").cast(pl.Utf8)]
            ).alias("source_row_id"),
            "Fecha",
            "Programa",
            "Canal",
            # base agregada: no hay persona, así que nunca puede ser duplicado
            pl.lit(None, dtype=pl.Utf8).alias("Nombre"),
            pl.lit(None, dtype=pl.Utf8).alias("Documento"),
            pl.lit(None, dtype=pl.Utf8).alias("Email"),
            pl.lit(None, dtype=pl.Utf8).alias("Telefono"),
            pl.lit(None, dtype=pl.Utf8).alias("CH"),
        )
    )


# ──────────────────────────────────────────────────────────────────────────
# Enriquecimiento común
# ──────────────────────────────────────────────────────────────────────────
def _fuera(lf: pl.LazyFrame, columna: str, valores: list[str]) -> pl.Expr:
    """Máscara de filas a descartar por el valor de `columna`. Los nulos NO se
    descartan: un nulo no es lo mismo que un valor excluido."""
    return (pl.col(columna).is_not_null()
            & pl.col(columna).str.strip_chars().str.to_lowercase()
                .is_in([v.strip().lower() for v in valores]))


def _es_canal(canal: str) -> pl.Expr:
    """Compara el canal ignorando mayúsculas, tildes y separadores."""
    objetivo = _clave_col(canal)
    return (pl.col("Canal").cast(pl.Utf8)
              .str.normalize("NFKD").str.replace_all(r"[\u0300-\u036f]", "")
              .str.to_lowercase().str.replace_all(r"[^a-z0-9]", "") == objetivo)


def _canal_de_otra_fuente() -> pl.Expr:
    """Filas cuyo canal no debe contarse en esa fuente porque llega por otra."""
    expr = pl.lit(False)
    for fuente, canales in EXCLUIR_CANAL_POR_FUENTE.items():
        cond = (pl.col("fuente") == fuente) & pl.any_horizontal(
            [_es_canal(c) for c in canales])
        expr = expr | cond.fill_null(False)
    return expr


def _fuera_de_vigencia() -> pl.Expr:
    """Filas cuyo canal está fuera de la ventana en que se contabiliza."""
    expr = pl.lit(False)
    for r in VIGENCIA_CANALES:
        fuera = pl.lit(False)
        if r.get("desde"):
            fuera = fuera | (pl.col("Fecha") < pl.lit(r["desde"]).str.to_date())
        if r.get("hasta"):
            fuera = fuera | (pl.col("Fecha") > pl.lit(r["hasta"]).str.to_date())
        cond = _es_canal(r["canal"]) & fuera
        if r.get("fuente"):
            cond = cond & (pl.col("fuente") == r["fuente"])
        expr = expr | cond.fill_null(False)
    return expr


def _filtrar_excluidos(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Saca programas y canales excluidos, en las tres fuentes por igual."""
    if EXCLUIR_PROGRAMAS:
        lf = lf.filter(~_fuera(lf, "Programa", EXCLUIR_PROGRAMAS))
    if EXCLUIR_CANALES:
        lf = lf.filter(~_fuera(lf, "Canal", EXCLUIR_CANALES))
    if EXCLUIR_CANAL_POR_FUENTE:
        lf = lf.filter(~_canal_de_otra_fuente())
    if VIGENCIA_CANALES:
        lf = lf.filter(~_fuera_de_vigencia())
    if SOLO_CANALES_VIGENTES:
        vigentes = pl.any_horizontal([_es_canal(c) for c in CANALES_VIGENTES])
        lf = lf.filter(vigentes | pl.col("Canal").is_null())
    return lf


def _reporte(lf: pl.LazyFrame, columna: str, valores: list[str], patron: str) -> None:
    d = (lf.filter(_fuera(lf, columna, valores))
           .group_by(["fuente", columna]).agg(pl.len().alias("filas"))
           .sort("filas", descending=True).collect())
    print(f"\nExcluidos por {columna}:")
    if d.height == 0:
        print(f"  ninguno — ningún valor de {columna} coincide con la lista")
    else:
        for fuente, valor, filas in d.rows():
            print(f"  {fuente:16} {valor!r:24} {filas:>9,}")

    # Valores que se PARECEN a los excluidos pero no calzan exacto: los que se
    # cuelan por una tilde, un espacio raro o una variante de idioma.
    sosp = (lf.filter(~_fuera(lf, columna, valores)
                      & pl.col(columna).str.to_lowercase().str.contains(patron))
              .group_by(["fuente", columna]).agg(pl.len().alias("filas"))
              .sort("filas", descending=True).collect())
    if sosp.height:
        print(f"  [OJO] valores de {columna} parecidos que NO se excluyen:")
        for fuente, valor, filas in sosp.rows():
            print(f"    {fuente:16} {valor!r:24} {filas:>9,}")


def reporte_excluidos(lf: pl.LazyFrame) -> None:
    """Cuenta qué se está sacando, para no tener que creer que el filtro sirve."""
    if EXCLUIR_PROGRAMAS:
        _reporte(lf, "Programa", EXCLUIR_PROGRAMAS,
                 r"fals|otro\s*programa|^0$|^n/?a$")
    if EXCLUIR_CANALES:
        _reporte(lf, "Canal", EXCLUIR_CANALES,
                 r"sin\s*clasificar|prueba|test|vacio|vacío|verificar|^n/?a$")

    if EXCLUIR_CANAL_POR_FUENTE:
        d = (lf.filter(_canal_de_otra_fuente())
               .group_by(["fuente", "Canal", pl.col("Fecha").dt.year().alias("anio")])
               .agg(pl.len().alias("filas")).sort(["Canal", "anio"]).collect())
        print("\nExcluidos por venir de otra fuente:")
        if d.height == 0:
            print("  ninguno")
        else:
            with pl.Config(tbl_rows=40):
                print(d)

    if VIGENCIA_CANALES:
        d = (lf.filter(_fuera_de_vigencia())
               .group_by(["fuente", "Canal", pl.col("Fecha").dt.year().alias("anio")])
               .agg(pl.len().alias("filas")).sort(["Canal", "anio"]).collect())
        print("\nExcluidos por vigencia de canal:")
        if d.height == 0:
            print("  ninguno")
        else:
            with pl.Config(tbl_rows=60):
                print(d)

    if SOLO_CANALES_VIGENTES:
        vig = pl.any_horizontal([_es_canal(c) for c in CANALES_VIGENTES])
        d = (lf.filter(~vig & pl.col("Canal").is_not_null())
               .group_by(["fuente", "Canal"]).agg(pl.len().alias("filas"))
               .sort("filas", descending=True).collect())
        print("\nExcluidos por no estar en CANALES_VIGENTES:")
        print(d if d.height else "  ninguno")


def _expr_dedup_key() -> pl.Expr:
    """Llave de duplicado, distinta por fuente. Exige todos los campos de la
    lista: si falta uno, la llave es null y la fila queda como Unico."""
    expr = pl.lit(None, dtype=pl.Utf8)
    for fuente, campos in CAMPOS_DUPLICADO.items():
        if not campos:
            continue
        completa = pl.all_horizontal([pl.col(c).is_not_null() for c in campos])
        expr = (pl.when((pl.col("fuente") == fuente) & completa)
                  .then(pl.concat_str([pl.lit(fuente)] +
                                      [pl.col(c).cast(pl.Utf8) for c in campos],
                                      separator="|"))
                  .otherwise(expr))
    return expr


def enriquecer(lf: pl.LazyFrame, calendario: pl.LazyFrame,
               aperturas: pl.DataFrame | None = None) -> pl.LazyFrame:
    ap = (aperturas.lazy() if aperturas is not None and aperturas.height
          else pl.DataFrame(schema={"k_prog": pl.Utf8, "Cohorte_Fecha": pl.Date,
                                    "Programa_Activo": pl.Utf8}).lazy())
    return (
        _filtrar_excluidos(lf)
        .join(calendario, on="Fecha", how="left")
        .with_columns(
            pl.col("Fecha").dt.day().alias("Dia"),
            pl.col("Fecha").dt.month().alias("Mes"),
            pl.col("Fecha").dt.year().alias("Anio"),
        )
        .with_columns(
            pl.col("Mes").replace_strict(MESES, return_dtype=pl.Utf8).alias("Mes_Txt"),
            # ID determinístico: mismo insumo → mismo id en cada corrida.
            pl.concat_str(
                [pl.col("fuente"), pl.col("source_row_id")], separator="|"
            ).hash(seed=20260828).cast(pl.Utf8).str.zfill(20).alias("lead_id"),
        )
        .with_columns(_expr_dedup_key().alias("dedup_key"),
                      _clave_programa("Programa").alias("_k_prog"))
        .join(ap, left_on=["_k_prog", "Cohorte_Fecha"],
              right_on=["k_prog", "Cohorte_Fecha"], how="left")
        # Sin Info = la cohorte no está en las hojas de aperturas (fuera de
        # 2024-2026) o el programa no aparece en la matriz.
        .with_columns(pl.col("Programa_Activo").fill_null("Sin Info"))
        # Cohortes <= mayo 2025: Activo forzado, pisa lo que diga la matriz
        # (incluso "No Activo" o "Sin Info"). Ver CORTE_ACTIVO_OBLIGATORIO.
        .with_columns(
            pl.when(pl.col("Cohorte_Fecha") <= CORTE_ACTIVO_OBLIGATORIO)
              .then(pl.lit("Activo"))
              .otherwise(pl.col("Programa_Activo"))
              .alias("Programa_Activo")
        )
        .select(
            "lead_id",
            "fuente",
            "source_row_id",
            "Fecha",
            "Dia",
            "Mes",
            "Mes_Txt",
            "Anio",
            "Programa",
            "Canal",
            "Cohorte_Fecha",
            "Cohorte_Txt",
            "Nombre",
            "Documento",
            "Email",
            "Telefono",
            "CH",
            "Programa_Activo",
            "dedup_key",
        )
        .sort("Fecha", "fuente", "source_row_id")
    )


def marcar_duplicados(df: pl.DataFrame) -> pl.DataFrame:
    """Marca Unico/Duplicado. Sobrevive el primer toque: dentro de una misma
    dedup_key, el de Fecha más antigua queda como Unico y el resto Duplicado.
    Nada se borra — contar únicos es filtrar Estado == 'Unico'."""
    return (df.sort("Fecha", "source_row_id")
              .with_columns(
                  pl.when(pl.col("dedup_key").is_null())
                    .then(1)
                    .otherwise(pl.int_range(pl.len()).over("dedup_key") + 1)
                    .alias("dup_rank"))
              .with_columns(
                  pl.when(pl.col("dup_rank") > 1).then(pl.lit("Duplicado"))
                    .otherwise(pl.lit("Unico")).alias("Estado"))
              .sort("Fecha", "fuente", "source_row_id"))


def _identidad_valida_lc() -> pl.Expr:
    """Documento ya viene normalizado (alfanumérico, mayúsculas) por
    _norm_doc(): "??" o cualquier símbolo suelto ya se volvió null ahí mismo,
    no hace falta repetir ese chequeo acá."""
    col = pl.col(COL_VAL_IDENTIDAD).cast(pl.Utf8)
    invalido = (
        col.is_null()
        | (col.str.len_chars() < MIN_DIGITOS_IDENTIDAD)
        | col.str.contains(RE_REPETIDOS_IDENTIDAD)
        | col.str.contains(RE_SEC_IDENTIDAD)
    )
    return ~invalido.fill_null(True)


def _telefono_valido_lc() -> pl.Expr:
    """Telefono ya viene como solo-dígitos por _norm_tel()."""
    col = pl.col(COL_VAL_TELEFONO).cast(pl.Utf8)
    invalido = (
        col.is_null()
        | (col.str.len_chars() < MIN_DIGITOS_TELEFONO)
        | col.str.contains(RE_REPETIDOS_TELEFONO)
        | col.str.contains(RE_SEC_TELEFONO)
    )
    return ~invalido.fill_null(True)


def _email_valido_lc() -> pl.Expr:
    """Email ya viene en minúsculas por _norm_email()."""
    col = pl.col(COL_VAL_EMAIL).cast(pl.Utf8)
    invalido = col.is_null() | col.str.contains(RE_EMAIL_INVALIDO)
    return ~invalido.fill_null(True)


def _etiqueta_val(ocurrencia: str, posicion: str, valido: str) -> pl.Expr:
    return (
        pl.when(~pl.col(valido)).then(pl.lit(None, dtype=pl.Utf8))
          .when(pl.col(ocurrencia) == 1).then(pl.lit(LBL_UNICO_VAL))
          .when(pl.col(posicion) == 1).then(pl.lit(LBL_PRIMERO_VAL))
          .otherwise(pl.lit(LBL_REPETIDO_VAL))
    )


def agregar_validacion_registros(df: pl.DataFrame) -> pl.DataFrame:
    """Agrega 7 columnas (Ocurrencia_Identidad/Email/Telefono,
    Validacion_Identidad/Email/Telefono, Validacion_Final) -- mismo criterio
    que contact_details_silver.py: ocurrencias contadas DENTRO DE CADA MES,
    desempate Primer/Repetido por fecha (acá sin hora: cae en 'lead_id' como
    segundo criterio estable). No filtra ni reordena filas.

    SOLO se calcula para Fecha >= VALIDACION_DESDE -- el resto queda en null
    en las 7 columnas nuevas (fuera de alcance de esta validación)."""
    aplica = pl.col(COL_VAL_FECHA) >= VALIDACION_DESDE
    en_alcance = df.filter(aplica)
    fuera_alcance = df.filter(~aplica)

    cols_nuevas = ["Ocurrencia_Identidad", "Ocurrencia_Email", "Ocurrencia_Telefono",
                  "Validacion_Identidad", "Validacion_Email", "Validacion_Telefono",
                  "Validacion_Final"]

    if en_alcance.height == 0:
        vacio = df.with_columns([
            pl.lit(None, dtype=pl.Int64).alias(c) if "Ocurrencia" in c
            else pl.lit(None, dtype=pl.Utf8).alias(c)
            for c in cols_nuevas
        ])
        return vacio

    d = en_alcance.with_row_index("_i").with_columns([
        pl.col(COL_VAL_FECHA).dt.truncate("1mo").alias("_mes"),
        _identidad_valida_lc().alias("_ok_cc"),
        _email_valido_lc().alias("_ok_mail"),
        _telefono_valido_lc().alias("_ok_tel"),
    ])

    d = d.with_columns([
        pl.when(pl.col("_ok_cc"))
          .then(pl.col("_ok_cc").cast(pl.Int64).sum().over(["_mes", COL_VAL_IDENTIDAD]))
          .alias("Ocurrencia_Identidad"),
        pl.when(pl.col("_ok_mail"))
          .then(pl.col("_ok_mail").cast(pl.Int64).sum().over(["_mes", COL_VAL_EMAIL]))
          .alias("Ocurrencia_Email"),
        pl.when(pl.col("_ok_tel"))
          .then(pl.col("_ok_tel").cast(pl.Int64).sum().over(["_mes", COL_VAL_TELEFONO]))
          .alias("Ocurrencia_Telefono"),
    ])

    # Sin hora en esta tabla: el desempate Primer/Repetido usa Fecha + lead_id
    # (estable entre corridas, ya que lead_id es un hash determinístico).
    d = (d.sort([COL_VAL_FECHA, "lead_id"])
          .with_columns([
              pl.col("_ok_cc").cast(pl.Int64).cum_sum().over(["_mes", COL_VAL_IDENTIDAD]).alias("_p_cc"),
              pl.col("_ok_mail").cast(pl.Int64).cum_sum().over(["_mes", COL_VAL_EMAIL]).alias("_p_mail"),
              pl.col("_ok_tel").cast(pl.Int64).cum_sum().over(["_mes", COL_VAL_TELEFONO]).alias("_p_tel"),
          ])
          .sort("_i"))

    d = d.with_columns([
        _etiqueta_val("Ocurrencia_Identidad", "_p_cc", "_ok_cc").alias("Validacion_Identidad"),
        _etiqueta_val("Ocurrencia_Email", "_p_mail", "_ok_mail").alias("Validacion_Email"),
        _etiqueta_val("Ocurrencia_Telefono", "_p_tel", "_ok_tel").alias("Validacion_Telefono"),
    ])

    tres = [pl.col("Validacion_Identidad"), pl.col("Validacion_Email"), pl.col("Validacion_Telefono")]
    d = d.with_columns(
        pl.when(pl.any_horizontal([(c == LBL_REPETIDO_VAL).fill_null(False) for c in tres]))
          .then(pl.lit(LBL_REPETIDO_VAL))
          .when(pl.any_horizontal([(c == LBL_PRIMERO_VAL).fill_null(False) for c in tres]))
          .then(pl.lit(LBL_PRIMERO_VAL))
          .otherwise(pl.lit(LBL_UNICO_VAL))
          .alias("Validacion_Final")
    )

    aux = [c for c in d.columns if c.startswith("_")]
    d = d.drop(aux)

    fuera_alcance = fuera_alcance.with_columns([
        pl.lit(None, dtype=pl.Int64).alias(c) if "Ocurrencia" in c
        else pl.lit(None, dtype=pl.Utf8).alias(c)
        for c in cols_nuevas
    ])

    return pl.concat([d, fuera_alcance], how="vertical").sort("Fecha", "fuente", "source_row_id")


def filtrar_repetidos_contact_details(df: pl.DataFrame) -> pl.DataFrame:
    """Descarta del consolidado los leads de fuente=contact_details marcados
    'Registro Repetido' por agregar_validacion_registros(). Solo aplica desde
    VALIDACION_DESDE (antes de esa fecha Validacion_Final viene en null, así
    que no hay nada que excluir ahí). Clever y Referidos no se tocan."""
    excluir = (
        (pl.col("fuente") == "contact_details")
        & (pl.col("Validacion_Final") == "Registro Repetido")
    ).fill_null(False)

    antes = df.height
    salida = df.filter(~excluir)
    print(f"\nDuplicados de Contact Details (Validacion_Final, desde {VALIDACION_DESDE}): "
          f"-{antes - salida.height:,} filas 'Registro Repetido' excluidas del consolidado "
          f"({salida.height:,} filas quedan)")
    return salida


def resumen_validacion_lc(df: pl.DataFrame) -> None:
    con_validacion = df.filter(pl.col("Validacion_Final").is_not_null())
    print(f"\nValidación de registros (Fecha >= {VALIDACION_DESDE}): "
          f"{con_validacion.height:,} de {df.height:,} filas en alcance")
    if con_validacion.height == 0:
        return
    print(con_validacion.group_by("Validacion_Final").len().sort("len", descending=True))
    for col in ("Validacion_Identidad", "Validacion_Email", "Validacion_Telefono"):
        no_comparables = con_validacion.filter(pl.col(col).is_null()).height
        print(f"  {col:24} {no_comparables:>9,} no comparables")


# ──────────────────────────────────────────────────────────────────────────
# Orquestación
# ──────────────────────────────────────────────────────────────────────────
def construir_consolidado(
    path_cd: Path = PATH_CONTACT_DETAILS,
    path_clever: Path = PATH_CLEVER,
    path_referidos: Path = PATH_REFERIDOS,
    path_calendario: Path = PATH_CALENDARIO,
) -> pl.DataFrame:
    calendario = pl.scan_parquet(path_calendario).select(
        _a_fecha("Fecha").alias("Fecha"), "Cohorte_Fecha", "Cohorte_Txt"
    ).unique(subset="Fecha")

    partes: list[pl.LazyFrame] = []
    if path_cd is not None and Path(path_cd).exists():
        partes.append(cargar_contact_details(Path(path_cd)))
    if path_clever is not None and Path(path_clever).exists():
        partes.append(cargar_clever(Path(path_clever), HOJA_CLEVER))
    if path_referidos is not None and Path(path_referidos).exists():
        partes.append(cargar_referidos(Path(path_referidos), HOJA_REFERIDOS))

    if not partes:
        raise FileNotFoundError("No se encontró ninguna de las tres fuentes.")

    unido = pl.concat([p.select(ESQUEMA_CANONICO) for p in partes], how="vertical")
    if DIAGNOSTICO_EXCLUIDOS:
        reporte_excluidos(unido)
    aperturas = cargar_aperturas()
    df = marcar_duplicados(enriquecer(unido, calendario, aperturas).collect())
    df = agregar_validacion_registros(df)
    df = filtrar_repetidos_contact_details(df)
    _reporte_aperturas(df, aperturas)
    return hom.agregar_origen_homologado(hom.homologar_canal(df, "Canal", reportar=False)[0])


def _reporte_aperturas(df: pl.DataFrame, aperturas: pl.DataFrame) -> None:
    """Qué programas de los leads no cruzaron con la matriz de aperturas, en
    cohortes que SÍ están en las hojas. Son los que hay que mapear a mano."""
    if aperturas.is_empty():
        return
    cohortes = set(aperturas["Cohorte_Fecha"].to_list())
    sin_cruce = (df.filter(pl.col("Cohorte_Fecha").is_in(list(cohortes))
                           & (pl.col("Programa_Activo") == "Sin Info"))
                   .group_by("Programa").agg(pl.len().alias("leads"))
                   .sort("leads", descending=True))
    print("\nProgramas sin cruce contra la matriz de aperturas "
          "(cohorte dentro de 2024-2026):")
    if sin_cruce.is_empty():
        print("  ninguno — todos los programas cruzaron")
    else:
        print(f"  {sin_cruce.height} programas / "
              f"{sin_cruce['leads'].sum():,} leads quedan en 'Sin Info'")
        with pl.Config(tbl_rows=50, fmt_str_lengths=60):
            print(sin_cruce)
        print("  -> agrégalos a ALIAS_PROGRAMAS si son el mismo programa "
              "escrito distinto")


def resumen(df: pl.DataFrame) -> None:
    print(f"\nFilas totales: {df.height:,}")
    print("\nPor fuente:")
    print(df.group_by("fuente").len().sort("fuente"))
    print("\nPor año y fuente:")
    print(df.group_by("Anio", "fuente").len().sort("Anio", "fuente"))
    sin_cohorte = df.filter(pl.col("Cohorte_Fecha").is_null()).height
    sin_programa = df.filter(pl.col("Programa").is_null()).height
    print(f"\nSin cohorte (fecha fuera del Calendario): {sin_cohorte:,}")
    print(f"Sin programa: {sin_programa:,}")
    print(f"lead_id duplicados: {df.height - df['lead_id'].n_unique():,}")

    print("\nEstado — llave por fuente:")
    for fuente, campos in CAMPOS_DUPLICADO.items():
        print(f"  {fuente:16} {' + '.join(campos) if campos else '(no se deduplica)'}")
    print(df.group_by("fuente", "Estado").len().sort("fuente", "Estado"))
    sin_llave = df.filter(pl.col("dedup_key").is_null()).height
    print(f"  filas sin llave (les falta algún campo, quedan como Unico): {sin_llave:,}")
    if sin_llave:
        print(df.filter(pl.col("dedup_key").is_null())
                .group_by("fuente").len().sort("fuente"))
    print("\nPrograma activo en su cohorte:")
    print(df.group_by("Programa_Activo").len().sort("len", descending=True))

    top = (df.filter(pl.col("Estado") == "Duplicado")
             .group_by("dedup_key").len().sort("len", descending=True).head(5))
    if top.height:
        print("  llaves con más repeticiones:")
        print(top)

    resumen_validacion_lc(df)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cd", default=str(PATH_CONTACT_DETAILS))
    ap.add_argument("--clever", default=str(PATH_CLEVER))
    ap.add_argument("--referidos", default=str(PATH_REFERIDOS))
    ap.add_argument("--calendario", default=str(PATH_CALENDARIO))
    ap.add_argument("--salida", default=str(PATH_SALIDA))
    args = ap.parse_args()

    df = construir_consolidado(
        Path(args.cd), Path(args.clever), Path(args.referidos), Path(args.calendario)
    )
    resumen(df)

    Path(args.salida).parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(args.salida)
    print(f"\nGuardado en: {args.salida}")