"""
Silver — Pauta (Facebook, Google, LinkedIn, Tiktok)

Recrea EN PYTHON las columnas calculadas de cada canal. La TRM sale ahora de un
Excel centralizado (Estandarizacion_TRM.xlsx); la bolsa de IVA/CAC sigue
saliendo de la hoja Config del Excel de cada canal. Un parquet por canal (no
consolida).

=====================================================================
CAMBIO en esta versión: TRM centralizada
=====================================================================
Antes cada canal leía su propia hoja "TRM" dentro de su Excel
(Facebook.xlsx!TRM, Google.xlsx!TRM, ...). Eso permitía que los canales
divergieran entre sí y que un mes quedara sin convertir en un canal y no en
otro. Ahora la TRM se lee UNA sola vez de RUTA_TRM (Estandarizacion_TRM.xlsx,
hoja Hoja1, columna COL_TRM) y la comparten los cuatro canales.

OJO: esa hoja trae tres columnas numéricas — 'TRM', 'COP Meta' y 'COP'. La que
corresponde a esta conversión es 'TRM' (COL_TRM); verificado contra los silver
previos: junio 2026 = 195.1833 reconstruido desde los parquets coincide exacto
con la columna 'TRM' del Excel.

La hoja "TRM" de los Excel de canal YA NO SE LEE. Si algún canal la sigue
teniendo, queda ignorada.

Los meses sin TRM ya no fallan en silencio: se avisan por consola al cargar el
Excel (meses con la celda vacía) y por canal al calcular (filas que quedaron
sin 'Importe gastado (COP)' teniendo coste). Ese aviso es lo que delata un mes
sin convertir antes de que llegue a los tableros.

=====================================================================
Datos crudos de campaña: vienen del Bronze, no del Excel
=====================================================================
  - Las filas crudas (Fecha, campaña, coste, métricas) se leen de
    <Canal>_Bronze.parquet en DIR_BRONZE (lo que escribe bronze.py V2).
  - La hoja Config sigue leyéndose del Excel original de cada canal
    (DIR_CANALES) porque el Bronze no la trae — es tabla de configuración,
    no datos de campaña.

=====================================================================
CAMBIO: columnas de fecha/coste faltantes en el Bronze ya no tumban
el script — se avisan y se omite ese canal
=====================================================================
Antes, si al Bronze de un canal le faltaba la columna de fecha o de coste
esperada en COL_BRONZE, leer_silver() lanzaba KeyError y el proceso moría
ahí mismo, sin generar el Silver de los canales que venían después en la
lista CANALES. Pasó con Tiktok: su Bronze no trae columna de fecha ("Día"),
así que el aviso por consola es real y hay que resolverlo en el Bronze (o
corregir COL_BRONZE["Tiktok"]["fecha"] si la fecha viene con otro nombre) —
pero mientras tanto el resto de canales (Facebook, Google, LinkedIn) sí
deben terminar de procesarse. Ahora ese caso se trata igual que "falta el
archivo Bronze": aviso por stderr + se omite el canal, sin abortar el resto.

=====================================================================
Programa: VLOOKUP exacto contra Config!I:J (reemplaza la cascada de substring)
=====================================================================
La fórmula real de "Programa" en LOS CUATRO canales (confirmado leyendo las
fórmulas vivas de los 4 Excel, no una versión vieja/pegada por July) es
IDÉNTICA en estructura:

    =IFERROR(VLOOKUP($<col_campaña><fila>,Config!$I:$J,2,0),"<fallback>")

Es decir: búsqueda EXACTA (no substring) del nombre de campaña contra una
tabla de dos columnas (Campaña -> Programa) que vive en la hoja "Config" de
CADA Excel de canal (no es substring/ENCONTRAR como se creía antes -- esa
lógica era de una versión vieja de los Excel que ya no está vigente).

Columna de campaña por canal (columna del propio Excel, valores tal como
llegan de Bronze):
  - Facebook: "Nombre de la campaña"   | fallback: ""   (cadena vacía)
  - Google:   "Campaña"                | fallback: "SIN CLASIFICAR" (MAYÚSCULAS)
  - Tiktok:   "Nombre de la campaña"   | fallback: ""   (cadena vacía)
  - LinkedIn: "Nombre de la campaña"   | fallback: ""   (cadena vacía)

VALIDADO 1:1 contra el valor cacheado de Excel (data_only=True, o sea lo que
Excel realmente calculó la última vez que abrió el archivo): recorriendo TODAS
las filas con campaña no nula de los 4 Excel (53,122 Facebook + 39,364 Google +
4,393 Tiktok + 272 LinkedIn = 97,151 filas), un match EXACTO (case-sensitive,
solo con strip() de espacios) contra Config!I:J reproduce el valor cacheado de
Excel el 100% de las veces, en los 4 canales. No hace falta comparación
case-insensitive ni ningún fallback intermedio.

Nota histórica: Facebook trae 7,183 filas viejas (2021-06 a 2023-01) sin
columna de campaña (eran totales mensuales por programa, de antes de que se
trackeara a nivel de campaña) con "Programa" tecleado a mano en el Excel.
Como Bronze no trae esas filas con campaña (son None), tanto la cascada vieja
como este VLOOKUP exacto las mandan al fallback -- comportamiento sin cambios
para ese caso, ya problemático desde antes de este cambio.

Derivadas:
    Mes, Año, Dia            de la fecha de la fila
    Importe gastado (COP)    = Coste_moneda_original * TRM[Mes, Año]   (TRM centralizada)
    Importe + IVA COP        = Importe_COP * CAC_bolsa[Mes,Año] / Σ Importe_COP[Mes,Año]
    Programa                 = reglas de substring en cascada (ver arriba)
Canal viene fijo por config.

Fórmulas originales de inversión (referencia):
    IG  = $Coste * SUMIFS(TRM!C, TRM!A=Mes, TRM!B=Año)
    IVA = ( IG * SUMIFS(Config!CAC, Config!Mes=Mes, Config!Año=Año) )
          / SUMIFS(IG_col, Mes_col=Mes, Año_col=Año)
    -> reparte la bolsa "Inversión CAC Real" del mes entre las filas del mes,
       proporcional al gasto en COP de cada fila.
"""

import sys
import re
from pathlib import Path

import openpyxl
import polars as pl

# ============================ CONFIG ============================
DIR_CANALES = "./"             # Excel originales — SOLO para la hoja Config (CAC/IVA)
DIR_BRONZE = "./Bronze/Pauta"  # <Canal>_Bronze.parquet — datos crudos de campaña (así los escribe bronze.py V2)
RUTA_SALIDA = "./Silver"       # un parquet por canal: <Canal>_Silver.parquet

# --- TRM centralizada: ya NO se lee la hoja TRM de cada Excel de canal ---
RUTA_TRM = "./Estandarizacion_TRM.xlsx"
HOJA_TRM = "Hoja1"
COL_TRM = "TRM"                # ojo: la hoja también trae 'COP Meta' y 'COP', que NO son esto

MESES_NUM = {1:"Enero",2:"Febrero",3:"Marzo",4:"Abril",5:"Mayo",6:"Junio",
             7:"Julio",8:"Agosto",9:"Septiembre",10:"Octubre",11:"Noviembre",12:"Diciembre"}

CANALES = ["Facebook", "Google", "LinkedIn", "Tiktok"]

# canal -> (archivo excel para Config/CAC, hoja) — AJUSTAR si cambiaron de nombre/ubicación
FUENTES_TRM_CONFIG = {
    "Facebook": ("Facebook.xlsx", "Facebook General"),
    "Google":   ("Google.xlsx",   "Google General"),
    "LinkedIn": ("LinkedIn.xlsx", "LinkedIn General"),
    "Tiktok":   ("Tiktok.xlsx",   "Tiktok General"),
}

# canal -> columnas del Bronze (fecha, coste en moneda original, nombre de campaña).
# bronze.py V2 renombra "Date"/"Campaign name" de vuelta a "Día"/"Nombre de la
# campaña" (o "Campaña" en Google) para los 3 canales que procesa, así que el
# bronze final siempre queda en español.
# CONFIRMADO 19/08: Tiktok.xlsx no tiene columna "Día" — su fecha viene en
# "Por día" (datetime real, verificado contra el Excel). Ya corregido abajo.
COL_BRONZE = {
    "Facebook": {"fecha": "Día",                                    "coste": "Importe gastado (MXN)", "campana": "Nombre de la campaña"},
    "Google":   {"fecha": "Día",                                    "coste": "Coste",                 "campana": "Campaña"},
    "LinkedIn": {"fecha": "Fecha de inicio (huso horario de UTC)",  "coste": "Gasto total",            "campana": "Nombre de la campaña"},
    "Tiktok":   {"fecha": "Por día",                                "coste": "Coste",                 "campana": "Nombre de la campaña"},
}
# ===============================================================


def _norm(c):
    return str(c).replace("\xa0", " ").strip()


def _num(expr):
    """Texto tipo '1.182,82' o '1182.82' -> Float64. Quita separador de miles."""
    s = expr.cast(pl.Utf8).str.strip_chars().str.replace_all(r"\s", "")
    # si tiene coma decimal (formato es-CO): quita puntos de miles, coma -> punto
    con_coma = s.str.contains(",")
    s = pl.when(con_coma).then(s.str.replace_all(r"\.", "").str.replace(",", ".", literal=True)) \
          .otherwise(s)
    return s.replace("", None).cast(pl.Float64, strict=False)


# ---------------------------------------------------------------------
# Campaña -> Programa: VLOOKUP exacto contra Config!I:J de cada Excel
# ---------------------------------------------------------------------
# columna I:1-based -> 9, columna J -> 10 (mismas en los 4 Excel).
COL_CONFIG_PROGRAMA_DESDE = 9
COL_CONFIG_PROGRAMA_HASTA = 10

# canal -> valor que devuelve el IFERROR cuando la campaña no está en la
# tabla Config!I:J (idéntico al fallback literal de la fórmula real).
FALLBACK_PROGRAMA = {
    "Facebook": "",
    "Google":   "SIN CLASIFICAR",
    "Tiktok":   "",
    "LinkedIn": "",
}


# Campañas que todavía NO están en la hoja Config del Excel de su canal.
#
# El mapeo Campaña -> Programa se mantiene en Config!I:J, en SharePoint. Hasta
# que alguien agregue ahí una campaña nueva, sus filas caen al
# FALLBACK_PROGRAMA del canal y la inversión no queda atribuida.
#
# Esto NO reemplaza al Excel, lo complementa: el Excel SIEMPRE gana. Cuando la
# campaña se agregue allá, la línea de acá queda inerte, el log lo avisa y se
# puede borrar.
#
# Agregadas el 27-nov-2026 a pedido del equipo. Ninguna de las dos aparecía aún
# en los datos de Facebook, así que es preventivo: quedan bien atribuidas desde
# su primera fila.
EXTRA_MAPA_PROGRAMA: dict[str, dict[str, str]] = {
    "Facebook": {
        "Leads_FB__Esp_Economia_Social_alta_intencion": "Campañas Generales",
        "Leads_Facebook_general_alta_intencion": "Campañas Generales",
    },
}


def cargar_mapa_programa(wb, canal: str | None = None) -> dict:
    """Config!I:J de un Excel de canal ya abierto -> {campaña: Programa}.
    Primera fila con ambas columnas no nulas gana en caso de campaña
    repetida (mismo criterio que VLOOKUP con rango sin ordenar: se queda con
    la primera coincidencia de arriba hacia abajo).

    Con `canal`, se suman las campañas de EXTRA_MAPA_PROGRAMA que el Excel
    todavía no tenga. El Excel manda: no se pisa nada que venga de Config.
    """
    ws = wb["Config"]
    mapa = {}
    for fila in ws.iter_rows(min_row=2, min_col=COL_CONFIG_PROGRAMA_DESDE,
                             max_col=COL_CONFIG_PROGRAMA_HASTA, values_only=True):
        campana, programa = fila
        if campana is None or programa is None:
            continue
        clave = str(campana).strip()
        mapa.setdefault(clave, programa)

    for campana, programa in (EXTRA_MAPA_PROGRAMA.get(canal or "") or {}).items():
        if campana in mapa:
            print(f"      [ok] '{campana}' ya esta en Config!I:J -> "
                  f"{mapa[campana]!r}; se puede borrar de EXTRA_MAPA_PROGRAMA")
        else:
            mapa[campana] = programa
            print(f"      [extra] '{campana}' -> {programa!r} "
                  f"(todavia no esta en Config!I:J)")
    return mapa


def _aplicar_programa_por_campana(df, canal, col_campana, mapa_programa):
    """Calcula 'Programa' con un match EXACTO (case-sensitive, con strip())
    del nombre de campaña contra `mapa_programa` (Config!I:J de ese canal),
    igual que =VLOOKUP($campaña,Config!$I:$J,2,0). Si no hay coincidencia,
    cae al fallback literal de ese canal (ver FALLBACK_PROGRAMA)."""
    fallback = FALLBACK_PROGRAMA.get(canal, "")
    if col_campana not in df.columns:
        print(f"  [aviso] {canal}: no encontré la columna de campaña '{col_campana}' "
              f"en el Bronze; Programa quedará vacío", file=sys.stderr)
        return df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("Programa"))

    clave = pl.col(col_campana).cast(pl.Utf8).str.strip_chars()
    return df.with_columns(
        clave.replace_strict(mapa_programa, default=pl.lit(fallback), return_dtype=pl.Utf8)
             .alias("Programa")
    )


def cargar_trm_global(ruta=RUTA_TRM, hoja=HOJA_TRM, col_trm=COL_TRM):
    """
    TRM por (mes, año) desde el Excel centralizado (Estandarizacion_TRM.xlsx),
    en vez de la hoja TRM de cada Excel de canal. Se lee UNA vez y la comparten
    los cuatro canales, así no vuelven a divergir entre sí.

    La hoja trae tres columnas numéricas ('TRM', 'COP Meta', 'COP'); la que
    aplica a esta conversión es la que indique COL_TRM.

    Los meses con la celda vacía se avisan por consola: son los que van a dejar
    filas sin 'Importe gastado (COP)'.

    Devuelve {(mes_minuscula, año): trm}.
    """
    ruta = Path(ruta)
    if not ruta.exists():
        print(f"  [aviso] falta {ruta}; ningún canal tendrá 'Importe gastado (COP)'",
              file=sys.stderr)
        return {}

    wb = openpyxl.load_workbook(str(ruta), data_only=True, read_only=True)
    if hoja not in wb.sheetnames:
        wb.close()
        raise KeyError(f"{ruta.name}: no existe la hoja '{hoja}'. Hojas: {wb.sheetnames}")
    ws = wb[hoja]
    filas = ws.iter_rows(values_only=True)
    hdr = [_norm(c) if c is not None else "" for c in next(filas)]
    for c in ("Mes", "Año", col_trm):
        if c not in hdr:
            wb.close()
            raise KeyError(f"{ruta.name}/{hoja}: falta la columna '{c}'. Encabezados: {hdr}")
    im, ia, it = hdr.index("Mes"), hdr.index("Año"), hdr.index(col_trm)

    d, sin_valor = {}, []
    for r in filas:
        if max(im, ia, it) >= len(r):
            continue
        mes, ano, trm = r[im], r[ia], r[it]
        if mes is None or ano is None:
            continue
        if trm is None:
            sin_valor.append(f"{_norm(mes)} {int(ano)}")
            continue
        d[(_norm(mes).lower(), int(ano))] = float(trm)
    wb.close()

    if sin_valor:
        print(f"  [aviso] {ruta.name}: {len(sin_valor)} meses sin '{col_trm}' "
              f"(esas filas quedarán sin COP): {', '.join(sin_valor)}", file=sys.stderr)
    print(f"  TRM: {len(d)} meses cargados de {ruta.name} (columna '{col_trm}')")
    return d


def _cols_cac_desde_formula(ruta, hoja):
    """Lee la fórmula 'Importe + IVA COP' y saca las columnas de Config que usa:
    SUMIFS(Config!bolsa, Config!mes, ..., Config!año, ...). Devuelve (bolsa,mes,año)
    como letras, o None si no la encuentra."""
    wbf = openpyxl.load_workbook(ruta, data_only=False, read_only=True)
    ws = wbf[hoja]
    hdr = [_norm(c.value) for c in ws[1]]
    if "Importe + IVA COP" not in hdr:
        wbf.close(); return None
    cl = ws.cell(row=1, column=hdr.index("Importe + IVA COP") + 1).column_letter
    formula = ws[f"{cl}2"].value
    wbf.close()
    if not isinstance(formula, str):
        return None
    m = re.search(r"SUMIFS\(Config!\$([A-Z]+):\$[A-Z]+,Config!\$([A-Z]+):\$[A-Z]+,[^,]+,Config!\$([A-Z]+)", formula)
    return m.groups() if m else None


def cargar_cac(wb, ruta, hoja):
    """Bolsa 'Inversión CAC Real' por (Mes, Año). Usa las columnas EXACTAS que
    referencia la fórmula del archivo (varían: Facebook AG/AH/AI, Google AJ/AK/AL).
    El mes en esa tabla va en minúscula y a veces abreviado ('agost'); se compara
    por prefijo de 3 letras para tolerarlo."""
    from openpyxl.utils import column_index_from_string as _ci
    cols = _cols_cac_desde_formula(ruta, hoja)
    ws = wb["Config"]
    if cols is None:
        return {}
    ib, im, ia = (_ci(c) - 1 for c in cols)
    d = {}
    for r in ws.iter_rows(min_row=2, values_only=True):
        if max(ib, im, ia) >= len(r):
            continue
        mes, ano, bolsa = r[im], r[ia], r[ib]
        if mes is None or ano is None or bolsa is None:
            continue
        d[(_norm(mes).lower()[:3], int(ano))] = float(bolsa)
    return d


def leer_silver(canal, trm):
    """
    Construye el Silver de un canal. 'trm' viene ya cargada por
    cargar_trm_global() y es compartida por todos los canales — el Excel del
    canal solo se abre para la hoja Config (bolsa de CAC/IVA).

    Si al Bronze del canal le falta la columna de fecha o de coste esperada
    en COL_BRONZE, se avisa por consola y se devuelve None (se omite el
    canal) en vez de tumbar todo el script — igual que cuando falta el
    archivo Bronze completo.
    """
    cols = COL_BRONZE[canal]
    ruta_bronze = Path(DIR_BRONZE) / f"{canal}_Bronze.parquet"
    if not ruta_bronze.exists():
        print(f"  [aviso] falta {ruta_bronze}, se omite {canal}", file=sys.stderr)
        return None

    crudo = pl.read_parquet(ruta_bronze)
    crudo = crudo.rename({c: _norm(c) for c in crudo.columns})

    col_fecha, col_coste, col_campana = cols["fecha"], cols["coste"], cols["campana"]
    if col_fecha not in crudo.columns:
        print(f"  [aviso] {canal}: falta la columna de fecha '{col_fecha}' en {ruta_bronze} "
              f"(columnas disponibles: {crudo.columns}); se omite {canal}. Corrige "
              f"COL_BRONZE['{canal}']['fecha'] si la fecha viene con otro nombre, o agrégala "
              f"al Bronze.", file=sys.stderr)
        return None
    if col_coste not in crudo.columns:
        print(f"  [aviso] {canal}: falta la columna de coste '{col_coste}' en {ruta_bronze} "
              f"(columnas disponibles: {crudo.columns}); se omite {canal}.", file=sys.stderr)
        return None

    # La TRM ya viene cargada del Excel centralizado; del Excel del canal se
    # saca la bolsa de CAC/IVA y la tabla Campaña->Programa (hojas Config).
    archivo_excel, hoja = FUENTES_TRM_CONFIG[canal]
    ruta_excel = Path(DIR_CANALES) / archivo_excel
    if not ruta_excel.exists():
        print(f"  [aviso] falta {ruta_excel} (hoja Config); {canal} quedará sin "
              f"'Importe + IVA COP' y sin tabla de Programa (todo al fallback)",
              file=sys.stderr)
        cac, mapa_programa = {}, {}
    else:
        wb = openpyxl.load_workbook(str(ruta_excel), data_only=True, read_only=True)
        cac = cargar_cac(wb, str(ruta_excel), hoja)
        mapa_programa = cargar_mapa_programa(wb, canal)
        wb.close()

    # Fecha, Mes, Año, Dia
    df = crudo.with_columns(
        pl.col(col_fecha).str.slice(0, 19)
          .str.strptime(pl.Datetime, "%Y-%m-%d %H:%M:%S", strict=False)
          .fill_null(pl.col(col_fecha).str.slice(0, 10).str.strptime(pl.Datetime, "%Y-%m-%d", strict=False))
          .dt.date().alias("Fecha")
    )
    df = df.with_columns([
        pl.col("Fecha").dt.day().alias("Dia"),
        pl.col("Fecha").dt.month().replace_strict(MESES_NUM, default=None).alias("Mes"),
        pl.col("Fecha").dt.year().alias("Año"),
    ])

    # Importe gastado (COP) = coste * TRM[mes,año]
    df = df.with_columns(_num(pl.col(col_coste)).alias("_coste"))
    trm_expr = pl.struct(["Mes", "Año"]).map_elements(
        lambda s: trm.get((str(s["Mes"]).lower(), s["Año"])) if s["Mes"] and s["Año"] else None,
        return_dtype=pl.Float64)
    df = df.with_columns((pl.col("_coste") * trm_expr).alias("Importe gastado (COP)"))

    # Aviso temprano: filas con coste pero sin TRM de su mes -> quedan sin COP.
    # Es lo que delata un mes sin convertir ANTES de que llegue a los tableros.
    sin_trm = (df.filter(pl.col("Importe gastado (COP)").is_null() & pl.col("_coste").is_not_null())
                 .group_by(["Año", "Mes"]).agg(pl.len().alias("filas")).sort(["Año", "Mes"]))
    if sin_trm.height:
        detalle = ", ".join(f"{m} {a} ({n} filas)" for a, m, n in sin_trm.rows())
        print(f"  [aviso] {canal}: sin TRM para {detalle} — esas filas quedan sin COP. "
              f"Agrega esos meses en {Path(RUTA_TRM).name} y vuelve a correr.", file=sys.stderr)

    # Importe + IVA COP = IG * CAC[mes,año] / Σ IG[mes,año]
    tot = df.group_by(["Mes", "Año"]).agg(pl.col("Importe gastado (COP)").sum().alias("_tot_ig"))
    df = df.join(tot, on=["Mes", "Año"], how="left")
    cac_expr = pl.struct(["Mes", "Año"]).map_elements(
        lambda s: cac.get((str(s["Mes"]).lower()[:3], s["Año"])) if s["Mes"] and s["Año"] else None,
        return_dtype=pl.Float64)
    df = df.with_columns(cac_expr.alias("_cac"))
    df = df.with_columns(
        pl.when((pl.col("_tot_ig").is_not_null()) & (pl.col("_tot_ig") != 0))
          .then(pl.col("Importe gastado (COP)") * pl.col("_cac") / pl.col("_tot_ig"))
          .otherwise(None)
          .alias("Importe + IVA COP")
    )

    df = df.with_columns(pl.lit(canal).alias("Canal"))
    df = _aplicar_programa_por_campana(df, canal, col_campana, mapa_programa)

    calc = ["Fecha", "Mes", "Año", "Dia", "Programa", "Importe gastado (COP)", "Importe + IVA COP"]
    crudas = [c for c in crudo.columns if c not in calc and c != "_coste"]
    df = df.select(crudas + [c for c in calc if c in df.columns])

    fallback = FALLBACK_PROGRAMA.get(canal, "")
    sin_clasificar = df.filter(
        pl.col("Programa").is_null() | (pl.col("Programa") == fallback)
    ).height
    print(f"  {canal}: {df.height:,} filas | IG COP suma {df['Importe gastado (COP)'].sum():,.0f} | "
          f"IVA suma {df['Importe + IVA COP'].sum():,.0f} | Programa: VLOOKUP exacto contra "
          f"Config!I:J ({len(mapa_programa):,} campañas mapeadas) | "
          f"sin match (fallback {fallback!r}): {sin_clasificar:,}")
    return df


Path(RUTA_SALIDA).mkdir(parents=True, exist_ok=True)

# TRM centralizada: se carga UNA vez y la comparten los cuatro canales
TRM = cargar_trm_global()

for canal in CANALES:
    df = leer_silver(canal, TRM)
    if df is None:
        continue
    salida = str(Path(RUTA_SALIDA) / f"{canal}_Silver.parquet")
    df.write_parquet(salida)
    print(f"    -> {salida}")

print("\n¡Silver de pauta listo!")