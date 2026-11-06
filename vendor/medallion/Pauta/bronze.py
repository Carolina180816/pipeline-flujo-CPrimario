"""
Bronze — Pauta (Facebook, Google, Tiktok)

Versión con Excel separado por canal, ya con encabezados en español.
A diferencia de la primera versión, aquí se SELECCIONAN solo los campos
crudos y se DESCARTAN los que silver.py recalcula, para que el dato viejo
del Excel no interfiera con el nuevo cálculo:

  - Programa                  -> silver.py la recalcula (reglas de substring
                                  en cascada sobre el nombre de campaña)
  - Canal                     -> silver.py la fija por config (pl.lit(canal))
  - Mes, Año                  -> silver.py las deriva de la fecha
  - Dia (día del mes, SOLO en Google) -> silver.py la deriva de la fecha;
                                  OJO: es distinta de "Día" (la fecha completa),
                                  que sí es cruda y se conserva
  - Importe gastado (COP)     -> silver.py la recalcula con la TRM centralizada
  - Importe + IVA COP         -> silver.py la recalcula con la bolsa CAC/IVA

CH, Nivel Academico y Llave NO los toca silver.py (no aparecen en su lógica
de cálculo), así que se conservan tal cual vienen del Excel.

Este script:
  1. Lee el Excel de cada canal.
  2. Selecciona solo los campos crudos definidos en CAMPOS (avisa en
     consola cualquiera que falte en el archivo).
  3. Descarta filas completamente vacías.
  4. Guarda un parquet por canal.
"""

import polars as pl
from pathlib import Path

# ============================ CONFIG ============================
RUTA_SALIDA = "./Bronze/Pauta"

# (canal, archivo, hoja) — AJUSTAR nombres/rutas y hoja si no coinciden
FUENTES = {
    "Facebook": ("./Facebook.xlsx", "Facebook General"),
    "Google":   ("./Google.xlsx",   "Google General"),
    "Tiktok":   ("./Tiktok.xlsx",   "Tiktok General"),
}

# Campos crudos a conservar por canal (sin los que silver.py recalcula)
CAMPOS = {
    "Facebook": [
        "Nombre de la cuenta", "Nombre de la campaña", "Día",
        "Entrega de la campaña", "Alcance", "Clientes potenciales", "Divisa",
        "Costo por cliente potencial", "Importe gastado (MXN)", "Impresiones",
        "Clics en el enlace", "Clics (todos)", "Inicio del informe",
        "Fin del informe", "CH", "Nivel Academico", "Llave",
    ],
    "Google": [
        "Campaña", "Estado de la campaña", "Tipo de campaña",
        "Subtipo de campaña", "Etiquetas en la campaña",
        "Estrategia de puja de la campaña",
        "Tipo de estrategia de puja de la campaña",
        "Enlaces de sitio de la campaña: activos",
        "Enlaces de sitio de la campaña: rechazados",
        "Números de teléfono de la campaña: activos",
        "Números de teléfono de la campaña: rechazados",
        "Aplicaciones de la campaña: activas",
        "Aplicaciones de la campaña: rechazadas",
        "Nivel de las aplicaciones de la campaña",
        "Ajuste de la puja para ordenadores de la campaña",
        "Ajuste de la puja por móviles de la campaña",
        "Ajuste de la puja para tablets de la campaña",
        "Día", "Clics", "Impr.", "CTR", "Código de moneda", "CPC medio",
        "Coste", "% de impr. (parte sup. abs.)", "% de impr. (parte sup.)",
        "Conversiones", "Conv. post-impresión", "Coste/conv.",
        "Tasa de conv.", "CH", "Nivel Academico", "Llave",
    ],
    "Tiktok": [
        "Nombre de la cuenta", "Nombre de la campaña", "Id. de la campaña",
        "Presupuesto de campaña", "Tipo de campaña", "Por día",
        "ID de la cuenta", "Campaign Budget Type", "Coste", "Impresiones",
        "Clics (destino)", "CTR (destino)", "Alcance", "Conversiones",
        "Resultados", "Visualizaciones de vídeo",
        "Visualizaciones de vídeo de 2 segundos",
        "Visualizaciones de vídeo de 6 segundos",
        "Visualizaciones de vídeo al 100 %", "Visualizaciones de vídeo al 75 %",
        "Visualizaciones de vídeo al 50 %", "Visualizaciones de vídeo al 25 %",
        "Tiempo medio de reproducción por visualización de vídeo",
        "Tiempo medio de reproducción por usuario",
        "Tasa de visualizaciones con alto potencial de interacción de 6 s",
        "Tasa de visualizaciones con alto potencial de interacción de 15 s",
        "Visualización con alto potencial de interacción de 6 segundos",
        "Visualizaciones con alto potencial de interacción de 6 s (visualizaciones de pago)",
        "Visualizaciones con alto potencial de interacción de 6 s (interacciones de pago)",
        "Visualización con alto potencial de interacción de 15 segundos",
        "Visualizaciones con alto potencial de interacción de 15 s (visualizaciones de pago)",
        "Visualizaciones con alto potencial de interacción de 15 s (interacciones de pago)",
        "Clics (todo)", "CTR (todo)", "Clics en sonido",
        "Clics en el botón Dúo", "Clics en el botón Pegar",
        "Clics en el botón Usar sonido", "Clics en resultados de la búsqueda",
        "Clics en el ancla", "Tasa de Clics en el ancla", "Clics en hashtags",
        "Omisiones de anuncios", "Moneda", "CH", "Nivel Academico", "Llave",
        # OJO: este canal no traía columna de fecha en la lista que diste.
        # silver.py necesita "Día" para Tiktok (COL_BRONZE["Tiktok"]["fecha"]);
        # sin ella, leer_silver() va a tirar KeyError. Agrégala aquí si el
        # Excel sí la tiene con otro nombre.
    ],
}
# ===============================================================


def _norm(c: str) -> str:
    return str(c).replace("\xa0", " ").strip()


def leer_bronze(canal: str, archivo: str, hoja: str, campos: list[str]) -> pl.DataFrame:
    # infer_schema_length=0 -> todo texto: evita choques de tipo entre filas
    df = pl.read_excel(archivo, sheet_name=hoja, infer_schema_length=0)
    df = df.rename({c: _norm(c) for c in df.columns})

    disponibles = [c for c in campos if c in df.columns]
    faltantes = [c for c in campos if c not in df.columns]
    if faltantes:
        print(f"  {canal}: {len(faltantes)} campo(s) esperados pero NO encontrados en el Excel:")
        for f in faltantes:
            print(f"      - {f}")

    df = df.select(disponibles)

    # limpieza mínima: strip y vacío -> null
    df = df.select([
        pl.col(c).cast(pl.Utf8).str.strip_chars().replace("", None).alias(c)
        for c in df.columns
    ])
    # descartar filas completamente vacías (cola de filas en blanco del Excel)
    df = df.filter(~pl.all_horizontal(pl.all().is_null()))

    print(f"  {canal}: {df.height:,} filas | {df.width} columnas")
    return df


Path(RUTA_SALIDA).mkdir(parents=True, exist_ok=True)
for canal, (archivo, hoja) in FUENTES.items():
    df = leer_bronze(canal, archivo, hoja, CAMPOS[canal])
    salida = str(Path(RUTA_SALIDA) / f"{canal}_Bronze.parquet")
    df.write_parquet(salida)
    print(f"    -> {salida}")

print("\n¡Bronze de pauta (v1, filtrado) listo!")