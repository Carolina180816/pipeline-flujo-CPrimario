#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
validar.py — contrasta lo publicado en Dana/ contra las fuentes de SharePoint.

Dos preguntas, que son distintas:

  1. ¿Las salidas de Dana/ se explican por los Excel de SharePoint de los que
     salieron? Se comparan conteos, rangos de fecha y totales. NO se exige
     igualdad exacta: el bronze filtra (p.ej. el filtro de Digital por
     Observaciones Financieras) y el silver valida, asi que una diferencia es
     esperable -- lo que importa es que sea EXPLICABLE y que se vea.

  2. ¿Quedo intacta alguna ruta RAIZ? Esas son las que lee el CAC y este flujo
     no debe tocarlas. Se compara la hora de modificacion de cada objeto raiz
     contra la ventana en que corrio el flujo: si cae adentro, lo escribio este
     flujo y hay que revisarlo.

Las fuentes de SharePoint se leen del WORKSPACE (es donde las dejo la etapa
su etapa, y son los mismos bytes que bajaron de SharePoint), asi que validar
no vuelve a bajar los ~756 MB.

USO
    python validar.py
    python validar.py --desde "2026-11-03 13:00" --hasta "2026-11-03 18:00"
"""

from __future__ import annotations

import argparse
import io
import sys
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import comun  # noqa: E402

# (etiqueta, excel en el workspace, hoja, key de la salida en Dana/, col fecha)
COMPARACIONES = [
    ("Matriculas Cohorte", "medallion/Consolidado Matrículas Cohorte.xlsx", "Hoja 1",
     ("matriculas", "silver_cohorte"), "Fecha_Contabilizacion"),
    ("Matriculas Mes", "medallion/Consolidado Matrículas Mes.xlsx", "Hoja1",
     ("matriculas", "silver_mes"), "Fecha_Contabilizacion"),
]

# Contact Details: tres Excel -> un solo parquet
CD_EXCELS = [
    ("medallion/ContactDetails_2024.xlsx", "Leads ContactDetails 2024"),
    ("medallion/ContactDetails_2025.xlsx", "Leads ContactDetails 2025"),
    ("medallion/ContactDetails_2026.xlsx", "Leads ContactDetails 2026"),
]

# Pauta: un Excel por canal, hoja "<Canal> General" -- asi los lee
# vendor/medallion/Pauta/bronze.py (FUENTES). Los tres canales salen de
# salidas.pauta.canales en config.yaml, no de una lista aparte.
PAUTA_HOJA = "{canal} General"

# La columna de coste CRUDA de cada canal, en su moneda. Importa aca porque es
# la que delata un mes sin TRM: si hay coste y no quedo 'Importe gastado (COP)',
# es que falta ese mes en Estandarizacion_TRM.xlsx. El silver lo avisa por
# stderr mientras corre, pero ese aviso se pierde en el log.
PAUTA_COL_COSTE = {
    "Facebook": "Importe gastado (MXN)",
    "Google":   "Coste",
    "Tiktok":   "Coste",
}

# Valor que toma 'Programa' cuando la campania no esta en Config!I:J de su
# Excel. Que sea > 0 es NORMAL y por eso se reporta sin fallar: Facebook
# arrastra ~7.183 filas viejas (2021-06 a 2023-01) que son totales mensuales
# por programa, de antes de que se trackeara a nivel de campania, y llegan al
# bronze sin nombre de campania.
PAUTA_FALLBACK_PROGRAMA = {"Facebook": "", "Google": "SIN CLASIFICAR", "Tiktok": ""}

# Rutas RAIZ que el flujo NO debe tocar (son las que lee el CAC y los otros
# consumidores). Relativas a aws.raiz.
#
# CUIDADO AL LEER EL RESULTADO: la deteccion es por hora de modificacion, y eso
# NO distingue quien escribio. Dos fuentes de falso positivo, las dos vistas el
# 3-nov-2026:
#
#   - Otros procesos programados caen en la misma ventana. El DAG del CAC
#     reescribe Gold/CAC/CAC_Prog_Canal_Mes_Dia.parquet TODOS los dias a las
#     14:31 UTC (se ve en Gold/CAC/_backups). Este flujo no tiene una sola
#     referencia a Gold/CAC.
#   - Un copy_object de restauracion mueve el LastModified aunque el contenido
#     sea el mismo.
#
# Asi que un "TOCADA" es una señal para ir a confirmar el ETag contra el valor
# previo (el backup), no una conclusion.
RUTAS_RAIZ = [
    "Bronze/Matriculas/Matriculas.parquet",
    "Bronze/Matriculas/Matriculas_Mes.parquet",
    "Silver/Matriculas/Matriculas_Validadas.parquet",
    "Silver/Matriculas/Matriculas_Mes_Validadas.parquet",
    "Bronze/Contact Details/Contact_Details_Consolidado.parquet",
    "Bronze/Contact Details/Historico_Leads.parquet",
    "Silver/Contact Details/Contact_Details_Consolidado.parquet",
    "Silver/Contact Details/Historico_Leads.parquet",
    "Gold/Metas/metas_canal.parquet",
    "Gold/Metas/Historico Metas.xlsx",
    "Gold/CAC/CAC_Prog_Canal_Mes_Dia.parquet",
    # Pauta: el DAG de Airflow (scripts/pauta/pauta_silver.py, desde
    # Landing/Costos) es OTRO pipeline y desde el 25-nov-2026 publica en
    # Bronze|Silver/Costos/. La raiz Bronze|Silver/Pauta/ quedo CONGELADA con
    # dato hasta el 27-oct; de ahi el CAC solo sigue leyendo LinkedIn, y los
    # tres canales vivos los toma de Dana/. Esta etapa publica en
    # Bronze|Silver/Pauta/Dana/ y no debe tocar nada de lo de abajo.
    "Bronze/Costos/Facebook_Bronze.parquet",
    "Bronze/Costos/Google_Bronze.parquet",
    "Bronze/Costos/Tiktok_Bronze.parquet",
    "Silver/Costos/Facebook_Silver.parquet",
    "Silver/Costos/Google_Silver.parquet",
    "Silver/Costos/Tiktok_Silver.parquet",
    "Bronze/Pauta/Facebook_Bronze.parquet",
    "Bronze/Pauta/Google_Bronze.parquet",
    "Bronze/Pauta/Tiktok_Bronze.parquet",
    "Silver/Pauta/Facebook_Silver.parquet",
    "Silver/Pauta/Google_Silver.parquet",
    "Silver/Pauta/Tiktok_Silver.parquet",
    "Silver/Pauta/LinkedIn_Silver.parquet",
]


def _leer_s3(cfg, s3, key_rel) -> pl.DataFrame:
    key = comun.key_completa(cfg, key_rel)
    obj = s3.get_object(Bucket=cfg["aws"]["bucket"], Key=key)
    return pl.read_parquet(io.BytesIO(obj["Body"].read()))


def _filas_excel(ruta: Path, hoja: str) -> int:
    """Filas de datos de una hoja, sin cargarla entera en memoria."""
    import openpyxl
    wb = openpyxl.load_workbook(ruta, read_only=True)
    ws = wb[hoja]
    n = ws.max_row
    wb.close()
    return (n - 1) if n else 0  # -1 por el encabezado


def _filas_excel_con_dato(ruta: Path, hoja: str) -> int:
    """Filas con AL MENOS una celda no vacia -- no max_row.

    Para pauta max_row no sirve: la hoja arrastra una cola de filas formateadas
    pero vacias que el bronze descarta, y eso se veia como una perdida enorme
    que no existia (Tiktok: 30.436 segun max_row contra 4.393 reales, o sea un
    -85% falso). Esto replica la regla del bronze
    (filter(~pl.all_horizontal(pl.all().is_null()))), asi que la comparacion
    queda contra lo que el bronze realmente promete conservar.

    Diferencia conocida: el bronze aplica esa regla DESPUES de quedarse con las
    columnas de CAMPOS, asi que una fila cuyo unico dato viva en una columna
    descartada aqui cuenta y alla no. Por eso un delta pequenio se informa como
    algo que mirar, no como perdida comprobada.
    """
    import openpyxl
    wb = openpyxl.load_workbook(ruta, read_only=True)
    ws = wb[hoja]
    n = 0
    for fila in ws.iter_rows(min_row=2, values_only=True):
        if any(v is not None and str(v).strip() != "" for v in fila):
            n += 1
    wb.close()
    return n


def validar_salidas(cfg, s3, ws: Path) -> bool:
    print("\n{}\n1. SALIDAS Dana/  vs  FUENTES DE SHAREPOINT\n{}".format("=" * 78, "=" * 78))
    ok = True

    for etiqueta, excel_rel, hoja, (grupo, clave), col_fecha in COMPARACIONES:
        print("\n-- {} --".format(etiqueta))
        excel = ws / excel_rel
        if not excel.exists():
            print("   [ERROR] falta la fuente {} en el workspace".format(excel_rel))
            ok = False
            continue

        key_rel = cfg["salidas"][grupo][clave]
        try:
            df = _leer_s3(cfg, s3, key_rel)
        except Exception as e:
            print("   [ERROR] no pude leer {}: {}".format(key_rel, e))
            ok = False
            continue

        n_excel = _filas_excel(excel, hoja)
        n_dana = df.height
        delta = n_dana - n_excel
        pct = (delta / n_excel * 100) if n_excel else 0

        print("   SharePoint  {:<44} {:>9,} filas".format(
            excel.name[:44] + " [" + hoja + "]", n_excel))
        print("   Dana/       {:<44} {:>9,} filas".format(
            key_rel.rsplit("/", 1)[-1], n_dana))
        print("   delta       {:>+9,}  ({:+.2f}%)".format(delta, pct))

        if col_fecha in df.columns:
            f = df[col_fecha].cast(pl.Date, strict=False)
            print("   fechas      {} -> {}".format(f.min(), f.max()))
        for c in ("Ingreso_Neto", "Ingreso_Bruto"):
            if c in df.columns:
                print("   {:<11} {:>22,.0f}".format(c, df[c].cast(pl.Float64, strict=False).sum()))

        # Un delta grande no es necesariamente un error (el bronze filtra),
        # pero mas del 5% merece que alguien lo mire.
        if n_excel and abs(pct) > 5:
            print("   [REVISAR] la diferencia supera el 5%")
            ok = False
        else:
            print("   [OK] diferencia dentro de lo esperable por filtros")

    # --- Contact Details: 3 Excel -> 1 parquet ---------------------------
    print("\n-- Contact Details (2024-2026) --")
    total_excel = 0
    for rel, hoja in CD_EXCELS:
        ruta = ws / rel
        if not ruta.exists():
            print("   [ERROR] falta {}".format(rel))
            ok = False
            continue
        n = _filas_excel(ruta, hoja)
        total_excel += n
        print("   SharePoint  {:<44} {:>9,} filas".format(ruta.name, n))

    try:
        df = _leer_s3(cfg, s3, cfg["salidas"]["contact_details"]["bronze"])
        print("   suma Excel  {:<44} {:>9,} filas".format("", total_excel))
        print("   Dana/       {:<44} {:>9,} filas".format("bronze", df.height))
        delta = df.height - total_excel
        pct = (delta / total_excel * 100) if total_excel else 0
        print("   delta       {:>+9,}  ({:+.2f}%)".format(delta, pct))
        if total_excel and abs(pct) > 1:
            print("   [REVISAR] el bronze deberia ser la union casi exacta de los tres")
            ok = False
        else:
            print("   [OK] el bronze es la union de los tres Excel")
    except Exception as e:
        print("   [ERROR] no pude leer el bronze de Dana/: {}".format(e))
        ok = False

    # --- Pauta: un Excel por canal -> bronze -> silver -------------------
    # Son TRES tramos y cada uno promete algo distinto, asi que se miran por
    # separado en vez de comparar el Excel contra el silver de una:
    #
    #   Excel -> bronze   el bronze solo selecciona columnas crudas y descarta
    #                     filas 100% vacias (la cola en blanco de la hoja). Puede
    #                     PERDER filas, nunca inventarlas.
    #   bronze -> silver  el silver no filtra nada: lee el bronze y le agrega
    #                     columnas calculadas. Aca la igualdad es EXACTA, y una
    #                     diferencia es una perdida real.
    #   dentro del silver  las dos cosas que lo dejan mudo sin fallar -- un mes
    #                     sin TRM (hay coste y no hay COP) y una campania que no
    #                     esta en Config!I:J (Programa en el fallback).
    #
    # El conteo del Excel sale de ws.max_row, que INCLUYE las filas en blanco
    # del final: por eso el delta Excel->bronze normalmente es negativo.
    sal_p = cfg["salidas"]["pauta"]
    for canal in sal_p.get("canales", []):
        print("\n-- Pauta {} --".format(canal))
        ok_canal = True

        excel = ws / "medallion/{}.xlsx".format(canal)
        hoja = PAUTA_HOJA.format(canal=canal)
        if not excel.exists():
            print("   [ERROR] falta la fuente medallion/{}.xlsx en el workspace".format(canal))
            ok = False
            continue
        try:
            n_excel = _filas_excel_con_dato(excel, hoja)
        except KeyError:
            print("   [ERROR] {} no tiene la hoja '{}'".format(excel.name, hoja))
            ok = False
            continue

        try:
            bro = _leer_s3(cfg, s3, sal_p["bronze"].format(canal=canal))
            sil = _leer_s3(cfg, s3, sal_p["silver"].format(canal=canal))
        except Exception as e:
            print("   [ERROR] no pude leer el bronze/silver de {} en Dana/: {}".format(canal, e))
            ok = False
            continue

        print("   SharePoint  {:<44} {:>9,} filas".format(
            "{} [{}]".format(excel.name, hoja)[:44], n_excel))
        print("   Dana/       {:<44} {:>9,} filas".format("bronze", bro.height))
        print("   Dana/       {:<44} {:>9,} filas".format("silver", sil.height))

        # Contra filas CON DATO el delta deberia ser 0: lo unico que el bronze
        # bota son filas enteras vacias, y esas ya no se estan contando.
        delta = bro.height - n_excel
        pct = (delta / n_excel * 100) if n_excel else 0
        print("   Excel->bronze {:>+7,}  ({:+.2f}%)".format(delta, pct))
        if delta > 0:
            print("   [REVISAR] el bronze trae MAS filas que la hoja: no puede inventarlas")
            ok_canal = False
        elif delta < 0:
            print("   [REVISAR] el bronze solto {:,} filas que SI traian dato; mira si su "
                  "unico valor estaba en una columna fuera de CAMPOS".format(-delta))
            ok_canal = False

        if sil.height != bro.height:
            print("   [REVISAR] silver {:,} != bronze {:,} -- el silver no filtra filas, "
                  "asi que la diferencia es una perdida real".format(sil.height, bro.height))
            ok_canal = False

        if "Fecha" in sil.columns:
            f = sil["Fecha"].cast(pl.Date, strict=False)
            print("   fechas      {} -> {}".format(f.min(), f.max()))
        for c in ("Importe gastado (COP)", "Importe + IVA COP"):
            if c in sil.columns:
                print("   {:<21} {:>18,.0f}".format(
                    c, sil[c].cast(pl.Float64, strict=False).sum() or 0))

        # Mes sin TRM: hay coste en la moneda del canal y no quedo COP.
        col_coste = PAUTA_COL_COSTE.get(canal)
        if col_coste and col_coste in sil.columns and "Importe gastado (COP)" in sil.columns:
            coste = pl.col(col_coste).cast(pl.Utf8).str.strip_chars()
            sin_trm = sil.filter(
                pl.col("Importe gastado (COP)").is_null()
                & coste.is_not_null() & (coste != "")
            ).height
            if sin_trm:
                print("   [REVISAR] {:,} filas con coste y sin COP -- falta la TRM de su mes "
                      "en Estandarizacion_TRM.xlsx".format(sin_trm))
                ok_canal = False

        # Programa en el fallback: se informa, no falla (ver PAUTA_FALLBACK_PROGRAMA).
        fallback = PAUTA_FALLBACK_PROGRAMA.get(canal, "")
        if "Programa" in sil.columns and sil.height:
            sin_prog = sil.filter(
                pl.col("Programa").is_null() | (pl.col("Programa") == fallback)
            ).height
            print("   sin Programa  {:>7,}  ({:.2f}%)  fallback {!r}".format(
                sin_prog, sin_prog / sil.height * 100, fallback))

        if ok_canal:
            print("   [OK] el bronze se explica por la hoja y el silver no perdio filas")
        else:
            ok = False

    return ok


def validar_raices(cfg, s3, desde: datetime, hasta: datetime) -> bool:
    print("\n{}\n2. RUTAS RAIZ — no deben haber sido tocadas por el flujo\n{}".format(
        "=" * 78, "=" * 78))
    print("   ventana del flujo: {:%Y-%m-%d %H:%M} a {:%H:%M} UTC\n".format(desde, hasta))
    bucket = cfg["aws"]["bucket"]
    ok = True

    for key_rel in RUTAS_RAIZ:
        key = comun.key_completa(cfg, key_rel)
        try:
            h = s3.head_object(Bucket=bucket, Key=key)
        except Exception:
            print("   {:<62} (no existe)".format(key_rel[:62]))
            continue
        mod = h["LastModified"].astimezone(timezone.utc)
        dentro = desde <= mod <= hasta
        print("   {:<62} {:%m-%d %H:%M}  {}".format(
            key_rel[:62], mod, "<<< TOCADA POR EL FLUJO" if dentro else "intacta"))
        if dentro:
            ok = False

    return ok


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", default=str(Path(__file__).resolve().parent / "_workspace"))
    ap.add_argument("--desde", help="inicio de la ventana del flujo, UTC 'YYYY-MM-DD HH:MM'")
    ap.add_argument("--hasta", help="fin de la ventana, UTC 'YYYY-MM-DD HH:MM'")
    args = ap.parse_args()

    cfg = comun.cargar_config()
    s3 = comun.cliente_s3(cfg)
    ws = Path(args.workspace)

    def _p(s):
        return datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)

    hoy = datetime.now(timezone.utc)
    desde = _p(args.desde) if args.desde else hoy.replace(hour=13, minute=0, second=0, microsecond=0)
    hasta = _p(args.hasta) if args.hasta else hoy

    print("=" * 78)
    print("VALIDACION — Pipeline UMV Dana")
    print("  Workspace : {}".format(ws))
    print("  Bucket    : {}/{}".format(cfg["aws"]["bucket"], cfg["aws"]["raiz"]))
    print("=" * 78)

    ok_sal = validar_salidas(cfg, s3, ws)
    ok_raiz = validar_raices(cfg, s3, desde, hasta)

    print("\n{}\nRESULTADO".format("=" * 78))
    print("  salidas vs SharePoint : {}".format("OK" if ok_sal else "REVISAR"))
    print("  rutas raiz intactas   : {}".format("OK" if ok_raiz else "ALGUNA FUE TOCADA"))
    print("=" * 78)
    return 0 if (ok_sal and ok_raiz) else 1


if __name__ == "__main__":
    sys.exit(main())
