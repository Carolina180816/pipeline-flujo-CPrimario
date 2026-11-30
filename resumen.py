#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
resumen.py — estado de todas las fuentes de datos de C Primario.

Para abrir en la mañana y ver de un vistazo si algo quedó atrasado: por cada
fuente, de dónde sale, cuándo se actualizó, cuántas filas tiene y hasta qué
fecha llegan los datos.

QUE MIRA, Y POR QUE SON DOS COSAS DISTINTAS
-------------------------------------------
  1. Cuándo se ESCRIBIO el archivo (LastModified en S3). Dice si el pipeline
     corrió, no si trajo algo nuevo.
  2. Hasta qué fecha llegan los DATOS (el máximo de su columna de fecha). Esto
     es lo que importa: un parquet reescrito hoy con datos que paran hace tres
     semanas está igual de atrasado que uno que nadie tocó.

Un pipeline que corre todos los días sobre un origen que nadie alimenta se ve
perfecto por (1) y está roto por (2). Pasó con la pauta de TikTok: el Silver se
regeneraba y los datos paraban el 31 de julio.

ES BARATO DE CORRER
-------------------
El conteo de filas sale del footer del parquet (pyarrow + S3FileSystem, lectura
aleatoria) y la cobertura lee UNA sola columna. No se descarga ningún archivo
completo: Consolidado_Leads son 133 MB y se resuelve en ~1 segundo.

La comparación contra SharePoint es opcional (--sharepoint) porque obliga a un
login headless de ~15 s.

USO
    python resumen.py                      # consola
    python resumen.py --excel R.xlsx       # además, un Excel
    python resumen.py --sharepoint         # compara contra el origen en SharePoint
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.fs as pafs
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import comun  # noqa: E402

# Umbral de dias de cobertura antes de marcar ATRASADO. Las fuentes diarias
# deberian estar a 1-3 dias; las mensuales se evaluan aparte (dias_ok=None).
DIAS_OK_DEFECTO = 4

# Candidatas de columna de fecha, en orden. La primera que exista se usa.
FECHAS_CANDIDATAS = ["Fecha_Contabilizacion", "Fecha de creación", "Fecha",
                     "Cohorte Fecha", "Periodo_CCP", "fecha"]

# ---------------------------------------------------------------------------
# Las fuentes de C Primario.
#   tipo   'flujo'  -> la produce este flujo
#          'manual' -> queda fuera del alcance, se actualiza a mano
#   s3     clave relativa a aws.raiz (None si no esta publicada)
#   sp     (carpeta_logica, archivo) del origen en SharePoint, para comparar
#   local  la ruta que lee C Primario, si es un archivo local
# ---------------------------------------------------------------------------
FUENTES = [
    # --- matriculas -------------------------------------------------------
    dict(nombre="Matriculas (cohorte)", tipo="flujo",
         s3="Silver/Matriculas/Dana/Matriculas_Validadas.parquet",
         sp=("matriculas", "Consolidado Matrículas Cohorte.xlsx"), dias_ok=4),
    dict(nombre="Matriculas Mes", tipo="flujo",
         s3="Silver/Matriculas/Dana/Matriculas_Mes_Validadas.parquet",
         sp=("matriculas", "Consolidado Matrículas Mes.xlsx"), dias_ok=4),
    dict(nombre="Matriculas Region (cohorte)", tipo="flujo", s3=None,
         sp=("matriculas", "Consolidado Matrículas Cohorte Región.xlsx"),
         local="medallion/Consolidado Matrículas Cohorte Región.parquet"),
    dict(nombre="Matriculas Mes Region", tipo="flujo", s3=None,
         sp=("matriculas", "Consolidado Matrículas Mes Región.xlsx"),
         local="medallion/Consolidado Matrículas Mes Región.parquet"),

    # --- leads ------------------------------------------------------------
    dict(nombre="Leads (Consolidado)", tipo="flujo",
         s3="Silver/Leads/Dana/Consolidado_Leads.parquet", dias_ok=4),
    # Se vigila la ruta RAIZ, no la de Dana/: desde el 27-nov-2026 Contact
    # Details lo produce el pipeline de Airflow y este flujo solo lo CONSUME
    # (leads, matriculas y metas lo bajan de ahi). La copia bajo Dana/ sigue
    # existiendo pero ya nadie la lee, asi que mostrar su fecha daria una
    # frescura que no corresponde a lo que alimenta al tablero.
    dict(nombre="Contact Details (silver, raiz)", tipo="externo",
         s3="Silver/Contact Details/Contact_Details_Consolidado.parquet",
         dias_ok=4),

    # --- metas ------------------------------------------------------------
    dict(nombre="Metas (mes)", tipo="flujo",
         s3="Gold/Metas/Dana/consolidado_metas_mes.parquet", dias_ok=None),
    dict(nombre="Metas (cohorte)", tipo="flujo",
         s3="Gold/Metas/Dana/consolidado_metas_cohorte.parquet", dias_ok=None),
    dict(nombre="Historico Metas (Gold)", tipo="flujo",
         s3="Gold/Metas/Historico Metas.xlsx", dias_ok=None),
    # metas_canal ya NO es insumo del CAC: desde el 11-nov-2026 el CAC lee el
    # Historico Metas del Landing. Y desde que metas_generales quedo
    # deshabilitada, este parquet no lo escribe nadie: queda como foto vieja.
    # Se sigue mirando solo para ver desde cuando esta congelado.
    dict(nombre="metas_canal (congelado)", tipo="flujo",
         s3="Gold/Metas/metas_canal.parquet", dias_ok=None),
    # La fuente viva de metas, la que leen leads, metas y el CAC. Va como
    # 'manual' porque la mantiene Growth a mano: este flujo la consume, no la
    # produce.
    dict(nombre="Historico Metas (Landing)", tipo="manual",
         s3="Landing/Metas/Historico Metas.xlsx", dias_ok=None),

    # --- dimensiones ------------------------------------------------------
    dict(nombre="Calendario", tipo="flujo",
         s3="Dim/Calendario/Calendario.parquet", dias_ok=None),
    dict(nombre="Dim_Programas", tipo="flujo",
         s3="Dim/Programas/Dim_Programas.parquet", dias_ok=None),

    # --- pauta (insumo de inversion) --------------------------------------
    # Van bajo Dana/: la ruta RAIZ no existe (404) y nunca existio. Las escribe
    # la etapa 'pauta' de este flujo, y son las mismas que lee el CAC
    # (CAC.py, FUENTES_PAUTA). Apuntar a la raiz daba "SIN PUBLICAR" siempre,
    # tres falsas alarmas fijas que tapaban las de verdad.
    dict(nombre="Pauta Facebook (silver)", tipo="flujo",
         s3="Silver/Pauta/Dana/Facebook_Silver.parquet", dias_ok=4),
    dict(nombre="Pauta Google (silver)", tipo="flujo",
         s3="Silver/Pauta/Dana/Google_Silver.parquet", dias_ok=4),
    dict(nombre="Pauta Tiktok (silver)", tipo="flujo",
         s3="Silver/Pauta/Dana/Tiktok_Silver.parquet", dias_ok=4),

    # --- fuera del alcance: se actualizan a mano --------------------------
    # Estas NO las produce el pipeline, pero todas estan EN S3, asi que se
    # miran ahi y no en una carpeta local. Antes varias apuntaban al disco de
    # una maquina puntual (incluido un "C:/Users/<alguien>/Downloads/..."), lo
    # que en otra PC daba filas con el usuario de otro y un "NO ESTA" que no
    # significaba nada.
    dict(nombre="Inscripciones cohorte (SIU)", tipo="manual",
         s3="Silver/SIU/Inscripciones_Cohorte_Silver.parquet", dias_ok=None),
    dict(nombre="Inscripciones mensual (SIU)", tipo="manual",
         s3="Silver/SIU/Inscripciones_Mensual_Silver.parquet", dias_ok=None),
    dict(nombre="Admitidos", tipo="manual",
         s3="Silver/Admitidos/admitidos_consolidado.parquet", dias_ok=None),
    dict(nombre="Fechas de cohortes", tipo="manual",
         s3="Dim/Fechas/Fechas_Cohortes.xlsx", dias_ok=None),
    # Subidas el 6-nov-2026: antes solo existian en disco local, asi que nadie
    # mas que esa PC podia leerlas. Van en Landing/<Tema>/ porque son insumos
    # que deposita una persona, no dimensiones de referencia (traen valores
    # medidos: matriculas proyectadas por dia, y valor por etapa del funnel).
    dict(nombre="Funnel", tipo="manual",
         s3="Landing/Funnel/Funnel.xlsx", dias_ok=None),
    dict(nombre="Planeacion diaria", tipo="manual",
         s3="Landing/Planeacion/Planeacion_Diaria.xlsx", dias_ok=None),
]


def _s3_filesystem(cfg):
    aws = cfg["aws"]
    return pafs.S3FileSystem(access_key=aws["access_key"],
                             secret_key=aws["secret_key"],
                             region=aws["region"])


def _datos_parquet(fsys, bucket: str, key: str) -> tuple[int | None, str | None]:
    """(filas, fecha_maxima). El conteo sale del footer; la cobertura lee UNA
    columna. No se baja el archivo completo."""
    ruta = "{}/{}".format(bucket, key)
    try:
        pf = pq.ParquetFile(fsys.open_input_file(ruta))
    except Exception:
        return None, None

    filas = pf.metadata.num_rows
    col = next((c for c in FECHAS_CANDIDATAS if c in pf.schema_arrow.names), None)
    if col is None:
        return filas, None
    try:
        import polars as pl
        serie = pl.from_arrow(pf.read(columns=[col]))[col].cast(pl.Date, strict=False)
        mx = serie.max()
        return filas, str(mx)[:10] if mx is not None else None
    except Exception:
        return filas, None


def _dias(fecha_txt: str | None) -> int | None:
    if not fecha_txt:
        return None
    try:
        f = datetime.strptime(fecha_txt, "%Y-%m-%d").date()
    except ValueError:
        return None
    return (datetime.now(timezone.utc).date() - f).days


def recolectar(cfg, con_sharepoint: bool) -> list[dict]:
    s3 = comun.cliente_s3(cfg)
    fsys = _s3_filesystem(cfg)
    bucket = cfg["aws"]["bucket"]
    raiz_repo = Path(__file__).resolve().parent.parent
    ws = Path(__file__).resolve().parent / "_workspace"

    # --- fechas de los origenes en SharePoint (un solo login) ------------
    fechas_sp: dict[tuple, str] = {}
    if con_sharepoint:
        pedidos = {(f["sp"][0], f["sp"][1]) for f in FUENTES if f.get("sp")}
        print("[sharepoint] consultando {} archivo(s) de origen...".format(len(pedidos)))
        try:
            fechas_sp = comun.fechas_en_sharepoint(cfg, sorted(pedidos))
        except Exception as e:
            print("   [aviso] no pude consultar SharePoint: {}".format(e), file=sys.stderr)

    filas = []
    for f in FUENTES:
        r = dict(fuente=f["nombre"], tipo=f["tipo"], publicado="-", actualizado="-",
                 filas="-", datos_hasta="-", atraso="-", origen_sp="-", estado="")

        if f.get("s3"):
            key = comun.key_completa(cfg, f["s3"])
            r["publicado"] = f["s3"]
            try:
                h = s3.head_object(Bucket=bucket, Key=key)
                r["actualizado"] = "{:%Y-%m-%d %H:%M}".format(
                    h["LastModified"].astimezone(timezone.utc))
            except Exception:
                r["estado"] = "SIN PUBLICAR"
                filas.append(r)
                continue

            if key.endswith(".parquet"):
                n, hasta = _datos_parquet(fsys, bucket, key)
                r["filas"] = "{:,}".format(n) if n is not None else "?"
                r["datos_hasta"] = hasta or "s/fecha"
                d = _dias(hasta)
                if d is not None:
                    # Las metas se proyectan a futuro: un "atraso" negativo no
                    # es atraso, es cobertura por delante de hoy.
                    r["atraso"] = "{} d".format(d) if d >= 0 else "futuro"
            else:
                r["filas"] = "(excel)"

        elif (f.get("ruta_local") or f.get("ruta_local_abs") or f.get("local")
              or f.get("ruta_cfg")):
            if f.get("ruta_cfg"):
                # Ruta propia del equipo, declarada en config.yaml. Sin
                # configurar no se inventa nada: la fila se omite.
                valor = (cfg.get("resumen", {}).get("rutas_locales", {})
                         or {}).get(f["ruta_cfg"])
                if not valor:
                    continue
                p = Path(valor).expanduser()
            else:
                p = (Path(f["ruta_local_abs"]) if f.get("ruta_local_abs")
                     else ws / f["local"] if f.get("local")
                     else raiz_repo / f["ruta_local"])
            r["publicado"] = "(local) {}".format(p.name)
            if not p.exists():
                r["estado"] = "NO ESTA"
                filas.append(r)
                continue
            r["actualizado"] = "{:%Y-%m-%d %H:%M}".format(
                datetime.fromtimestamp(p.stat().st_mtime))
            if p.suffix == ".parquet":
                try:
                    pf = pq.ParquetFile(str(p))
                    r["filas"] = "{:,}".format(pf.metadata.num_rows)
                except Exception:
                    pass
            elif p.suffix in (".xlsx", ".xlsm"):
                r["filas"] = "(excel)"

        # --- origen en SharePoint: ¿hay algo mas nuevo esperando? --------
        if f.get("sp"):
            clave = (f["sp"][0], f["sp"][1])
            fsp = fechas_sp.get(clave)
            r["origen_sp"] = fsp or ("?" if con_sharepoint else "s/consultar")
            if fsp and r["actualizado"] != "-":
                if fsp > r["actualizado"][:10]:
                    r["estado"] = "FUENTE MAS NUEVA"

        if not r["estado"]:
            d = _dias(r["datos_hasta"]) if r["datos_hasta"] not in ("-", "s/fecha") else None
            tope = f.get("dias_ok", DIAS_OK_DEFECTO)
            if d is not None and tope is not None and d > tope:
                r["estado"] = "ATRASADO {} d".format(d)
            else:
                r["estado"] = "OK"

        filas.append(r)
    return filas


def imprimir(filas: list[dict]) -> None:
    cab = [("fuente", 28), ("tipo", 7), ("actualizado", 17), ("filas", 11),
           ("datos_hasta", 12), ("atraso", 7), ("origen_sp", 11), ("estado", 18)]
    print()
    print("  " + "".join("{:<{}}".format(c.upper(), w) for c, w in cab))
    print("  " + "-" * sum(w for _, w in cab))
    for r in filas:
        print("  " + "".join("{:<{}}".format(str(r[c])[:w - 1], w) for c, w in cab))

    problemas = [r for r in filas if r["estado"] not in ("OK",)]
    print()
    if problemas:
        print("  {} fuente(s) requieren atencion:".format(len(problemas)))
        for r in problemas:
            print("     {:<30} {}".format(r["fuente"][:30], r["estado"]))
    else:
        print("  todas las fuentes OK")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--excel", help="además, escribir el resumen a un Excel")
    ap.add_argument("--sharepoint", action="store_true",
                    help="comparar contra la fecha del origen en SharePoint "
                         "(obliga a un login headless, ~15 s)")
    args = ap.parse_args()

    cfg = comun.cargar_config()
    print("=" * 112)
    print("RESUMEN DE FUENTES — C Primario        {:%Y-%m-%d %H:%M} local".format(datetime.now()))
    print("  bucket: {}/{}".format(cfg["aws"]["bucket"], cfg["aws"]["raiz"]))
    print("=" * 112)

    filas = recolectar(cfg, args.sharepoint)
    imprimir(filas)

    if args.excel:
        import pandas as pd
        salida = Path(args.excel)
        with pd.ExcelWriter(salida, engine="openpyxl") as w:
            pd.DataFrame(filas).to_excel(w, sheet_name="Fuentes", index=False)
        print("\n  -> {}".format(salida))

    hay = any(r["estado"] not in ("OK",) for r in filas)
    return 1 if hay else 0


if __name__ == "__main__":
    sys.exit(main())
