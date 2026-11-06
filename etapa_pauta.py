"""
Etapa — PAUTA: bronze y silver por canal, hacia Dana/.

Canales: Facebook, Google y Tiktok. Los tres se bajan de
'Seguimiento Interno/Pauta/<Canal>/<Canal>.xlsx'.

QUE NO ESTA ACA Y POR QUE
-------------------------
  - LinkedIn: existe la carpeta en SharePoint pero es residuo (su último dato
    es de 2024-12). Programatica está vacía.
  - CLEVER NO ES UN CANAL DE PAUTA. No se paga por click, así que no tiene
    Excel de campañas ni pasa por el bronze/silver de pauta. Su inversión sale
    de los LEADS (Leads/Clever.xlsx) multiplicados por un CPL fijo mensual por
    nivel, que viene de CPL_Clever.xlsx (carpeta Automatizaciones) y se
    convierte a COP con la TRM del mes. Eso lo calculan metas.py
    (cargar_inversion_clever) y CAC.py (inversion_clever_por_fila); los dos
    insumos los baja la etapa 'metas'.

COMO SE EJECUTA
---------------
bronze.py y silver.py de pauta NO tienen main(): son scripts que corren al
importarse. Así que van como SUBPROCESO con cwd = <workspace>/medallion, que es
el layout contra el que están escritas sus rutas ('./Facebook.xlsx',
'./Bronze/Pauta', './Silver', './Estandarizacion_TRM.xlsx').

Tampoco suben nada a S3 -- son 100% locales. Esta etapa publica sus salidas.

El silver escribe en medallion/Silver/, que es exactamente donde metas.py las
busca (DIR_SILVER_PAUTA = './Silver'). Por eso 'pauta' corre ANTES de 'metas'.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import comun


def _correr(base: Path, script_rel: str, etiqueta: str) -> bool:
    origen = comun.DIR_VENDOR / "medallion" / script_rel
    destino = base / script_rel
    if not origen.exists():
        print("      [ERROR] falta vendor/medallion/{}\n"
              "      Corre: {} vendorizar.py".format(
                  script_rel, comun.comando_python()), file=sys.stderr)
        return False
    destino.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(origen, destino)

    print("      cwd    : {}".format(base))
    print("      script : {}".format(script_rel))
    r = subprocess.run([sys.executable, script_rel], cwd=str(base),
                       env=comun.entorno_subproceso())
    if r.returncode != 0:
        print("      [ERROR] {} salio con codigo {}".format(etiqueta, r.returncode),
              file=sys.stderr)
        return False
    return True


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)
    base = ws / "medallion"
    sal = cfg["salidas"]["pauta"]
    canales = sal["canales"]

    # --- insumos: los baja ESTA etapa, no una fase global ----------------
    # Un Excel por canal + la TRM. Ver insumos.por_etapa.pauta en config.yaml.
    print("  -- insumos --")
    if not comun.descargar_insumos(cfg, ws, "pauta"):
        print("      [ERROR] no se pudieron traer los Excel de canal",
              file=sys.stderr)
        return False

    faltan = [c for c in canales if not (base / "{}.xlsx".format(c)).exists()]
    if faltan:
        print("      [ERROR] faltan los Excel de canal en el workspace: "
              "{}".format(faltan), file=sys.stderr)
        return False
    if not (base / "Estandarizacion_TRM.xlsx").exists():
        print("      [ERROR] falta Estandarizacion_TRM.xlsx; el silver no puede "
              "convertir MXN a COP", file=sys.stderr)
        return False
    for c in canales:
        p = base / "{}.xlsx".format(c)
        print("      insumo {:<16} {:>8.1f} MB".format(c, p.stat().st_size / 1048576))

    (base / "Bronze" / "Pauta").mkdir(parents=True, exist_ok=True)
    (base / "Silver").mkdir(parents=True, exist_ok=True)

    print("\n  -- Bronze --")
    if not _correr(base, "Pauta/bronze.py", "bronze de pauta"):
        return False

    print("\n  -- Silver --")
    # El silver recorre su propia lista CANALES, que incluye LinkedIn. Si no
    # hay LinkedIn_Bronze.parquet lo omite con un aviso y sigue: es el
    # comportamiento esperado, no un error.
    if not _correr(base, "Pauta/silver.py", "silver de pauta"):
        return False

    # --- publicar ---------------------------------------------------------
    print("\n  -- subida a S3 --")
    s3 = comun.cliente_s3(cfg)
    ok = True
    for canal in canales:
        for etiqueta, local, plantilla in (
            ("bronze", base / "Bronze" / "Pauta" / "{}_Bronze.parquet".format(canal),
             sal["bronze"]),
            ("silver", base / "Silver" / "{}_Silver.parquet".format(canal),
             sal["silver"]),
        ):
            if not local.exists():
                print("      [ERROR] {} no genero {}".format(etiqueta, local.name),
                      file=sys.stderr)
                ok = False
                continue
            comun.subir_a_s3(cfg, s3, local, plantilla.format(canal=canal),
                             "{} {}".format(canal, etiqueta))
    return ok
