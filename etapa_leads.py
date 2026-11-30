"""
Etapa — CONSOLIDADO LEADS.

Corre Consolidado Leads.py como SUBPROCESO con cwd = <workspace>/medallion,
igual que hace Pipeline Orquestado/main.py con metas_generales.py. No se
importa como modulo por dos razones: el nombre del archivo tiene un espacio
(no es un identificador importable) y toda su configuracion son rutas
relativas que dependen del cwd.

Insumos:
    ./Clever.xlsx, ./Referidos.xlsx            <- los baja ESTA etapa (SharePoint)
    ../Bases Parquet/Calendario.parquet        <- los baja ESTA etapa (S3 Dim)
    ../metas/Historico Metas.xlsx              <- los baja ESTA etapa, del
                                                  LANDING: es el archivo que
                                                  mantiene Growth, no la salida
                                                  de 'metas_generales' (esa
                                                  etapa quedo deshabilitada el
                                                  11-nov-2026, ver main.ETAPAS)
    ../Contact_Details_Consolidado.parquet     <- lo baja ESTA etapa, de la ruta
                                                  RAIZ de S3 (27-nov-2026). Lo
                                                  produce el pipeline de Airflow;
                                                  la etapa 'contact_details' de
                                                  este flujo quedo deshabilitada

Salida: medallion/Consolidado_Leads.parquet, que es exactamente lo que pide
metas.py (--leads) y lo que lee C Primario.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import comun

SCRIPT_REL = "Contact_Details/Consolidado Leads.py"

# (ruta relativa al cwd de medallion/, para que falte claro en el error)
INSUMOS = [
    "../Contact_Details_Consolidado.parquet",
    "../Bases Parquet/Calendario.parquet",
    "../metas/Historico Metas.xlsx",
    "Clever.xlsx",
    "Referidos.xlsx",
]


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)
    base = ws / "medallion"

    # --- insumos: los baja esta etapa ------------------------------------
    print("  -- insumos --")
    if not comun.descargar_insumos(cfg, ws, "leads"):
        print("      [ERROR] no se pudieron traer los insumos", file=sys.stderr)
        return False

    # --- el script vendorizado al workspace ------------------------------
    origen = comun.DIR_VENDOR / "medallion" / SCRIPT_REL
    destino = base / SCRIPT_REL
    if not origen.exists():
        print("      [ERROR] falta vendor/medallion/{}\n"
              "      Corre: {} vendorizar.py".format(
                  SCRIPT_REL, comun.comando_python()), file=sys.stderr)
        return False
    destino.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(origen, destino)

    # --- chequeo de insumos ANTES de arrancar ----------------------------
    faltan = [p for p in INSUMOS if not (base / p).exists()]
    if faltan:
        print("      [ERROR] faltan insumos en el workspace:", file=sys.stderr)
        for p in faltan:
            print("         {}".format(p), file=sys.stderr)
        print("      El silver de Contact Details sale de la etapa "
              "'contact_details';", file=sys.stderr)
        print("      el Historico Metas, de 'metas_generales'.", file=sys.stderr)
        return False
    for p in INSUMOS:
        ruta = base / p
        print("      insumo {:<44} {:>8.1f} MB".format(
            p[:44], ruta.stat().st_size / 1048576))

    # --- correr -----------------------------------------------------------
    print("\n      cwd    : {}".format(base))
    print("      script : {}".format(SCRIPT_REL))
    env = comun.entorno_subproceso(con_vendor_en_path=True)
    r = subprocess.run([sys.executable, SCRIPT_REL], cwd=str(base), env=env)
    if r.returncode != 0:
        print("      [ERROR] Consolidado Leads.py salio con codigo {}".format(
            r.returncode), file=sys.stderr)
        return False

    salida = base / "Consolidado_Leads.parquet"
    if not salida.exists():
        print("      [ERROR] no se genero {}".format(salida), file=sys.stderr)
        return False

    # --- publicar en Dana/ ------------------------------------------------
    print("\n  -- subida a S3 --")
    s3 = comun.cliente_s3(cfg)
    comun.subir_a_s3(cfg, s3, salida, cfg["salidas"]["leads"]["consolidado"],
                     "Consolidado_Leads")
    return True
