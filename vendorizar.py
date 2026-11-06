#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
vendorizar.py — copia al flujo los scripts de calculo del pipeline.

POR QUE EXISTE
--------------
El flujo tiene que correr en cualquier equipo, sin el repo de origen. Pero la
logica de negocio (bronze/silver de matriculas y contact details, metas,
Consolidado Leads) ya esta escrita y validada en el pipeline unificado, y
reescribirla seria duplicarla mal. Asi que se COPIA acá, a vendor/, y el flujo
importa esa copia.

Es una copia, no un fork: no se edita vendor/ a mano. Si cambia el original,
se vuelve a correr este script. Las claves de S3 NO se tocan acá -- las
sobreescribe cada etapa en memoria antes de llamar al main() del modulo, para
que las salidas vayan a Dana/ (ver etapa_matriculas.py).

El layout de vendor/ reproduce el del pipeline porque los scripts hacen
    sys.path.insert(0, Path(__file__).resolve().parent.parent)
    from Common.aws_config import ...
o sea que esperan tener un Common/ un nivel arriba de su propia carpeta.

USO
    python vendorizar.py                      # autodetecta el repo
    python vendorizar.py --repo D:/ruta/repo  # o se lo pasas
    python vendorizar.py --verificar          # solo dice que falta
"""

from __future__ import annotations

import argparse
import re
import shutil
import sys
from pathlib import Path

DIR_FLUJO = Path(__file__).resolve().parent
DIR_VENDOR = DIR_FLUJO / "vendor"

# destino_en_vendor -> origen_relativo_al_repo
ARCHIVOS: dict[str, str] = {
    # --- infraestructura compartida que los scripts importan ---
    "Common/__init__.py":                "Pipeline Orquestado/Common/__init__.py",
    "Common/aws_config.py":              "Pipeline Orquestado/Common/aws_config.py",
    "Common/homologacion.py":            "Pipeline Orquestado/Common/homologacion.py",

    # --- recibos ---
    # Baja de SharePoint el archivo mas reciente que contenga "recibos", de la
    # MISMA carpeta de donde salen las matriculas. El login y la busqueda los
    # hace matriculas_utils, que ya esta vendorizado abajo.
    "Bronze/recibos_bronze.py":          "Pipeline Orquestado/Bronze/recibos_bronze.py",

    # --- matriculas: bronze y silver, los dos granos ---
    "Bronze/matriculas_utils.py":        "Pipeline Orquestado/Bronze/matriculas_utils.py",
    "Bronze/matriculas_bronze.py":       "Pipeline Orquestado/Bronze/matriculas_bronze.py",
    "Bronze/matriculas_mes_bronze.py":   "Pipeline Orquestado/Bronze/matriculas_mes_bronze.py",
    "Silver/matriculas_silver_common.py": "Pipeline Orquestado/Silver/matriculas_silver_common.py",
    "Silver/matriculas_silver.py":       "Pipeline Orquestado/Silver/matriculas_silver.py",
    "Silver/matriculas_mes_silver.py":   "Pipeline Orquestado/Silver/matriculas_mes_silver.py",

    # --- contact details ---
    "Bronze/contact_details_bronze.py":  "Pipeline Orquestado/Bronze/contact_details_bronze.py",
    "Silver/contact_details_silver.py":  "Pipeline Orquestado/Silver/contact_details_silver.py",

    # --- metas y leads (viven en Nueva Medallion, no en Pipeline Orquestado) ---
    "medallion/Metas/metas.py":          "Nueva Medallion/Metas/metas.py",
    # metas_generales es OTRA automatizacion, independiente de metas.py: arma
    # el consolidado de metas por canal (Gold/metas_canal) y regenera el
    # "Historico Metas.xlsx" que metas.py y Consolidado Leads.py consumen.
    # Baja sus propios Excel del Landing de S3.
    "medallion/Metas/metas_generales.py": "Nueva Medallion/Metas/metas_generales.py",
    "medallion/Contact_Details/Consolidado Leads.py":
        "Nueva Medallion/Contact_Details/Consolidado Leads.py",

    # --- pauta ---
    # Estos dos NO tienen main(): son scripts que ejecutan al importarse, asi
    # que la etapa los corre como subproceso con cwd = medallion/ (que es como
    # estan escritas sus rutas: './Facebook.xlsx', './Bronze/Pauta', './Silver').
    "medallion/Pauta/bronze.py":         "Nueva Medallion/Pauta/bronze.py",
    "medallion/Pauta/silver.py":         "Nueva Medallion/Pauta/silver.py",
}

# Candidatos para autodetectar el repo: el padre del flujo es el caso normal
# (la carpeta del pipeline vive dentro del repo).
CANDIDATOS_REPO = [DIR_FLUJO.parent, DIR_FLUJO.parent.parent, Path.cwd()]


def detectar_repo() -> Path | None:
    """Un directorio sirve como repo si tiene las dos carpetas de origen."""
    for cand in CANDIDATOS_REPO:
        if (cand / "Pipeline Orquestado").is_dir() and (cand / "Nueva Medallion").is_dir():
            return cand
    return None


def verificar() -> bool:
    faltan = [d for d in ARCHIVOS if not (DIR_VENDOR / d).exists()]
    print("vendor/: {} de {} archivos presentes".format(
        len(ARCHIVOS) - len(faltan), len(ARCHIVOS)))
    for d in faltan:
        print("   FALTA  {}".format(d))
    if not faltan:
        print("   todo listo: el flujo puede correr sin el repo")
    return not faltan


# =============================================================================
# LIMPIEZA DE CREDENCIALES
# =============================================================================
# Los scripts del repo de origen traen las credenciales escritas como DEFAULT
# en el codigo (aws_config.PERFILES y matriculas_utils.USER_SP/PASS_SP). Copiar
# eso tal cual haria que los secretos viajen dentro de vendor/ -- justo lo que
# evitamos al sacarlos de config.yaml y moverlos al .env.
#
# Los tres los leen del entorno y solo caen al default si la variable no esta.
# El flujo SIEMPRE exporta las credenciales antes de importar o de lanzar un
# vendorizado (comun.exportar_credenciales_al_entorno / entorno_subproceso),
# asi que vaciar el default no cambia el comportamiento: lo unico que cambia es
# que ya no hay secretos en el archivo.
#
# Se hace al COPIAR y no a mano sobre vendor/, porque re-vendorizar los
# volveria a traer.
#
# Por PATRON y no por valor literal, por dos razones: asi este archivo no
# contiene ningun secreto, y asi la limpieza sigue funcionando cuando roten la
# clave en el origen.
#
#   (archivo en vendor, regex, reemplazo, que es)
LIMPIEZAS: list[tuple[str, str, str, str]] = [
    # La coma final entra en el patron a proposito: si se deja afuera, queda
    # pegada al final del comentario y parece un typo.
    ("Common/aws_config.py",
     r'("access_key":\s*)"[^"]+",',
     r'\1"",   # vendorizado: sale de AWS_ACCESS_KEY_ID',
     "access_key de los perfiles"),
    ("Common/aws_config.py",
     r'("secret_key":\s*)"[^"]+",',
     r'\1"",   # vendorizado: sale de AWS_SECRET_ACCESS_KEY',
     "secret_key de los perfiles"),
    ("Bronze/matriculas_utils.py",
     r'(?m)^USER_SP\s*=\s*"[^"]+"',
     'USER_SP = os.getenv("SP_USER", "")   # vendorizado: sale del .env',
     "usuario de SharePoint"),
    ("Bronze/matriculas_utils.py",
     r'(?m)^PASS_SP\s*=\s*"[^"]+"',
     'PASS_SP = os.getenv("SP_PASS", "")   # vendorizado: sale del .env',
     "clave de SharePoint"),
]


def _limpiar_credenciales(destino_rel: str, destino: Path) -> int:
    """Saca las credenciales literales del archivo ya copiado.
    Devuelve cuantas reglas aplicaron (0 si el archivo no tiene ninguna)."""
    reglas = [(rx, rep) for arch, rx, rep, _ in LIMPIEZAS if arch == destino_rel]
    if not reglas:
        return 0

    texto = destino.read_text(encoding="utf-8")
    hechas = 0
    for patron, reemplazo in reglas:
        texto, n = re.subn(patron, reemplazo, texto)
        if n:
            hechas += 1

    # matriculas_utils queda usando os.getenv y el original no importa os.
    if hechas and "os.getenv" in texto and not re.search(r"(?m)^import os$", texto):
        texto = re.sub(r"(?m)^(import pyarrow as pa)$", "import os\n\\1", texto, count=1)

    if hechas:
        destino.write_text(texto, encoding="utf-8")
    return hechas


def vendorizar(repo: Path) -> bool:
    print("repo origen: {}".format(repo))
    print("destino    : {}\n".format(DIR_VENDOR))

    ok = True
    limpiadas = 0
    for destino_rel, origen_rel in ARCHIVOS.items():
        origen = repo / origen_rel
        destino = DIR_VENDOR / destino_rel
        if not origen.exists():
            print("   [FALTA EN REPO] {}".format(origen_rel))
            ok = False
            continue
        destino.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(origen, destino)
        n = _limpiar_credenciales(destino_rel, destino)
        limpiadas += n
        print("   [OK] {:<50} {:>8.1f} KB{}".format(
            destino_rel[:50], destino.stat().st_size / 1024,
            "  (-{} credencial/es)".format(n) if n else ""))

    if limpiadas != len(LIMPIEZAS):
        # Si el origen cambio la forma de escribir sus credenciales, el regex
        # no matchea y los secretos entrarian a vendor/ sin aviso. Mejor gritar.
        print("\n   [AVISO] se limpiaron {} de {} credenciales esperadas.\n"
              "   Revisa LIMPIEZAS en vendorizar.py contra el origen.".format(
                  limpiadas, len(LIMPIEZAS)), file=sys.stderr)
        ok = False

    # __init__.py en cada paquete que los scripts importan por nombre.
    # Common/ ya trae el suyo del repo; Bronze/ y Silver/ se importan por
    # ruta (sys.path), no como paquete, asi que no lo necesitan.
    (DIR_VENDOR / "Common" / "__init__.py").touch(exist_ok=True)

    print()
    return ok


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", help="raiz del repo (con 'Pipeline Orquestado' y 'Nueva Medallion')")
    ap.add_argument("--verificar", action="store_true", help="solo reportar que falta")
    args = ap.parse_args()

    if args.verificar:
        return 0 if verificar() else 1

    repo = Path(args.repo).resolve() if args.repo else detectar_repo()
    if repo is None:
        print("ERROR: no encontre el repo. Pasalo con --repo.\n"
              "  Tiene que contener 'Pipeline Orquestado/' y 'Nueva Medallion/'.",
              file=sys.stderr)
        return 2
    if not vendorizar(repo):
        print("Quedaron archivos sin copiar.", file=sys.stderr)
        return 1
    return 0 if verificar() else 1


if __name__ == "__main__":
    sys.exit(main())
