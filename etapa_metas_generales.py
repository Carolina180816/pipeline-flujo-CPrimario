"""
Etapa — METAS GENERALES: el consolidado de metas por canal, hacia Dana/.

Es una automatizacion APARTE de metas.py, aunque las dos vivan en Metas/ y las
dos hablen de metas. Lo que hace cada una:

    metas_generales.py  arma el consolidado de METAS (lo que la empresa se
                        propuso): lee la proyeccion, la meta de ingresos y las
                        planeaciones mensuales del Landing de S3, los une con
                        el historico de Growth, y publica metas_canal (mes y
                        cohorte) + el "Historico Metas.xlsx" regenerado.

    metas.py            cruza esas metas contra el REAL (leads, matriculas,
                        inversion) y produce las 7 salidas del tablero.

O sea: metas_generales produce un INSUMO de metas.py. Por eso es su
prerrequisito en main.DEPENDENCIAS, y por eso el Historico Metas.xlsx que
consumen 'leads' y 'metas' se lee de Dana/ -- el que esta etapa regenera.

SE AUTOABASTECE
---------------
No declara insumos: bajar_insumos_de_s3() del propio script trae de
Landing/Metas la proyeccion, la meta de ingresos, las planeaciones, el
"Historico Metas.xlsx" DE ENTRADA y la matriz de aperturas.

>>> LA ENTRADA TIENE QUE SEGUIR SIENDO LA DE LANDING. <<<
Si se la apunta a su propia salida de Gold, la etapa se lee a si misma y borra
ACTIVO LEADS para siempre. Esta etapa no toca esas claves de entrada: solo
redirige las TRES de SALIDA.

COMO SE EJECUTA, Y POR QUE CON UN WRAPPER
-----------------------------------------
Como subproceso con cwd = <workspace>/medallion, igual que metas.py y leads: el
script tiene sus rutas escritas contra ese cwd ("./Metas/...", "./Historico
Metas.xlsx", "../metas/Historico Metas.xlsx").

Pero sus claves de S3 son constantes de modulo, y a un subproceso no se le
pueden pisar desde aca. Las opciones eran reescribir el archivo copiado (sed
sobre codigo: fragil) o un wrapper. Se eligio el wrapper: carga el script como
modulo, le pisa las tres claves con lo que venga por entorno, y llama a su
main(). Nada de texto parcheado, y si el script cambia de forma el wrapper
sigue funcionando.

El wrapper ADEMAS verifica que las tres claves queden bajo Dana/ antes de
arrancar -- el equivalente de comun.exigir_salidas_en_dana() del lado del
subproceso, que es donde esta el riesgo real de publicar sobre la ruta raiz que
lee el CAC.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import comun

SCRIPT_REL = "Metas/metas_generales.py"
WRAPPER_REL = "Metas/_correr_metas_generales.py"

# (variable de entorno, constante del script, clave en config salidas.metas_generales)
CLAVES = [
    ("MG_KEY_CANAL_MES",     "S3_KEY_METAS_CANAL_MES",     "canal_mes"),
    ("MG_KEY_CANAL_COHORTE", "S3_KEY_METAS_CANAL_COHORTE", "canal_cohorte"),
    ("MG_KEY_HISTORICO",     "S3_KEY_HISTORICO_METAS",     "historico"),
]

WRAPPER = '''# -*- coding: utf-8 -*-
"""Generado por etapa_metas_generales.py -- no editar a mano.

Carga metas_generales.py como modulo, le pisa las claves de S3 con las del
entorno (para que publique bajo Dana/) y llama a su main().
"""
import importlib.util
import os
import sys
from pathlib import Path

AQUI = Path(__file__).resolve().parent
RUTA = AQUI / "metas_generales.py"

CLAVES = [
    ("MG_KEY_CANAL_MES", "S3_KEY_METAS_CANAL_MES"),
    ("MG_KEY_CANAL_COHORTE", "S3_KEY_METAS_CANAL_COHORTE"),
    ("MG_KEY_HISTORICO", "S3_KEY_HISTORICO_METAS"),
]

# Importar el script. Su codigo de modulo corre con el cwd que nos dieron
# (medallion/), que es contra el que estan escritas sus rutas relativas.
spec = importlib.util.spec_from_file_location("metas_generales", RUTA)
mod = importlib.util.module_from_spec(spec)
sys.modules["metas_generales"] = mod
spec.loader.exec_module(mod)

# Pisar las claves de SALIDA.
for var, constante in CLAVES:
    valor = os.environ.get(var)
    if not valor:
        sys.exit("  ERROR: falta la variable de entorno {}".format(var))
    setattr(mod, constante, valor)

prefijo_backup = os.environ.get("MG_BACKUP_PREFIX")
if prefijo_backup and hasattr(mod, "S3_BACKUP_PREFIX"):
    mod.S3_BACKUP_PREFIX = prefijo_backup

# Red de seguridad: ninguna clave de escritura puede caer fuera de Dana/.
# Las rutas raiz son las que lee el CAC.
malas = []
for _, constante in CLAVES:
    valor = getattr(mod, constante, "")
    if "Dana/" not in valor:
        malas.append("{} = {}".format(constante, valor))
if prefijo_backup and "Dana/" not in prefijo_backup:
    malas.append("S3_BACKUP_PREFIX = {}".format(prefijo_backup))
if malas:
    sys.exit("  ERROR: estas claves de escritura no caen bajo Dana/:\\n    "
             + "\\n    ".join(malas))

print("[wrapper] claves de salida redirigidas a Dana/:")
for _, constante in CLAVES:
    print("   {:<28} {}".format(constante, getattr(mod, constante)))
print()

mod.main()
'''


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)
    base = ws / "medallion"
    sal = cfg["salidas"]["metas_generales"]

    print("  -- insumos --")
    comun.descargar_insumos(cfg, ws, "metas_generales")

    # --- el script vendorizado + el wrapper al workspace -----------------
    origen = comun.DIR_VENDOR / "medallion" / SCRIPT_REL
    if not origen.exists():
        print("      [ERROR] falta vendor/medallion/{}\n"
              "      Corre: {} vendorizar.py".format(
                  SCRIPT_REL, comun.comando_python()), file=sys.stderr)
        return False
    destino = base / SCRIPT_REL
    destino.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(origen, destino)
    (base / WRAPPER_REL).write_text(WRAPPER, encoding="utf-8")

    # --- claves de salida -------------------------------------------------
    entorno = comun.entorno_subproceso(con_vendor_en_path=True)
    print("\n      Salidas en Dana/:")
    for var, _constante, clave_cfg in CLAVES:
        key_rel = sal.get(clave_cfg)
        if not key_rel:
            print("      [ERROR] falta salidas.metas_generales.{} en "
                  "config.yaml".format(clave_cfg), file=sys.stderr)
            return False
        key_abs = comun.key_completa(cfg, key_rel)
        if "Dana/" not in key_abs:
            print("      [ERROR] {} no cae bajo Dana/: {}".format(clave_cfg, key_abs),
                  file=sys.stderr)
            return False
        entorno[var] = key_abs
        print("         {:<14} s3://{}/{}".format(
            clave_cfg, cfg["aws"]["bucket"], key_abs))

    key_hist = comun.key_completa(cfg, sal["historico"])
    entorno["MG_BACKUP_PREFIX"] = key_hist.rsplit("/", 1)[0] + "/_backups"

    # --- correr -----------------------------------------------------------
    print("\n      cwd    : {}".format(base))
    print("      script : {} (via {})".format(SCRIPT_REL, WRAPPER_REL))
    r = subprocess.run([sys.executable, WRAPPER_REL], cwd=str(base), env=entorno)
    if r.returncode != 0:
        print("      [ERROR] metas_generales salio con codigo {}".format(
            r.returncode), file=sys.stderr)
        return False

    # --- verificar que quedo publicado -----------------------------------
    # El script sube a S3 el mismo; aca solo se confirma el efecto.
    s3 = comun.cliente_s3(cfg)
    faltan = [clave for _v, _c, clave in CLAVES
              if not comun.existe_en_s3(s3, cfg["aws"]["bucket"],
                                        comun.key_completa(cfg, sal[clave]))]
    if faltan:
        print("      [ERROR] termino pero no quedaron en S3: {}".format(faltan),
              file=sys.stderr)
        return False

    print("\n      OK: metas_canal (mes y cohorte) y el Historico Metas "
          "regenerado estan en Dana/")
    return True
