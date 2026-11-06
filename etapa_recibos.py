"""
Etapa — RECIBOS: SharePoint -> Bronze/Recibos, hacia Dana/.

Es una automatizacion independiente: baja su propio insumo. No declara nada en
insumos.por_etapa porque el archivo de recibos NO tiene nombre fijo --
recibos_bronze.py hace el login y se queda con el MAS RECIENTE cuyo nombre
contenga "recibos" (TERMINO), buscando hasta 2 subcarpetas dentro de la MISMA
carpeta de SharePoint de donde salen las matriculas. Por eso no se puede
pre-bajar con descargar_insumos(), que busca por nombre exacto.

Login propio: usa matriculas_utils, que vendorizar.py dejo leyendo la cuenta de
SP_USER/SP_PASS. comun.exportar_credenciales_al_entorno() las pone antes de
importar -- sin eso el login sale con usuario vacio.

PREREQUISITO DE MATRICULAS
--------------------------
El bronze de matriculas enriquece cada matricula con N_Cedula / Email_Recibos
leyendo este parquet (insumos.recibos_key apunta a la salida de esta etapa), asi
que recibos SIEMPRE corre antes. Esta declarado en main.DEPENDENCIAS.

DOS CONSTANTES, NO UNA
----------------------
recibos_bronze.py calcula S3_URI = uri(S3_KEY) al IMPORTARSE. Pisar solo S3_KEY
dejaria S3_URI apuntando a la ruta RAIZ, y esa URI es la que usa el delta
(duckdb lee el parquet anterior de ahi). Se pisan las dos.

Y su main() no devuelve codigo: devuelve None siempre. Asi que el exito se mide
por "no lanzo excepcion" y por que la clave quede escrita en S3.
"""

from __future__ import annotations

import sys
from pathlib import Path

import comun


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)

    print("  -- insumos --")
    comun.descargar_insumos(cfg, ws, "recibos")

    key_rel = cfg["salidas"]["recibos"]["bronze"]
    key_abs = comun.key_completa(cfg, key_rel)

    print("\n  -- Bronze --")
    mod = comun.importar_vendor("Bronze", "recibos_bronze")

    mod.S3_KEY = key_abs
    # La URI derivada: sin esto el delta leeria el parquet de la ruta RAIZ.
    if hasattr(mod, "S3_URI"):
        mod.S3_URI = "s3://{}/{}".format(cfg["aws"]["bucket"], key_abs)
    mod.S3_BACKUP_PREFIX = key_abs.rsplit("/", 1)[0] + "/_backups"

    comun.exigir_salidas_en_dana(mod, ["S3_KEY", "S3_BACKUP_PREFIX"])
    print("      Busca   : el archivo mas reciente con '{}' en el nombre".format(
        getattr(mod, "TERMINO", "recibos")))
    print("      Salida  : s3://{}/{}".format(cfg["aws"]["bucket"], key_abs))

    try:
        mod.main()
    except Exception as e:
        import traceback
        traceback.print_exc()
        print("      [ERROR] recibos_bronze: {}".format(e), file=sys.stderr)
        return False

    # main() no devuelve codigo, asi que se verifica el efecto: la clave tiene
    # que existir en S3 despues de correr.
    s3 = comun.cliente_s3(cfg)
    if not comun.existe_en_s3(s3, cfg["aws"]["bucket"], key_abs):
        print("      [ERROR] recibos_bronze termino pero no hay nada en\n"
              "      s3://{}/{}".format(cfg["aws"]["bucket"], key_abs),
              file=sys.stderr)
        return False

    print("\n      OK: Recibos publicado en Dana/")
    return True
