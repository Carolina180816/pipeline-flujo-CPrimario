"""
Etapa — MATRICULAS: bronze y silver, los dos granos, hacia Dana/.

Reusa tal cual la logica del pipeline unificado (vendor/Bronze y vendor/Silver)
y adapta las rutas al flujo de la GUI:

  1. Las claves de S3 de SALIDA, que pasan a Dana/. Las rutas RAIZ son las que
     lee el CAC y no se tocan.
  2. De donde sale el Excel: los bronze del pipeline lo bajan ellos mismos de
     SharePoint; acá ya lo bajo ESTA etapa al workspace, asi que se les inyecta
     ese archivo. Evita un segundo login, 40 MB de mas, y que el bronze de
     cohorte y el de mes vean versiones distintas del mismo Excel.
  3. Recibos se lee de Dana/. Contact Details e Histórico Leads se leen de la
     raíz según la fecha de factura y ambos granos comparten ese corte.

DEPENDE DE RECIBOS Y DE CONTACT DETAILS
---------------------------------------
El bronze enriquece cada matricula con N_Cedula / Email_Recibos leyendo el
Recibos.parquet que publica la etapa 'recibos', y cruza el silver de contact
details. Las dos estan declaradas en main.DEPENDENCIAS.

El orden es bronze -> silver por grano, porque el silver lee el bronze DE S3.
Al final se bajan los dos silver al workspace: metas.py los pide como
'../Bases Parquet/Matriculas_*_Validadas.parquet'.
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import comun

RAIZ = "Marketing_y_Ventas/UMV"


def _key_abs(cfg: dict, key_relativa: str) -> str:
    """Los scripts vendorizados usan claves ABSOLUTAS (con el prefijo
    Marketing_y_Ventas/UMV/), no relativas como config.yaml."""
    return comun.key_completa(cfg, key_relativa)


def _prefijo_backups(key_abs: str) -> str:
    return key_abs.rsplit("/", 1)[0] + "/_backups"


def _correr_bronze(cfg: dict, ws: Path, grano: str) -> bool:
    """grano: 'cohorte' | 'mes'."""
    sal = cfg["salidas"]["matriculas"]
    if grano == "cohorte":
        modulo, key_rel, excel = ("matriculas_bronze", sal["bronze_cohorte"],
                                  "Consolidado Matrículas Cohorte.xlsx")
    else:
        modulo, key_rel, excel = ("matriculas_mes_bronze", sal["bronze_mes"],
                                  "Consolidado Matrículas Mes.xlsx")

    ruta_excel = ws / "medallion" / excel
    if not ruta_excel.exists():
        print("      [ERROR] falta {} en el workspace (la descarga de esta "
              "etapa no lo trajo)".format(excel), file=sys.stderr)
        return False

    mod = comun.importar_vendor("Bronze", modulo)
    key_abs = _key_abs(cfg, key_rel)

    # --- redirigir la salida a Dana/ ---
    # El nombre de la constante cambia entre los dos bronze.
    if hasattr(mod, "S3_KEY_MATRICULAS"):
        mod.S3_KEY_MATRICULAS = key_abs
        mod.S3_URI_MATRICULAS = "s3://{}/{}".format(cfg["aws"]["bucket"], key_abs)
    if hasattr(mod, "S3_KEY"):
        mod.S3_KEY = key_abs
    if hasattr(mod, "S3_BACKUP_PREFIX"):
        mod.S3_BACKUP_PREFIX = _prefijo_backups(key_abs)

    # Recibos sale de la etapa 'recibos' de este flujo (insumos.recibos_key
    # apunta a Dana/). Antes se leia de la ruta raiz, que producia otro proceso.
    if hasattr(mod, "S3_KEY_RECIBOS"):
        mod.S3_KEY_RECIBOS = _key_abs(cfg, cfg["insumos"]["recibos_key"])
        mod.S3_URI_RECIBOS = "s3://{}/{}".format(
            cfg["aws"]["bucket"], mod.S3_KEY_RECIBOS)
        comun.exigir_salidas_en_dana(mod, ["S3_KEY_RECIBOS", "S3_URI_RECIBOS"])

    # Verificacion antes de arrancar: toda clave de ESCRITURA bajo Dana/.
    attr_key = "S3_KEY_MATRICULAS" if hasattr(mod, "S3_KEY_MATRICULAS") else "S3_KEY"
    comun.exigir_salidas_en_dana(mod, [attr_key, "S3_BACKUP_PREFIX"])

    # --- inyectar el Excel del workspace en vez de ir a SharePoint ---
    mod.descargar_excel_de_sharepoint = comun.async_devuelve(ruta_excel.read_bytes())

    print("      Excel  : {}  ({:.1f} MB)".format(excel, ruta_excel.stat().st_size / 1048576))
    print("      Salida : s3://{}/{}".format(cfg["aws"]["bucket"], key_abs))
    mod.main()
    return True


def _correr_silver(cfg: dict, grano: str) -> bool:
    sal = cfg["salidas"]["matriculas"]
    if grano == "cohorte":
        modulo = "matriculas_silver"
        key_bronze, key_silver = sal["bronze_cohorte"], sal["silver_cohorte"]
        attr_bronze, attr_silver = "KEY_COHORTE", "KEY_SILVER"
    else:
        modulo = "matriculas_mes_silver"
        key_bronze, key_silver = sal["bronze_mes"], sal["silver_mes"]
        attr_bronze, attr_silver = "KEY_BRONZE_MES", "KEY_SILVER_MES"

    mod = comun.importar_vendor("Silver", modulo)
    # La funcion importada conserva los globals de su modulo comun, no los
    # del wrapper. Redirigir alli las entradas compartidas de ambos granos.
    common = sys.modules[mod.ejecutar_silver_matriculas.__module__]
    common.KEY_RECIBOS = _key_abs(cfg, cfg["insumos"]["recibos_key"])
    # Contact Details sale de la raíz. El histórico cubre las facturas de los
    # años anteriores al consolidado; las modernas conservan el cruce actual.
    #
    # Por eso KEY_CONTACT queda FUERA de exigir_salidas_en_dana: esa guarda
    # existe para que no se pise una ruta raiz al ESCRIBIR, y esta es de
    # lectura. KEY_RECIBOS si sigue adentro -- ese lo publica este flujo.
    common.KEY_CONTACT = _key_abs(cfg, cfg["insumos"]["contact_details_silver_key"])
    common.KEY_CONTACT_HISTORICO = _key_abs(cfg, cfg["insumos"]["contact_details_historico_key"])
    common.INICIO_CONTACT_MODERNO = date.fromisoformat(str(cfg["insumos"]["contact_details_inicio_moderno"]))
    comun.exigir_salidas_en_dana(common, ["KEY_RECIBOS"])
    kb, ks = _key_abs(cfg, key_bronze), _key_abs(cfg, key_silver)
    setattr(mod, attr_bronze, kb)
    setattr(mod, attr_silver, ks)
    mod.S3_BACKUP_PREFIX = _prefijo_backups(ks)

    comun.exigir_salidas_en_dana(mod, [attr_silver, "S3_BACKUP_PREFIX"])

    print("      Bronze : s3://{}/{}".format(cfg["aws"]["bucket"], kb))
    print("      Salida : s3://{}/{}".format(cfg["aws"]["bucket"], ks))
    mod.main()
    return True


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)
    sal = cfg["salidas"]["matriculas"]
    ok = True

    # --- insumos: los baja esta etapa ------------------------------------
    # Los 4 Consolidado Matriculas de SharePoint, y la conversion a parquet de
    # tres de ellos (metas.py los lee asi). Antes esto vivia en la fase
    # 'descargar' global.
    print("  -- insumos --")
    if not comun.descargar_insumos(cfg, ws, "matriculas"):
        print("      [ERROR] no se pudieron traer los Consolidado Matriculas",
              file=sys.stderr)
        return False

    # --- publicar los Consolidado ----------------------------------------
    # Son insumos (el bronze los consume y metas.py los lee como parquet), pero
    # tambien los lee C Primario directo. Se publican para que el tablero no
    # dependa de una copia local. Estaba en la fase 'descargar'; ahora vive con
    # la automatizacion que de verdad los baja.
    print("\n  -- Consolidado Matriculas -> S3 --")
    s3_pub = comun.cliente_s3(cfg)
    for etiqueta, spec in (cfg["salidas"].get("consolidados") or {}).items():
        local = ws / spec["local"]
        if not local.exists():
            print("      [ERROR] falta {} (no se publica)".format(spec["local"]),
                  file=sys.stderr)
            ok = False
            continue
        try:
            comun.subir_a_s3(cfg, s3_pub, local, spec["key"], etiqueta)
        except Exception as e:
            print("      [ERROR] subiendo {}: {}".format(etiqueta, e), file=sys.stderr)
            ok = False

    for grano in ("cohorte", "mes"):
        print("\n  -- Bronze {} --".format(grano))
        try:
            if not _correr_bronze(cfg, ws, grano):
                ok = False
                continue
        except Exception as e:
            import traceback
            traceback.print_exc()
            print("      [ERROR] bronze {}: {}".format(grano, e), file=sys.stderr)
            ok = False
            continue

        print("\n  -- Silver {} --".format(grano))
        try:
            _correr_silver(cfg, grano)
        except Exception as e:
            import traceback
            traceback.print_exc()
            print("      [ERROR] silver {}: {}".format(grano, e), file=sys.stderr)
            ok = False

    # --- los silver al workspace, para metas.py ---------------------------
    # metas.py los lee como '../Bases Parquet/Matriculas_*_Validadas.parquet'.
    # Se bajan de S3 (y no se copian de un intermedio local) para que metas
    # consuma exactamente lo que quedo publicado.
    print("\n  -- silver -> workspace (insumo de metas) --")
    s3 = comun.cliente_s3(cfg)
    for key_rel, nombre in ((sal["silver_cohorte"], "Matriculas_Validadas.parquet"),
                            (sal["silver_mes"], "Matriculas_Mes_Validadas.parquet")):
        destino = ws / "Bases Parquet" / nombre
        if not comun.bajar_de_s3(cfg, s3, key_rel, destino):
            ok = False

    return ok
