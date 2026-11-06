"""
Etapa — CONTACT DETAILS: une 2024-2026, bronze y silver, hacia Dana/.

ESTA etapa baja sus propios Excel anuales de Seguimiento Interno/Leads. El
bronze del pipeline los esperaba "puestos a mano en esta carpeta" (lo dice su
propio docstring): eso es justo el paso manual que este flujo elimina -- se le
apunta ARCHIVOS al workspace y listo.

INCREMENTAL POR ANIO
--------------------
Los anios cerrados (2024, 2025) no se releen: se reusan del parquet
consolidado que ya esta en S3, y su Excel NO se baja. De SharePoint viene
solo el del anio vivo. Ver comun.plan_contact_details().

Solo se genera la salida de SEGUIMIENTO (2024-2026). El historico 2022-2023
se deja afuera (GENERAR_HISTORICO = False) porque esos acumulados no entran
en el alcance y bajarlos serian ~300 MB mas sin consumidor en C Primario.

El silver escribe tambien en el workspace, en la ruta que despues piden
Consolidado Leads.py y metas.py ('../Contact_Details_Consolidado.parquet').
"""

from __future__ import annotations

import sys
from pathlib import Path

import comun


def _prefijo_backups(key_abs: str) -> str:
    return key_abs.rsplit("/", 1)[0] + "/_backups"


def _filas_reusadas(ruta_parquet: str, anios: list[int], esquema_ref: dict):
    """Las filas de los anios cerrados, sacadas del consolidado de S3 y
    alineadas al esquema que produce normalizar().

    scan_parquet + filter por anio: polars empuja el filtro al archivo, asi
    que no se materializan las filas del anio vivo (que igual se van a
    recalcular del Excel). Eso es el ahorro de memoria.

    El alineado de esquema NO es decorativo: pl.concat(how='vertical') exige
    mismo nombre, mismo orden y mismo dtype. El parquet lo escribio esta misma
    funcion en una corrida anterior, asi que deberia coincidir -- pero si
    alguna vez se le agrega una columna al bronze, lo que estaba guardado no
    la tiene y el concat reventaria. Rellenar en null es lo correcto: es el
    mismo valor que tendria esa columna para un anio viejo."""
    import polars as pl

    lf = (pl.scan_parquet(ruta_parquet)
            .filter(pl.col(comun.COL_FECHA_CD).dt.year().is_in(anios)))

    columnas = lf.collect_schema().names()
    proyeccion = []
    faltantes = []
    for nombre, dtype in esquema_ref.items():
        if nombre in columnas:
            proyeccion.append(pl.col(nombre).cast(dtype, strict=False).alias(nombre))
        else:
            faltantes.append(nombre)
            proyeccion.append(pl.lit(None, dtype=dtype).alias(nombre))

    df = lf.select(proyeccion).collect()
    print("      [reuso] {:,} filas de {} tomadas del parquet de S3".format(
        df.height, anios))
    if faltantes:
        print("      [aviso] el parquet guardado no traia {} -> en null".format(faltantes))
    return df


def _correr_bronze(cfg: dict, ws: Path, plan: dict) -> bool:
    hojas = cfg.get("opciones", {}).get("hojas_contact_details", {})
    anios_excel = set(plan["anios_excel"])
    anios_reusados = plan["anios_reusados"]
    parquet_base = plan["parquet_base"]

    archivos = []
    for nombre, hoja in hojas.items():
        anio = comun.anio_de_contact_details(nombre)
        if anio is not None and anio not in anios_excel:
            print("      {:<28} anio {} -> del parquet, no se lee el Excel".format(
                nombre, anio))
            continue
        ruta = ws / "medallion" / nombre
        if not ruta.exists():
            print("      [ERROR] falta {} en el workspace (la descarga de "
                  "esta etapa no lo trajo)".format(nombre), file=sys.stderr)
            return False
        archivos.append({"path": str(ruta), "hoja": hoja})
        print("      {:<28} {:>8.1f} MB  hoja={}".format(
            nombre, ruta.stat().st_size / 1048576, hoja))

    if not archivos:
        print("      [ERROR] no hay ningun Excel por leer. Con el incremental "
              "prendido\n      esto significa que el anio vivo "
              "(opciones.contact_details_anio_vivo) no\n      esta en "
              "opciones.hojas_contact_details.", file=sys.stderr)
        return False

    mod = comun.importar_vendor("Bronze", "contact_details_bronze")
    key_abs = comun.key_completa(cfg, cfg["salidas"]["contact_details"]["bronze"])

    # --- inyectar los anios reusados --------------------------------------
    # Se envuelve cargar_archivos() en vez de reimplementar main(): asi
    # consolidar(), escribir_local() y subir_a_s3() siguen siendo los del
    # pipeline y el resultado es el mismo que leyendo los tres Excel.
    if anios_reusados and parquet_base:
        original = mod.cargar_archivos
        estado = {"inyectado": False}

        def cargar_con_reuso(archivos_, renombrar=None, ignorar=None):
            partes = original(archivos_, renombrar, ignorar)
            if partes is None or estado["inyectado"]:
                return partes
            estado["inyectado"] = True
            base = _filas_reusadas(parquet_base, anios_reusados,
                                   dict(partes[0].schema))
            # Los cerrados primero: deja el mismo orden que leyendo
            # 2024, 2025, 2026 en secuencia.
            return [base, *partes]

        mod.cargar_archivos = cargar_con_reuso

    mod.ARCHIVOS = archivos
    mod.S3_KEY_SEGUIMIENTO = key_abs
    mod.S3_BACKUP_PREFIX = _prefijo_backups(key_abs)
    # El bronze lo deja donde Consolidado Leads.py y metas.py lo buscan
    # ('../Contact_Details_Consolidado.parquet' desde medallion/).
    mod.SALIDA_LOCAL = str(ws / "Contact_Details_Consolidado.parquet")
    # Fuera del alcance: el historico 2022-2023. Acá el flag SI existe (a
    # diferencia del silver), asi que main() devuelve despues de la primera
    # salida y nunca toca S3_KEY_HISTORICO.
    if not hasattr(mod, "GENERAR_HISTORICO"):
        raise RuntimeError(
            "contact_details_bronze ya no tiene GENERAR_HISTORICO: sin ese "
            "flag main() escribiria tambien el historico. Revisar el modulo "
            "vendorizado antes de seguir.")
    mod.GENERAR_HISTORICO = False
    mod.ARCHIVOS_HISTORICO = []

    comun.exigir_salidas_en_dana(mod, ["S3_KEY_SEGUIMIENTO", "S3_BACKUP_PREFIX"])
    print("      Salida : s3://{}/{}".format(cfg["aws"]["bucket"], key_abs))
    return mod.main() == 0


def _correr_silver(cfg: dict, ws: Path) -> bool:
    mod = comun.importar_vendor("Silver", "contact_details_silver")
    sal = cfg["salidas"]["contact_details"]
    kb = comun.key_completa(cfg, sal["bronze"])
    ks = comun.key_completa(cfg, sal["silver"])

    mod.S3_KEY_SEGUIMIENTO_BRONZE = kb
    mod.S3_KEY_SEGUIMIENTO_SILVER = ks
    mod.S3_BACKUP_PREFIX = _prefijo_backups(ks)
    # El silver PISA el parquet del workspace con su version enriquecida
    # (Programa, Canal, CH, Datos Completos). Es la que consumen las etapas
    # siguientes: el bronze crudo no les sirve.
    mod.SALIDA_SEGUIMIENTO_LOCAL = str(ws / "Contact_Details_Consolidado.parquet")

    # --- la SEGUNDA salida del silver -------------------------------------
    # main() sube siempre seguimiento E historico, y no tiene flag para
    # saltarse el segundo. Sin redirigir esta clave, el historico termina en
    # la ruta RAIZ (paso el 3-nov-2026). C Primario no lo consume, pero tiene
    # que caer bajo Dana/ igual.
    kh = comun.key_completa(cfg, sal["historico_silver"])
    mod.S3_KEY_HISTORICO_SILVER = kh
    mod.SALIDA_HISTORICO_LOCAL = str(ws / "Historico_Leads.parquet")
    # El bronze del historico se LEE de la raiz: este flujo no lo produce.
    mod.S3_KEY_HISTORICO_BRONZE = comun.key_completa(
        cfg, sal["historico_bronze_lectura"])

    # Verificacion antes de arrancar: toda clave de ESCRITURA bajo Dana/.
    comun.exigir_salidas_en_dana(
        mod, ["S3_KEY_SEGUIMIENTO_SILVER", "S3_KEY_HISTORICO_SILVER", "S3_BACKUP_PREFIX"])

    print("      Bronze : s3://{}/{}".format(cfg["aws"]["bucket"], kb))
    print("      Salida : s3://{}/{}".format(cfg["aws"]["bucket"], ks))
    print("      Hist.  : s3://{}/{}  (subproducto)".format(cfg["aws"]["bucket"], kh))
    return mod.main() == 0


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)

    # --- plan incremental, ANTES de bajar nada ---------------------------
    # Define que anios se leen de Excel y cuales se reusan del parquet de S3.
    # Tiene que decidirse aca y no dentro del bronze, porque es lo que dice
    # QUE SE BAJA: con el incremental prendido los Excel de los anios cerrados
    # no se bajan (~480 MB menos).
    print("  -- Contact Details: que anios hacen falta --")
    plan = comun.plan_contact_details(
        cfg, ws, forzar_completo=bool(cfg.get("_forzar_cd_completo")))
    print("      {}".format(plan["motivo"]))

    print("\n  -- insumos --")
    if not comun.descargar_insumos(cfg, ws, "contact_details",
                                   anios_cd_excel=set(plan["anios_excel"])):
        print("      [ERROR] no se pudieron traer los insumos", file=sys.stderr)
        return False

    print("\n  -- Bronze (une los anios) --")
    try:
        if not _correr_bronze(cfg, ws, plan):
            return False
    except Exception as e:
        import traceback
        traceback.print_exc()
        print("      [ERROR] bronze: {}".format(e), file=sys.stderr)
        return False

    print("\n  -- Silver --")
    try:
        if not _correr_silver(cfg, ws):
            return False
    except Exception as e:
        import traceback
        traceback.print_exc()
        print("      [ERROR] silver: {}".format(e), file=sys.stderr)
        return False

    destino = ws / "Contact_Details_Consolidado.parquet"
    if not destino.exists():
        print("      [ERROR] el silver no dejo {}; las etapas 'leads' y "
              "'metas' lo necesitan".format(destino), file=sys.stderr)
        return False
    print("\n      workspace: {}  ({:.1f} MB)".format(
        destino.name, destino.stat().st_size / 1048576))
    return True
