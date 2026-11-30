#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
PIPELINE UMV DANA — orquestador
====================================================================================================
Actualiza las fuentes de datos del tablero C Primario desde SharePoint y S3, y
publica los resultados en S3 bajo la subcarpeta Dana/.

Es un flujo APARTE de Airflow y aparte del pipeline unificado: no comparte
scheduler ni rutas de salida con ellos. Las rutas RAIZ de S3 (sin Dana/) son
las que lee el CAC y este flujo NO las toca ni las actualiza.

ETAPAS — una por AUTOMATIZACION, cada una baja lo suyo
------------------------------------------------------
    contact_details   los ContactDetails anuales   -> bronze + silver -> Dana/
    recibos           el recibo mas reciente       -> bronze          -> Dana/
    pauta             los Excel de canal + TRM     -> bronze + silver -> Dana/
    metas_generales   sus Excel del Landing de S3  -> metas_canal     -> Dana/
    matriculas        los 4 Consolidado Matriculas -> bronze + silver -> Dana/
    leads             Clever + Referidos           -> Consolidado Leads -> Dana/
    metas             las 7 salidas de metas.py                       -> Dana/

NO HAY FASE 'descargar'. Antes una sola etapa bajaba todo, lo que obligaba a
esperar los Excel de matriculas para poder tocar pauta. Ahora cada etapa es
autosuficiente: "python main.py --solo pauta" baja sus tres Excel y corre.
El costo: ya no es UN login a SharePoint sino uno por automatizacion que lo
necesite.

metas_generales y metas son DOS automatizaciones distintas: la primera arma el
consolidado de METAS (lo que la empresa se propuso) y regenera el Historico
Metas.xlsx; la segunda lo cruza contra el REAL. La primera produce un insumo de
la segunda.

PARALELISMO
-----------
DEPENDENCIAS permite correr en paralelo lo que no depende entre si:

    [contact_details | recibos | pauta | metas_generales]
        -> [matriculas | leads] -> metas

Con --paralelo N las etapas de una tanda arrancan juntas, cada una como
SUBPROCESO (aislamiento real: las etapas pisan constantes de modulo de los
scripts vendorizados, asi que en un solo proceso se estorbarian).

DOS LIMITES AL SUBIR --paralelo:
  memoria    contact_details parsea un Excel de ~277 MB y matriculas otro
             grande. Con 8 GB conviene 2, no 4.
  SharePoint cuatro etapas en paralelo son cuatro logins headless simultaneos
             con la MISMA cuenta de servicio. Si empieza a rechazarlos, bajar
             el paralelismo.

PORTABILIDAD
------------
Corre en cualquier equipo, sin la estructura de carpetas del repo de origen:
arma su propio workspace y materializa ahi los insumos con el layout relativo
que los scripts esperan (ver el encabezado de config.yaml).

    pip install -r requirements.txt
    playwright install chromium
    python main.py

Credenciales: copia .env.example a .env y completalo. Tambien se pueden
exportar al entorno, que gana sobre el .env y sobre config.yaml:
    AWS_ACCESS_KEY_ID  AWS_SECRET_ACCESS_KEY  AWS_REGION  S3_BUCKET
    SP_USER  SP_PASS

USO
    Donde dice "python", en Windows sirve igual "py -3": los lanzadores
    (ejecutar.bat / ejecutar.sh) detectan cual de los dos hay y usan ese.
    Y para lanzar sus propias etapas el codigo usa sys.executable, o sea
    el interprete que ya esta corriendo -- nunca adivina un nombre.

    python main.py                          # el plan completo, secuencial
    python main.py --paralelo 4             # lo independiente, en paralelo
    python main.py --gui                    # la interfaz de escritorio
    python main.py --solo pauta             # una automatizacion sola
    python main.py --plan metas             # metas y sus prerrequisitos
    python main.py --skip contact_details   # saltar una etapa (la mas lenta)
    python main.py --cd-completo            # releer los 3 Excel de Contact Details
    python main.py --workspace D:/tmp/cp    # otro directorio de trabajo
    python main.py --listar                 # ver etapas, planes y dependencias
====================================================================================================
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime
from pathlib import Path

DIR_FLUJO = Path(__file__).resolve().parent
sys.path.insert(0, str(DIR_FLUJO))

import comun  # noqa: E402

# nombre -> (etiqueta, modulo). Cada modulo expone correr(cfg, ws) -> bool.
#
# NO HAY ETAPA 'descargar'. Cada automatizacion baja LO SUYO con
# comun.descargar_insumos(), segun insumos.por_etapa de config.yaml. Antes una
# sola fase bajaba todo, lo que obligaba a esperar los Excel de matriculas para
# poder tocar pauta. El costo del cambio, dicho de frente: ya no es un unico
# login a SharePoint sino uno por automatizacion que lo necesite.
ETAPAS: dict[str, tuple[str, str]] = {
    "contact_details": ("Contact Details (Bronze + Silver)", "etapa_contact_details"),
    "recibos":         ("Recibos (Bronze)",                  "etapa_recibos"),
    "pauta":           ("Pauta (Bronze + Silver)",           "etapa_pauta"),
    "metas_generales": ("Metas Generales (consolidado)",     "etapa_metas_generales"),
    "matriculas":      ("Matriculas (Bronze + Silver)",      "etapa_matriculas"),
    "leads":           ("Consolidado Leads",                 "etapa_leads"),
    "metas":           ("Metas (7 salidas, etapa final)",    "etapa_metas"),
}

# metas_generales NO esta en ORDEN: quedo DESHABILITADA (11-nov-2026).
# El "Historico Metas.xlsx" que regeneraba se lee ahora del LANDING, que es
# el archivo que mantiene Growth y que ya trae el grano Cohorte completo
# (1.326 filas, hasta ENE_27, ACTIVO LEADS al 100%). Tener las dos cosas
# significaba que esta etapa sobreescribia Gold/Metas/Dana/ con su propia
# version y las etapas de abajo leian esa, no la de Growth.
# Sigue en ETAPAS: se puede correr a mano con --solo metas_generales.
# OJO: mientras este deshabilitada, Gold/Metas/Dana/metas_canal.parquet y
# metas_canal_cohorte.parquet NO se actualizan (nadie mas los escribe).
#
# contact_details TAMPOCO esta en ORDEN: quedo DESHABILITADA (27-nov-2026).
# Decision del equipo: Contact Details lo produce el pipeline de Airflow y este
# flujo solo lo CONSUME, desde la ruta RAIZ. Leads y matriculas lo bajan de ahi
# (insumos.contact_details_silver_key en config.yaml) y se siguen publicando
# bajo Dana/, igual que antes.
#
# Se verifico antes de apagarla: con el mismo Clever, el Consolidado Leads sale
# IDENTICO con el silver de la raiz o con el de Dana en las 16 cohortes
# cerradas. Solo cambian las abiertas, porque el bronze de la raiz es mas
# reciente.
#
# Sigue en ETAPAS: se puede correr a mano con --solo contact_details, pero eso
# publica en Bronze/Silver de Dana/ y ya nadie lee esas rutas.
ORDEN = ["recibos", "pauta", "matriculas", "leads", "metas"]

# De que depende cada etapa. Es la verdad para el orden Y para el paralelismo:
# dos etapas sin dependencia entre si pueden correr juntas.
#
#   contact_details ──┬─> matriculas ──┐
#   recibos ──────────┘                │
#                     └─> leads ───────┤
#   pauta ─────────────────────────────┼─> metas
#   metas_generales ───┬───────────────┘
#                      └─> leads
#
#   contact_details  baja el Excel del anio vivo. No depende de nada.
#   recibos          baja de SharePoint el recibo mas reciente. No depende de nada.
#   pauta            baja los Excel de canal + la TRM. No depende de nada.
#   metas_generales  baja sus Excel del Landing de S3. No depende de nada.
#   matriculas       su bronze enriquece con N_Cedula/Email_Recibos leyendo el
#                    Recibos.parquet de 'recibos', y cruza el silver de
#                    contact details.
#   leads            necesita el silver de contact details, y el
#                    "Historico Metas.xlsx" que regenera metas_generales
#                    (de ahi sale ACTIVO LEADS / Programa_Activo).
#   metas            necesita TODO: Consolidado_Leads, los dos
#                    Matriculas_*_Validadas, los Silver de pauta y el
#                    Historico Metas regenerado.
#
# Las cuatro de la primera tanda no se pisan: cada una escribe en su propio
# archivo del workspace.
DEPENDENCIAS: dict[str, list[str]] = {
    "contact_details": [],
    "recibos":         [],
    "pauta":           [],
    "metas_generales": [],
    # Ya NO dependen de la etapa 'contact_details': ese insumo se baja de la
    # ruta RAIZ, que mantiene Airflow. Ver el comentario sobre ORDEN.
    "matriculas":      ["recibos"],
    "leads":           [],
    "metas":           ["recibos", "pauta", "matriculas", "leads"],
}

# Un plan arrastra los prerrequisitos, siempre en el orden de ORDEN.
# Ahora cada automatizacion se puede pedir sola: ya no arrastra 'descargar'.
PLANES: dict[str, list[str]] = {
    "all":             ORDEN,
    "contact_details": ["contact_details"],
    "recibos":         ["recibos"],
    "pauta":           ["pauta"],
    "metas_generales": ["metas_generales"],
    "matriculas":      ["recibos", "matriculas"],
    "leads":           ["leads"],
    "metas":           ORDEN,
}

WORKSPACE_DEFAULT = DIR_FLUJO / "_workspace"


def niveles(seleccion: list[str]) -> list[list[str]]:
    """Agrupa la seleccion en tandas: todo lo de una tanda puede correr junto.

    Solo cuentan las dependencias que esten DENTRO de la seleccion -- si se
    pide --solo metas, no se exige que corran las otras cinco (puede que ya
    esten hechas de una corrida anterior; el chequeo de insumos de cada etapa
    es el que avisa si falta algo de verdad)."""
    pendientes = [e for e in ORDEN if e in seleccion]
    hechas: set[str] = set()
    tandas = []
    while pendientes:
        tanda = [e for e in pendientes
                 if all(d in hechas for d in DEPENDENCIAS[e] if d in seleccion)]
        if not tanda:                      # no deberia pasar: el grafo es un DAG
            tanda = [pendientes[0]]
        tandas.append(tanda)
        hechas.update(tanda)
        pendientes = [e for e in pendientes if e not in hechas]
    return tandas


def listar() -> None:
    print("\nETAPAS (en orden de ejecucion):")
    for nombre in ORDEN:
        deps = DEPENDENCIAS[nombre]
        print("  {:<17} {:<38} depende de: {}".format(
            nombre, ETAPAS[nombre][0], ", ".join(deps) if deps else "-"))
    print("\nPLANES:")
    for plan, etapas in PLANES.items():
        print("  {:<17} {}".format(plan, " -> ".join(etapas)))
    print("\nTANDAS del plan 'all' (lo de cada tanda puede ir en paralelo):")
    for i, tanda in enumerate(niveles(ORDEN), 1):
        print("  {}. {}".format(i, " | ".join(tanda)))
    print()


def comando_etapa(etapa: str, workspace: str, config: str | None = None,
                  re_descargar: bool = False, cd_completo: bool = False) -> list[str]:
    """El comando que corre UNA etapa en su propio proceso.

    Lo usan el modo --paralelo y la GUI (tablero.py), para no tener dos
    definiciones de 'como se invoca una etapa' que se puedan desincronizar."""
    cmd = [sys.executable, str(DIR_FLUJO / "main.py"), "--solo", etapa,
           "--workspace", str(workspace)]
    if config:
        cmd += ["--config", str(config)]
    if re_descargar:
        cmd.append("--re-descargar")
    if cd_completo:
        cmd.append("--cd-completo")
    return cmd


def _correr_subproceso(etapa: str, args, dir_logs: Path) -> tuple[str, int, str]:
    """Corre una etapa aislada y devuelve (etapa, returncode, salida)."""
    cmd = comando_etapa(etapa, args.workspace, args.config,
                        args.re_descargar, args.cd_completo)
    entorno = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
    r = subprocess.run(cmd, capture_output=True, text=True,
                       encoding="utf-8", errors="replace", env=entorno)
    salida = (r.stdout or "") + (r.stderr or "")
    try:
        dir_logs.mkdir(parents=True, exist_ok=True)
        (dir_logs / "{}.log".format(etapa)).write_text(salida, encoding="utf-8")
    except Exception:
        pass
    return etapa, r.returncode, salida


def correr_en_paralelo(seleccion: list[str], tandas: list[list[str]],
                       args, paralelo: int) -> int:
    """Corre las etapas por tandas, hasta `paralelo` a la vez dentro de cada una.

    POR QUE SUBPROCESOS Y NO HILOS: las etapas configuran los scripts
    vendorizados pisando sus constantes de modulo (mod.S3_KEY_* = ...). Dos
    etapas en el mismo proceso se sobreescribirian esas constantes entre si y
    una podria publicar en la clave de la otra. Un proceso por etapa lo hace
    imposible.

    POR QUE POR TANDAS Y NO UN SCHEDULER DINAMICO: la tanda siguiente espera a
    que termine TODA la anterior. Se pierde poco -- 'leads' depende de
    contact_details, que es justo la etapa mas lenta de su tanda, asi que de
    todos modos iba a esperarla -- y a cambio el orden es trivial de auditar.

    Si una etapa falla, no se arranca la tanda siguiente: igual que en el modo
    secuencial, seguir solo deja salidas a medias publicadas en S3."""
    dir_logs = Path(args.workspace) / "_logs"
    resultados: dict[str, str] = {}
    t_inicio = time.time()

    for i, tanda in enumerate(tandas, 1):
        print("\n{}\nTANDA {}/{}: {}\n{}".format(
            "=" * 78, i, len(tandas), " | ".join(tanda), "=" * 78))
        for e in tanda:
            print("  [{}] arrancando...".format(e))

        with ThreadPoolExecutor(max_workers=paralelo) as ex:
            futuros = {ex.submit(_correr_subproceso, e, args, dir_logs): e
                       for e in tanda}
            pendientes = set(futuros)
            while pendientes:
                hechos, pendientes = wait(pendientes, return_when=FIRST_COMPLETED)
                for f in hechos:
                    etapa, codigo, salida = f.result()
                    ok = codigo == 0
                    resultados[etapa] = "OK" if ok else "FALLO"
                    print("\n{}\n[{}] salida ({})\n{}".format(
                        "-" * 78, etapa, resultados[etapa], "-" * 78))
                    for linea in salida.rstrip().splitlines():
                        print("  [{}] {}".format(etapa, linea))
                    print("  [{}] log: {}".format(
                        etapa, dir_logs / "{}.log".format(etapa)))

        fallidas = [e for e in tanda if resultados.get(e) != "OK"]
        if fallidas:
            print("\n  Se detiene el flujo: fallo {} y las tandas siguientes "
                  "dependen de su salida.".format(fallidas), file=sys.stderr)
            break

    print("\n{}\nRESUMEN  ({:.1f}s en total)".format("=" * 78, time.time() - t_inicio))
    for nombre in seleccion:
        print("  {:<17} {}".format(nombre, resultados.get(nombre, "no corrio")))
    print("=" * 78)

    return 0 if (len(resultados) == len(seleccion)
                 and all(v == "OK" for v in resultados.values())) else 1


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Pipeline UMV Dana: SharePoint + S3 -> S3/Dana",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", default="all", choices=sorted(PLANES),
                    help="conjunto de etapas (default: all)")
    ap.add_argument("--solo", action="append", default=[], metavar="ETAPA",
                    help="correr SOLO esta etapa (repetible); ignora --plan")
    ap.add_argument("--skip", action="append", default=[], metavar="ETAPA",
                    help="saltar esta etapa (repetible)")
    ap.add_argument("--workspace", default=str(WORKSPACE_DEFAULT),
                    help="directorio de trabajo (default: ./_workspace)")
    ap.add_argument("--config", default=str(comun.RUTA_CONFIG))
    ap.add_argument("--re-descargar", action="store_true",
                    help="ignorar lo ya bajado y volver a traer todo")
    ap.add_argument("--cd-completo", action="store_true",
                    help="Contact Details: releer los 3 Excel en vez de reusar "
                         "los anios cerrados del parquet de S3")
    ap.add_argument("--paralelo", type=int, default=1, metavar="N",
                    help="correr hasta N etapas independientes a la vez "
                         "(default 1 = secuencial). Con 8 GB de RAM, 2.")
    ap.add_argument("--gui", action="store_true",
                    help="abrir la interfaz de escritorio y salir")
    ap.add_argument("--listar", action="store_true", help="mostrar etapas y planes")
    args = ap.parse_args()

    if args.listar:
        listar()
        return 0

    if args.gui:
        import tablero
        return tablero.main()

    desconocidas = [e for e in args.solo + args.skip if e not in ETAPAS]
    if desconocidas:
        print("ERROR: etapa(s) desconocida(s): {}\n  validas: {}".format(
            desconocidas, list(ETAPAS)), file=sys.stderr)
        return 2

    seleccion = args.solo if args.solo else list(PLANES[args.plan])
    seleccion = [e for e in ORDEN if e in seleccion and e not in args.skip]
    if not seleccion:
        print("No queda ninguna etapa por correr.", file=sys.stderr)
        return 2

    cfg = comun.cargar_config(args.config)
    if args.re_descargar:
        cfg.setdefault("opciones", {})["reusar_descargas"] = False
    if args.cd_completo:
        cfg["_forzar_cd_completo"] = True
    ws = comun.preparar_workspace(args.workspace)

    tandas = niveles(seleccion)
    paralelo = max(1, args.paralelo)

    print("=" * 78)
    print("PIPELINE UMV DANA")
    print("  Inicio    : {:%Y-%m-%d %H:%M:%S}".format(datetime.now()))
    print("  Workspace : {}".format(ws))
    print("  Bucket    : {}/{}".format(cfg["aws"]["bucket"], cfg["aws"]["raiz"]))
    print("  Etapas    : {}".format(" -> ".join(seleccion)))
    print("  Modo      : {}".format(
        "secuencial" if paralelo == 1 else
        "paralelo (hasta {} a la vez)".format(paralelo)))
    if paralelo > 1:
        print("  Tandas    : {}".format(
            "  ->  ".join(" | ".join(t) for t in tandas)))
    print("  Salidas   : bajo Dana/ (las rutas raiz del CAC no se tocan)")
    print("=" * 78)

    if paralelo > 1:
        return correr_en_paralelo(seleccion, tandas, args, paralelo)

    resultados: dict[str, str] = {}
    for nombre in seleccion:
        etiqueta, modulo = ETAPAS[nombre]
        print("\n{}\n[{}] {}\n{}".format("=" * 78, nombre, etiqueta, "=" * 78))
        t0 = time.time()
        try:
            mod = __import__(modulo)
            ok = mod.correr(cfg, ws)
        except Exception as e:
            import traceback
            traceback.print_exc()
            print("\n  [FALLO] {}: {}".format(nombre, e), file=sys.stderr)
            ok = False
        seg = time.time() - t0
        resultados[nombre] = "OK" if ok else "FALLO"
        print("\n  -> {} en {:.1f}s".format(resultados[nombre], seg))

        if not ok:
            # Se corta: las etapas siguientes dependen de la anterior y
            # seguir solo produce salidas a medias en S3.
            print("\n  Se detiene el flujo: '{}' fallo y lo que sigue depende "
                  "de su salida.".format(nombre), file=sys.stderr)
            break

    print("\n{}\nRESUMEN".format("=" * 78))
    for nombre in seleccion:
        print("  {:<17} {}".format(nombre, resultados.get(nombre, "no corrio")))
    print("=" * 78)

    return 0 if all(v == "OK" for v in resultados.values()) and \
        len(resultados) == len(seleccion) else 1


if __name__ == "__main__":
    sys.exit(main())
