"""
Etapa FINAL — METAS: las 7 salidas de metas.py, todas publicadas en S3.

Es la ultima etapa del flujo y la que cierra el circulo: de aca sale lo que
consume el tablero C Primario.

Corre metas.py como SUBPROCESO con cwd = <workspace>/medallion, que es el cwd
contra el que estan escritas sus rutas (mismo criterio que el CWD_OVERRIDE de
Pipeline Orquestado/main.py para metas_generales.py).

Es la ultima etapa porque depende de casi todo lo anterior:
    ./Consolidado_Leads.parquet                  <- etapa 'leads'
    ../Bases Parquet/Matriculas_Validadas.parquet      <- etapa 'matriculas'
    ../Bases Parquet/Matriculas_Mes_Validadas.parquet  <- etapa 'matriculas'
    ../Contact_Details_Consolidado.parquet        <- etapa 'contact_details'
    ./Historico Metas.xlsx                        <- S3 Landing/Metas (el de
                                                     Growth), NO la salida de
                                                     'metas_generales'
    ./Calendario.parquet, ./Estandarizacion_TRM.xlsx, ./Clever.xlsx,
    ./CPL_Clever.xlsx, ./Copia de Fechas...xlsx   <- los baja ESTA etapa
    ./Consolidado Matrículas {Mes,Cohorte Región,Mes Región}.parquet
    ./Silver/<canal>_Silver.parquet               <- Silver de pauta

EL INSUMO QUE ES SU PROPIA SALIDA
----------------------------------
metas.py lee ./consolidado_metas_mes.parquet (su RUTA_METAS_MES_IN) ademas de
escribirlo: el calculo es incremental, no reproducible desde cero. Decision
tomada: se deja asi. Para que el comportamiento sea el mismo corriendo en
cualquier equipo, esta etapa SIEMBRA ese archivo desde S3 (Dana/) antes de
arrancar. Sin eso, un workspace nuevo daria un resultado distinto al de un
workspace que ya corrio.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import comun

SCRIPT_REL = "Metas/metas.py"

INSUMOS = [
    "Consolidado_Leads.parquet",
    "../Bases Parquet/Matriculas_Validadas.parquet",
    "../Bases Parquet/Matriculas_Mes_Validadas.parquet",
    "../Contact_Details_Consolidado.parquet",
    "Historico Metas.xlsx",
    "Calendario.parquet",
    "Estandarizacion_TRM.xlsx",
    "Clever.xlsx",
    "CPL_Clever.xlsx",
    "Copia de Fechas de inicio  y fin cohortes .xlsx",
    "Consolidado Matrículas Mes.parquet",
    "Consolidado Matrículas Cohorte Región.parquet",
    "Consolidado Matrículas Mes Región.parquet",
]

# Lo que metas.py deja en medallion/ y esta etapa publica.
#   (nombre local, clave en config salidas.metas, obligatoria)
# Son las 7 salidas del script -- verificado contra sus constantes
# RUTA_SALIDA_* y contra lo que quedo en el workspace de la corrida del
# 3-nov-2026. El Excel de inversion es el unico opcional: solo se genera si
# hubo inversion que prorratear.
SALIDAS = [
    ("consolidado_metas_mes.parquet",      "mes",             True),
    ("consolidado_metas_cohorte.parquet",  "cohorte",         True),
    ("metas_mes_bi.parquet",               "mes_bi",          True),
    ("metas_cohorte_bi.parquet",           "cohorte_bi",      True),
    ("metas_por_canal_mes.parquet",        "canal_mes",       True),
    ("metas_por_canal_cohorte.parquet",    "canal_cohorte",   True),
    ("Inversion_Prorrateo_Por_Canal.xlsx", "inversion_excel", False),
]


def correr(cfg: dict, ws: Path) -> bool:
    comun.exportar_credenciales_al_entorno(cfg)
    base = ws / "medallion"
    s3 = comun.cliente_s3(cfg)
    sal = cfg["salidas"]["metas"]

    # --- insumos: los baja esta etapa ------------------------------------
    # Declara tambien lo que ya bajaron leads y pauta; las descargas son
    # idempotentes, asi que correr 'metas' sola no se cae por eso. Lo que SI
    # necesita de otra etapa son los Consolidado Matriculas en parquet (los
    # produce matriculas): si faltan, lo dice el chequeo de abajo.
    print("  -- insumos --")
    if not comun.descargar_insumos(cfg, ws, "metas", s3):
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

    # --- sembrar la salida previa (ver el docstring) ----------------------
    # NO es opcional: metas.py hace pl.read_parquet() directo sobre este
    # archivo y muere con FileNotFoundError si falta -- y lo hace a los ~140 s
    # de arrancar, no al principio. Asi que se exige ANTES de correr.
    previo = base / "consolidado_metas_mes.parquet"
    if not previo.exists():
        print("      -- sembrando la corrida previa desde S3 --")
        if not comun.bajar_de_s3(cfg, s3, sal["mes"], previo):
            print(
                "\n      [ERROR] no hay corrida previa en s3://{}/{}\n"
                "      metas.py la necesita como INSUMO (RUTA_METAS_MES_IN) y "
                "aborta sin ella.\n"
                "      Es el arranque en frio: hay que sembrar una vez el "
                "parquet de la\n"
                "      ultima corrida buena en esa clave y volver a correr."
                .format(cfg["aws"]["bucket"], comun.key_completa(cfg, sal["mes"])),
                file=sys.stderr)
            return False
        print("      (metas.py la usa como insumo: RUTA_METAS_MES_IN)")

    # --- chequeo de insumos ANTES de arrancar ----------------------------
    faltan = [p for p in INSUMOS if not (base / p).exists()]
    if faltan:
        print("      [ERROR] faltan insumos en el workspace:", file=sys.stderr)
        for p in faltan:
            print("         {}".format(p), file=sys.stderr)
        return False

    # Vivos (los produce la etapa 'pauta') + congelados (historia fija que
    # metas.py baja de la raiz Silver/Pauta/). Los congelados se cuentan igual:
    # si falta LinkedIn_Silver.parquet, metas.py lo salta y los cortes
    # jul/ago/oct-2024 pierden ~31,3 M de inversion sin que nada mas lo diga.
    canales = cfg["insumos"].get("pauta_canales", [])
    congelados = cfg["insumos"].get("pauta_canales_congelados", [])
    def _presentes(lista):
        return [c for c in lista
                if (base / "Silver" / "{}_Silver.parquet".format(c)).exists()]
    presentes = _presentes(canales)
    print("      Silver de pauta: {} de {} canales ({})".format(
        len(presentes), len(canales), ", ".join(presentes) or "ninguno"))
    if not presentes:
        print("      [aviso] sin ningun Silver de pauta la inversion sale en 0",
              file=sys.stderr)
    if congelados:
        falta_cong = [c for c in congelados if c not in _presentes(congelados)]
        print("      Silver congelado: {} de {} ({})".format(
            len(congelados) - len(falta_cong), len(congelados),
            ", ".join(_presentes(congelados)) or "ninguno"))
        if falta_cong:
            print("      [aviso] falta el historico congelado de {}: metas.py lo "
                  "bajara de S3; si tampoco esta alli, la inversion de 2024 baja"
                  .format(", ".join(falta_cong)), file=sys.stderr)

    # --- correr -----------------------------------------------------------
    print("\n      cwd    : {}".format(base))
    print("      script : {}".format(SCRIPT_REL))
    env = comun.entorno_subproceso()
    r = subprocess.run([sys.executable, SCRIPT_REL], cwd=str(base), env=env)
    if r.returncode != 0:
        print("      [ERROR] metas.py salio con codigo {}".format(r.returncode),
              file=sys.stderr)
        return False

    # --- publicar en Dana/ ------------------------------------------------
    # TODAS las salidas de metas.py, no solo el consolidado. Antes se subian 2
    # de 7 y las otras 5 quedaban en el workspace: el tablero no las veia y al
    # borrar el workspace se perdian.
    print("\n  -- subida a S3 ({} salidas) --".format(len(SALIDAS)))
    ok = True
    for nombre, clave_cfg, obligatoria in SALIDAS:
        key_rel = sal.get(clave_cfg)
        if not key_rel:
            print("      [ERROR] falta salidas.metas.{} en config.yaml".format(clave_cfg),
                  file=sys.stderr)
            ok = False
            continue
        local = base / nombre
        if not local.exists():
            if obligatoria:
                print("      [ERROR] metas.py no genero {}".format(nombre), file=sys.stderr)
                ok = False
            else:
                # El Excel de inversion solo sale si hubo inversion que
                # prorratear. Que falte no invalida el consolidado.
                print("      [aviso] metas.py no genero {} (opcional, sigo)".format(nombre))
            continue
        comun.subir_a_s3(cfg, s3, local, key_rel, nombre)
    return ok
