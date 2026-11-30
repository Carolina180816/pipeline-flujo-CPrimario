#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
PIPELINE UMV DANA — interfaz de escritorio
====================================================================================================
Una ventana para correr el pipeline sin acordarse de ningun comando, ver el
estado de cada automatizacion en vivo y revisar que hay publicado en S3.

    python tablero.py          (o doble click en ejecutar.bat)

Alimenta el tablero de Power BI "C Primario" y publica en S3 bajo Dana/.

TRES PESTANIAS
--------------
  Ejecucion       las 7 automatizaciones AGRUPADAS POR TANDA, con estado en
                  vivo, cronometro por etapa y el log coloreado
  Bases de datos  lo que el pipeline publica en S3, agrupado por la
                  automatizacion que lo produce, con la frescura de cada objeto
  Entorno         un chequeo de "listo para correr" con semaforo: credenciales,
                  vendor/, dependencias y workspace

POR QUE AGRUPAR POR TANDAS
--------------------------
Una lista plana de 7 etapas no dice nada del orden real. El pipeline no es una
secuencia: son cuatro automatizaciones independientes, despues dos, despues una.
Esa estructura es lo primero que hay que entender para saber que se puede correr
solo y que tiene que esperar, asi que la ventana la muestra tal cual, con las
dependencias como pastillas en cada fila en vez de un texto al final.

Las tandas de la izquierda son las del plan COMPLETO (main.niveles(ORDEN)): es
la estructura del DAG y no cambia. Lo que si cambia con la seleccion es el plan
EFECTIVO, que se recalcula y se muestra en la tira de arriba.

COMO EJECUTA
------------
No reimplementa nada: lanza `python main.py --solo <etapa>` por etapa, con
main.comando_etapa() -- la misma funcion que usa el modo --paralelo de la CLI.
Asi la interfaz y la consola no se pueden desincronizar, y las tandas salen de
main.niveles().

Cada etapa es un proceso aparte, y eso no es por comodidad: las etapas
configuran los scripts vendorizados pisando sus constantes de modulo
(mod.S3_KEY_* = ...), asi que dos en el mismo proceso se sobreescribirian esas
claves y una podria publicar en la ruta de la otra.

TKINTER NO ES THREAD-SAFE
-------------------------
Nada de lo que corre en un hilo toca un widget. El Ejecutor manda todo por una
cola y la ventana la drena con after(), que es el unico lugar que escribe en la
interfaz. El cronometro en vivo va por el mismo camino: un after() que relee el
estado, no un hilo que actualice labels.

POR QUE customtkinter
---------------------
Es tkinter por debajo -- o sea que no arrastra Qt ni un navegador -- pero con
widgets y tema oscuro decentes. Son ~2 MB. Si no esta instalado, el arranque
dice exactamente que correr.
====================================================================================================
"""

from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

DIR_FLUJO = Path(__file__).resolve().parent
sys.path.insert(0, str(DIR_FLUJO))

try:
    import customtkinter as ctk
except ImportError:                                            # pragma: no cover
    # Este mensaje no puede usar comun.comando_python(): comun se importa
    # abajo. Asi que se nombran las dos formas a mano.
    sys.exit(
        "\n  Falta customtkinter (es lo que le da el aspecto a la ventana).\n\n"
        "      pip install customtkinter\n"
        "      (si no tenes 'python' en el PATH:  py -3 -m pip install customtkinter)\n\n"
        "  O corre el pipeline por consola, que no necesita nada de esto:\n"
        "      python main.py --paralelo 4        (o:  py -3 main.py --paralelo 4)\n")

import comun                                                   # noqa: E402
import main as flujo                                           # noqa: E402

APP = "Pipeline UMV Dana"
RUTA_PREFS = DIR_FLUJO / "_tablero_prefs.json"

# Tope del buffer de log. Sin esto, una corrida larga (contact_details escupe
# miles de lineas) deja la ventana pesada y el re-render del filtro lento.
MAX_LINEAS_LOG = 6000


# =============================================================================
# PALETA
# =============================================================================
# Un solo lugar donde cambiar los colores.
COL_FONDO      = "#0f1218"
COL_PANEL      = "#171c26"
COL_PANEL_ALT  = "#1e2533"
COL_PANEL_HI   = "#252e40"
COL_BORDE      = "#2b3447"
COL_BORDE_HI   = "#3a4761"
COL_TEXTO      = "#e8ebf2"
COL_SUAVE      = "#aab3c5"
COL_TENUE      = "#78839a"
COL_ACENTO     = "#4a7dff"
COL_ACENTO_ALT = "#3563e0"
COL_LOG_FONDO  = "#0b0e14"

VERDE   = "#3ecf8e"
AMBAR   = "#e8b23a"
ROJO    = "#f0616d"
AZUL    = "#6b9bff"

# clave -> (texto, fondo de la pastilla, color del texto, color del punto)
ESTADOS = {
    "pendiente": ("pendiente", "#2b3447", COL_TENUE, COL_TENUE),
    "esperando": ("en cola",   "#2f3a52", COL_SUAVE, AZUL),
    "corriendo": ("corriendo", "#4a3a10", "#ffdd8a", AMBAR),
    "ok":        ("OK",        "#143d2a", "#9ff0c4", VERDE),
    "fallo":     ("FALLO",     "#451419", "#ffb3ba", ROJO),
    "cancelado": ("cancelado", "#3a3218", "#e6d6a8", COL_TENUE),
    "omitida":   ("sin marcar", "#232b3b", COL_TENUE, COL_TENUE),
}

# Cada etapa es una automatizacion: baja lo suyo y publica lo suyo.
DESCRIPCIONES = {
    "contact_details": "Baja el Excel del año vivo y reusa los años cerrados del parquet de S3. Bronze + Silver.",
    "recibos":         "Busca en SharePoint el recibo más reciente y lo pasa a Bronze. Insumo de matrículas.",
    "pauta":           "Baja los Excel de Facebook, Google y Tiktok + la TRM. Bronze + Silver por canal.",
    "metas_generales": "DESHABILITADA (11-nov-2026, no está en ORDEN). Bajaba sus Excel del Landing de S3 para armar metas_canal y regenerar el Histórico Metas; hoy leads y metas leen el Histórico del Landing.",
    "matriculas":      "Baja los 4 Consolidado Matrículas. Bronze + Silver en sus dos granos: cohorte y mes.",
    "leads":           "Baja Clever y Referidos. Los une con Contact Details en el Consolidado Leads.",
    "metas":           "Etapa final: cruza las metas contra el real y publica las 7 salidas del tablero.",
}

# Lo que cada automatizacion trae de afuera, para que la fila lo diga sin
# tener que abrir el config.
ORIGENES = {
    "contact_details": "SharePoint + S3",
    "recibos":         "SharePoint (login propio)",
    "pauta":           "SharePoint",
    "metas_generales": "S3 Landing (login propio)",
    "matriculas":      "SharePoint",
    "leads":           "SharePoint + S3",
    "metas":           "SharePoint + S3",
}


# =============================================================================
# UTILIDADES
# =============================================================================
def formato_duracion(segundos: float) -> str:
    segundos = max(0.0, segundos)
    if segundos < 60:
        return "{:.0f}s".format(segundos)
    if segundos < 3600:
        return "{:d}m {:02d}s".format(int(segundos // 60), int(segundos % 60))
    return "{:d}h {:02d}m".format(int(segundos // 3600), int((segundos % 3600) // 60))


def edad_legible(cuando: datetime) -> tuple[str, str]:
    """(texto, color) de hace cuanto es un objeto de S3."""
    horas = (datetime.now(timezone.utc) - cuando.astimezone(timezone.utc)
             ).total_seconds() / 3600
    if horas < 1:
        return "hace {:.0f} min".format(max(1, horas * 60)), VERDE
    if horas < 48:
        return "hace {:.0f} h".format(horas), VERDE
    dias = horas / 24
    if dias < 14:
        return "hace {:.0f} días".format(dias), AMBAR
    return "hace {:.0f} días".format(dias), ROJO


def clasificar_linea(texto: str) -> str:
    """Severidad de una linea de log, para colorearla.

    Se mira el texto porque los scripts del pipeline no emiten niveles: marcan
    con prefijos ([ERROR], [aviso], [OK], [reuso]...). Es lo que hay, y alcanza
    para que un fallo salte a la vista en 3000 lineas."""
    t = texto.strip()
    tu = t.upper()
    if "[ERROR]" in tu or tu.startswith("ERROR") or "TRACEBACK" in tu or "FALLO" in tu:
        return "error"
    if "[AVISO]" in tu or tu.startswith("!") or "WARNING" in tu:
        return "aviso"
    if "[OK]" in tu or tu.startswith("OK:") or " OK" == tu[-3:]:
        return "ok"
    if "[REUSO]" in tu or "[OMITIDO]" in tu:
        return "tenue"
    if t.startswith("==") or t.startswith("--") or t.startswith("["):
        return "titulo"
    return "normal"


def cargar_prefs() -> dict:
    """Lo que se eligio la ultima vez. Es comodidad, no configuracion: si el
    archivo esta roto o no esta, se arranca con los defaults y listo."""
    try:
        return json.loads(RUTA_PREFS.read_text(encoding="utf-8"))
    except Exception:
        return {}


def guardar_prefs(datos: dict) -> None:
    try:
        RUTA_PREFS.write_text(json.dumps(datos, indent=2, ensure_ascii=False),
                              encoding="utf-8")
    except Exception:
        pass


def revisar_entorno(cfg: dict | None, error_cfg: str | None) -> list[dict]:
    """El chequeo de "listo para correr", como lista de verificaciones.

    Devuelve dicts {nivel, titulo, detalle, remedio} con nivel en
    ok | aviso | falla. Se calcula aca y no en la UI para poder re-correrlo con
    el boton sin reconstruir widgets."""
    checks: list[dict] = []

    # --- credenciales de AWS ---------------------------------------------
    if error_cfg:
        checks.append({
            "nivel": "falla", "titulo": "Credenciales de AWS",
            "detalle": error_cfg.strip().splitlines()[0] if error_cfg.strip() else "no se pudo leer el config",
            "remedio": "Copiá .env.example a .env y completá AWS_ACCESS_KEY_ID, "
                       "AWS_SECRET_ACCESS_KEY y S3_BUCKET."})
    else:
        checks.append({
            "nivel": "ok", "titulo": "Credenciales de AWS",
            "detalle": "bucket {} · región {} · key …{}".format(
                cfg["aws"]["bucket"], cfg["aws"]["region"],
                (cfg["aws"]["access_key"] or "")[-4:]),
            "remedio": ""})

    # --- .env -------------------------------------------------------------
    if comun.RUTA_DOTENV.exists():
        checks.append({
            "nivel": "ok", "titulo": "Archivo .env",
            "detalle": str(comun.RUTA_DOTENV), "remedio": ""})
    else:
        checks.append({
            "nivel": "aviso", "titulo": "Archivo .env",
            "detalle": "no existe; las credenciales tienen que venir del entorno",
            "remedio": "copy .env.example .env   (y completarlo)"})

    # --- SharePoint -------------------------------------------------------
    usuario = (cfg or {}).get("sharepoint", {}).get("usuario")
    clave = (cfg or {}).get("sharepoint", {}).get("clave")
    if usuario and clave:
        checks.append({
            "nivel": "ok", "titulo": "Credenciales de SharePoint",
            "detalle": "{} · cuenta de servicio, tiene que seguir SIN MFA".format(usuario),
            "remedio": ""})
    else:
        checks.append({
            "nivel": "falla", "titulo": "Credenciales de SharePoint",
            "detalle": "faltan SP_USER / SP_PASS",
            "remedio": "Completalas en .env. Sin ellas, las etapas que bajan de "
                       "SharePoint no pueden correr."})

    # --- vendor -----------------------------------------------------------
    try:
        import vendorizar
        total = len(vendorizar.ARCHIVOS)
        faltan = [d for d in vendorizar.ARCHIVOS
                  if not (DIR_FLUJO / "vendor" / d).exists()]
        if faltan:
            checks.append({
                "nivel": "falla", "titulo": "Lógica vendorizada (vendor/)",
                "detalle": "{} de {} archivos presentes. Falta: {}".format(
                    total - len(faltan), total, ", ".join(faltan[:4])),
                "remedio": "{} vendorizar.py   (necesita los repos de origen al lado)"
                            .format(comun.comando_python())})
        else:
            checks.append({
                "nivel": "ok", "titulo": "Lógica vendorizada (vendor/)",
                "detalle": "{} de {} archivos · corre sin los repos de origen".format(
                    total, total),
                "remedio": ""})
    except Exception as e:
        checks.append({
            "nivel": "aviso", "titulo": "Lógica vendorizada (vendor/)",
            "detalle": "no se pudo verificar: {}".format(e),
            "remedio": "{} vendorizar.py --verificar".format(comun.comando_python())})

    # --- dependencias -----------------------------------------------------
    requeridas = ["polars", "pandas", "pyarrow", "openpyxl", "fastexcel",
                  "boto3", "playwright", "yaml", "duckdb", "numpy",
                  "customtkinter"]
    faltantes, versiones = [], []
    for mod in requeridas:
        try:
            m = __import__(mod)
            versiones.append("{} {}".format(mod, getattr(m, "__version__", "")))
        except Exception:
            faltantes.append(mod)
    if faltantes:
        checks.append({
            "nivel": "falla", "titulo": "Dependencias de Python",
            "detalle": "faltan: {}".format(", ".join(faltantes)),
            "remedio": "pip install -r requirements.txt"})
    else:
        checks.append({
            "nivel": "ok", "titulo": "Dependencias de Python",
            "detalle": "las {} instaladas · Python {}".format(
                len(requeridas), sys.version.split()[0]),
            "remedio": ""})

    # --- workspace --------------------------------------------------------
    ws = Path(flujo.WORKSPACE_DEFAULT)
    if ws.exists():
        try:
            mb = sum(f.stat().st_size for f in ws.rglob("*") if f.is_file()) / 1048576
            detalle = "{} · {:,.0f} MB".format(ws, mb)
        except Exception:
            detalle = str(ws)
        plan = comun.leer_plan_contact_details(ws)
        if plan:
            detalle += " · último plan de Contact Details: {}".format(plan["motivo"])
        checks.append({"nivel": "ok", "titulo": "Workspace",
                       "detalle": detalle, "remedio": ""})
    else:
        checks.append({
            "nivel": "aviso", "titulo": "Workspace",
            "detalle": "{} todavía no existe".format(ws),
            "remedio": "Se crea solo en la primera corrida."})

    # --- chromium de playwright ------------------------------------------
    # No se puede saber a ciencia cierta sin arrancarlo; se chequea la cache.
    cache = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "ms-playwright"
    if cache.exists() and any(cache.glob("chromium*")):
        checks.append({"nivel": "ok", "titulo": "Chromium (Playwright)",
                       "detalle": "instalado en {}".format(cache), "remedio": ""})
    else:
        checks.append({
            "nivel": "aviso", "titulo": "Chromium (Playwright)",
            "detalle": "no lo encontré en la caché; el login a SharePoint lo necesita",
            "remedio": "playwright install chromium"})

    return checks


# =============================================================================
# EJECUTOR
# =============================================================================
class Ejecutor:
    """Corre las etapas en subprocesos y manda todo por una cola.

    La ventana no se bloquea porque nada de esto pasa en el hilo de tkinter: un
    hilo coordinador arma las tandas con main.niveles(), un hilo por etapa lee
    su stdout linea a linea, y la ventana drena la cola con after()."""

    def __init__(self, cola: queue.Queue):
        self.cola = cola
        self.procesos: dict[str, subprocess.Popen] = {}
        self.cancelado = threading.Event()
        self.hilo: threading.Thread | None = None

    @property
    def corriendo(self) -> bool:
        return self.hilo is not None and self.hilo.is_alive()

    def arrancar(self, seleccion, workspace, config, paralelo,
                 re_descargar, cd_completo):
        self.cancelado.clear()
        self.procesos.clear()
        self.hilo = threading.Thread(
            target=self._coordinar,
            args=(seleccion, workspace, config, paralelo, re_descargar, cd_completo),
            daemon=True)
        self.hilo.start()

    def cancelar(self):
        self.cancelado.set()
        for etapa, proc in list(self.procesos.items()):
            if proc.poll() is None:
                try:
                    proc.terminate()
                    self.cola.put(("log", etapa, "  >> cancelado por el usuario"))
                except Exception:
                    pass

    # -- interno ------------------------------------------------------------
    def _coordinar(self, seleccion, workspace, config, paralelo,
                   re_descargar, cd_completo):
        t0 = time.time()
        tandas = flujo.niveles(seleccion)
        resultados: dict[str, str] = {}

        self.cola.put(("inicio", None, tandas))
        for etapa in seleccion:
            self.cola.put(("estado", etapa, "esperando"))

        for indice, tanda in enumerate(tandas, 1):
            if self.cancelado.is_set():
                break
            self.cola.put(("tanda", indice, tanda))

            # El limite de paralelismo se respeta partiendo la tanda en lotes.
            for i in range(0, len(tanda), paralelo):
                if self.cancelado.is_set():
                    break
                lote = tanda[i:i + paralelo]
                hilos = []
                for etapa in lote:
                    h = threading.Thread(
                        target=self._correr_etapa,
                        args=(etapa, workspace, config, re_descargar,
                              cd_completo, resultados),
                        daemon=True)
                    hilos.append(h)
                    h.start()
                for h in hilos:
                    h.join()

            fallidas = [e for e in tanda if resultados.get(e) not in ("OK", None)]
            if fallidas:
                # Igual que en el modo secuencial: seguir solo dejaria salidas
                # a medias publicadas en S3.
                self.cola.put(("log", None,
                               "  [ERROR] Se detiene el pipeline: falló {} y lo "
                               "que sigue depende de su salida.".format(
                                   ", ".join(fallidas))))
                for e in seleccion:
                    if e not in resultados:
                        self.cola.put(("estado", e, "cancelado"))
                break

        self.cola.put(("fin", None, (resultados, time.time() - t0)))

    def _correr_etapa(self, etapa, workspace, config, re_descargar,
                      cd_completo, resultados):
        if self.cancelado.is_set():
            resultados[etapa] = "CANCELADO"
            self.cola.put(("estado", etapa, "cancelado"))
            return

        self.cola.put(("estado", etapa, "corriendo"))
        cmd = flujo.comando_etapa(etapa, workspace, config, re_descargar, cd_completo)
        self.cola.put(("log", etapa, "$ " + " ".join(cmd[1:])))

        dir_logs = Path(workspace) / "_logs"
        dir_logs.mkdir(parents=True, exist_ok=True)
        lineas = []
        t0 = time.time()
        try:
            entorno = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
            proc = subprocess.Popen(
                cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, encoding="utf-8", errors="replace",
                bufsize=1, env=entorno, cwd=str(DIR_FLUJO))
            self.procesos[etapa] = proc
            for linea in proc.stdout:
                linea = linea.rstrip()
                lineas.append(linea)
                self.cola.put(("log", etapa, linea))
            codigo = proc.wait()
        except Exception as e:
            self.cola.put(("log", etapa, "  [ERROR] no se pudo lanzar: {}".format(e)))
            codigo = -1

        try:
            (dir_logs / "{}.log".format(etapa)).write_text(
                "\n".join(lineas), encoding="utf-8")
        except Exception:
            pass

        if self.cancelado.is_set() and codigo != 0:
            resultados[etapa] = "CANCELADO"
            self.cola.put(("estado", etapa, "cancelado"))
        else:
            ok = codigo == 0
            resultados[etapa] = "OK" if ok else "FALLO"
            self.cola.put(("estado", etapa, "ok" if ok else "fallo"))
        self.cola.put(("duracion", etapa, time.time() - t0))


# =============================================================================
# FILA DE ETAPA
# =============================================================================
class FilaEtapa(ctk.CTkFrame):
    """Una automatizacion: check, nombre, de donde baja, dependencias como
    pastillas, estado y cronometro."""

    def __init__(self, master, nombre: str, etiqueta: str, deps: list[str],
                 al_cambiar=None):
        super().__init__(master, fg_color=COL_PANEL_ALT, corner_radius=10,
                         border_width=1, border_color=COL_BORDE)
        self.nombre = nombre
        self.estado_actual = "pendiente"
        self.var = ctk.BooleanVar(value=True)
        if al_cambiar:
            self.var.trace_add("write", lambda *_: al_cambiar())

        self.grid_columnconfigure(2, weight=1)

        # --- check + punto de estado -------------------------------------
        ctk.CTkCheckBox(self, text="", width=24, variable=self.var,
                        checkbox_width=18, checkbox_height=18,
                        fg_color=COL_ACENTO, hover_color=COL_ACENTO_ALT,
                        border_color=COL_BORDE_HI).grid(
            row=0, column=0, rowspan=3, padx=(12, 2), pady=11)

        self.punto = ctk.CTkLabel(self, text="●", width=18, text_color=COL_TENUE,
                                  font=ctk.CTkFont(size=15))
        self.punto.grid(row=0, column=1, rowspan=3, padx=(0, 6))

        # --- nombre + origen ---------------------------------------------
        cab = ctk.CTkFrame(self, fg_color="transparent")
        cab.grid(row=0, column=2, sticky="w", pady=(9, 0))
        ctk.CTkLabel(cab, text=nombre, text_color=COL_TEXTO, anchor="w",
                     font=ctk.CTkFont(size=14, weight="bold")).pack(side="left")
        ctk.CTkLabel(cab, text="  ·  {}".format(ORIGENES.get(nombre, "")),
                     text_color=COL_TENUE, anchor="w",
                     font=ctk.CTkFont(size=11)).pack(side="left")

        ctk.CTkLabel(self, text=DESCRIPCIONES.get(nombre, etiqueta),
                     text_color=COL_SUAVE, anchor="w", justify="left",
                     wraplength=430, font=ctk.CTkFont(size=11)).grid(
            row=1, column=2, sticky="w", pady=(1, 0))

        # --- dependencias como pastillas ---------------------------------
        # Mas legible que "depende de: a, b" al final de la linea: se ve de un
        # golpe si la etapa es autonoma o a quien espera.
        tira = ctk.CTkFrame(self, fg_color="transparent")
        tira.grid(row=2, column=2, sticky="w", pady=(3, 9))
        if deps:
            ctk.CTkLabel(tira, text="espera a", text_color=COL_TENUE,
                         font=ctk.CTkFont(size=10)).pack(side="left", padx=(0, 4))
            for d in deps:
                ctk.CTkLabel(tira, text=" {} ".format(d), text_color="#b9c6e4",
                             fg_color=COL_PANEL_HI, corner_radius=6, height=18,
                             font=ctk.CTkFont(size=10)).pack(side="left", padx=2)
        else:
            ctk.CTkLabel(tira, text="autónoma · no espera a nadie",
                         text_color=VERDE, font=ctk.CTkFont(size=10)).pack(side="left")

        # --- estado + cronometro -----------------------------------------
        self.pastilla = ctk.CTkLabel(self, text="pendiente", width=88, height=24,
                                     corner_radius=12, fg_color=COL_BORDE,
                                     text_color=COL_TENUE,
                                     font=ctk.CTkFont(size=11, weight="bold"))
        self.pastilla.grid(row=0, column=3, rowspan=3, padx=(8, 6))

        self.tiempo = ctk.CTkLabel(self, text="", width=62, text_color=COL_TENUE,
                                   anchor="e", font=ctk.CTkFont(size=11))
        self.tiempo.grid(row=0, column=4, rowspan=3, padx=(0, 12))

    # -- api ----------------------------------------------------------------
    def estado(self, clave: str):
        self.estado_actual = clave
        texto, fondo, color, punto = ESTADOS[clave]
        self.pastilla.configure(text=texto, fg_color=fondo, text_color=color)
        self.punto.configure(text_color=punto)
        self.configure(border_color=punto if clave in ("corriendo", "fallo") else COL_BORDE)

    def set_tiempo(self, segundos: float, vivo: bool = False):
        self.tiempo.configure(
            text=formato_duracion(segundos),
            text_color=AMBAR if vivo else COL_SUAVE)

    def reset(self):
        self.estado("pendiente" if self.var.get() else "omitida")
        self.tiempo.configure(text="")


# =============================================================================
# VENTANA
# =============================================================================
class Tablero(ctk.CTk):

    def __init__(self):
        super().__init__(fg_color=COL_FONDO)
        self.title(APP)
        self.geometry("1360x880")
        self.minsize(1140, 720)

        self.cola: queue.Queue = queue.Queue()
        self.ejecutor = Ejecutor(self.cola)
        self.filas: dict[str, FilaEtapa] = {}
        self.filas_bd: list[dict] = []
        self.arranques: dict[str, float] = {}
        self.lineas_log: list[tuple[str | None, str, str]] = []
        self.total_etapas = 0
        self.hechas = 0
        self.t_corrida: float | None = None
        self.prefs = cargar_prefs()

        # El config se carga tarde y sin reventar: si falta el .env, la ventana
        # tiene que abrir igual y decirlo en la pestaña Entorno.
        self.cfg = None
        self.error_cfg = None
        try:
            self.cfg = comun.cargar_config()
        except SystemExit as e:
            self.error_cfg = str(e)
        except Exception as e:
            self.error_cfg = "{}: {}".format(type(e).__name__, e)

        self.checks = revisar_entorno(self.cfg, self.error_cfg)

        # Los dos after() que se reprograman solos (la cola y el cronometro)
        # tienen que poder apagarse: si la ventana se destruye con uno pendiente,
        # tkinter lo dispara igual y tira 'invalid command name'. Se guardan los
        # ids para cancelarlos y se chequea la bandera antes de tocar widgets.
        self._vivo = True
        self._pendientes: list[str] = []

        self._encabezado()
        self._pestanias()
        self._aplicar_prefs()
        self._atajos()
        self.protocol("WM_DELETE_WINDOW", self._cerrar)
        self._pendientes.append(self.after(80, self._drenar))
        self._pendientes.append(self.after(250, self._tic))

    # ------------------------------------------------------------------ chrome
    def _encabezado(self):
        barra = ctk.CTkFrame(self, fg_color=COL_PANEL, corner_radius=0, height=82)
        barra.pack(fill="x")
        barra.pack_propagate(False)

        izq = ctk.CTkFrame(barra, fg_color="transparent")
        izq.pack(side="left", padx=24, pady=15)
        ctk.CTkLabel(izq, text=APP, text_color=COL_TEXTO,
                     font=ctk.CTkFont(size=23, weight="bold")).pack(anchor="w")
        ctk.CTkLabel(izq, text="alimenta el tablero C Primario  ·  publica en S3 bajo Dana/",
                     text_color=COL_TENUE,
                     font=ctk.CTkFont(size=11)).pack(anchor="w")

        der = ctk.CTkFrame(barra, fg_color="transparent")
        der.pack(side="right", padx=24)

        # Semaforo global: el resumen del chequeo de Entorno, siempre visible.
        fallas = sum(1 for c in self.checks if c["nivel"] == "falla")
        avisos = sum(1 for c in self.checks if c["nivel"] == "aviso")
        if fallas:
            txt, col = "  {} problema(s) — ver Entorno  ".format(fallas), ROJO
        elif avisos:
            txt, col = "  listo, con {} aviso(s)  ".format(avisos), AMBAR
        else:
            txt, col = "  listo para correr  ", VERDE
        self.chip_estado = ctk.CTkLabel(
            der, text=txt, height=26, corner_radius=13, fg_color=COL_PANEL_HI,
            text_color=col, font=ctk.CTkFont(size=11, weight="bold"))
        self.chip_estado.pack(anchor="e")

        destino = ("s3://{}/{}/…/Dana/".format(self.cfg["aws"]["bucket"],
                                               self.cfg["aws"]["raiz"])
                   if self.cfg else "sin credenciales — ver la pestaña Entorno")
        ctk.CTkLabel(der, text=destino, text_color=COL_TENUE,
                     font=ctk.CTkFont(size=10)).pack(anchor="e", pady=(4, 0))
        ctk.CTkLabel(der, text=str(flujo.WORKSPACE_DEFAULT), text_color=COL_TENUE,
                     font=ctk.CTkFont(size=10)).pack(anchor="e")

    def _pestanias(self):
        self.tabs = ctk.CTkTabview(
            self, fg_color=COL_PANEL, segmented_button_fg_color=COL_PANEL_ALT,
            segmented_button_selected_color=COL_ACENTO,
            segmented_button_selected_hover_color=COL_ACENTO_ALT,
            segmented_button_unselected_color=COL_PANEL_ALT,
            segmented_button_unselected_hover_color=COL_PANEL_HI,
            text_color=COL_TEXTO, border_width=0)
        self.tabs.pack(fill="both", expand=True, padx=18, pady=(12, 18))
        for t in ("Ejecución", "Bases de datos", "Entorno"):
            self.tabs.add(t)
        self._tab_ejecucion(self.tabs.tab("Ejecución"))
        self._tab_bases(self.tabs.tab("Bases de datos"))
        self._tab_entorno(self.tabs.tab("Entorno"))

    def _atajos(self):
        # Atajos sobre lo que de verdad se repite: correr, cortar, limpiar.
        self.bind("<Control-r>", lambda e: self._ejecutar())
        self.bind("<Control-R>", lambda e: self._ejecutar())
        self.bind("<Escape>", lambda e: self._detener())
        self.bind("<Control-l>", lambda e: self._log_limpiar())
        self.bind("<F5>", lambda e: self._refrescar_bases())

    # -------------------------------------------------------- tab 1: ejecucion
    def _tab_ejecucion(self, padre):
        padre.grid_columnconfigure(0, weight=11, uniform="e")
        padre.grid_columnconfigure(1, weight=9, uniform="e")
        padre.grid_rowconfigure(2, weight=1)

        # --- controles -----------------------------------------------------
        ctrl = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=10)
        ctrl.grid(row=0, column=0, columnspan=2, sticky="ew", pady=(6, 8))

        ctk.CTkLabel(ctrl, text="Plan", text_color=COL_TENUE,
                     font=ctk.CTkFont(size=11)).pack(side="left", padx=(14, 6), pady=13)
        self.var_plan = ctk.StringVar(value="all")
        ctk.CTkOptionMenu(ctrl, values=sorted(flujo.PLANES), variable=self.var_plan,
                          command=self._aplicar_plan, width=150,
                          fg_color=COL_PANEL, button_color=COL_ACENTO,
                          button_hover_color=COL_ACENTO_ALT,
                          text_color=COL_TEXTO).pack(side="left", pady=13)

        ctk.CTkLabel(ctrl, text="En paralelo", text_color=COL_TENUE,
                     font=ctk.CTkFont(size=11)).pack(side="left", padx=(18, 6))
        self.var_paralelo = ctk.StringVar(value="2")
        ctk.CTkSegmentedButton(
            ctrl, values=["1", "2", "3", "4"], variable=self.var_paralelo, width=150,
            fg_color=COL_PANEL, selected_color=COL_ACENTO,
            selected_hover_color=COL_ACENTO_ALT, unselected_color=COL_PANEL,
            unselected_hover_color=COL_PANEL_HI,
            text_color=COL_TEXTO).pack(side="left")

        self.var_redescargar = ctk.BooleanVar(value=False)
        ctk.CTkSwitch(ctrl, text="re-descargar todo", variable=self.var_redescargar,
                      progress_color=COL_ACENTO, button_color=COL_SUAVE,
                      text_color=COL_SUAVE, font=ctk.CTkFont(size=11),
                      switch_width=36, switch_height=18).pack(side="left", padx=(20, 0))

        self.var_cd_completo = ctk.BooleanVar(value=False)
        ctk.CTkSwitch(ctrl, text="Contact Details completo",
                      variable=self.var_cd_completo,
                      progress_color=COL_ACENTO, button_color=COL_SUAVE,
                      text_color=COL_SUAVE, font=ctk.CTkFont(size=11),
                      switch_width=36, switch_height=18).pack(side="left", padx=(14, 0))

        self.btn_parar = ctk.CTkButton(
            ctrl, text="Detener", width=92, state="disabled", command=self._detener,
            fg_color="#5e222a", hover_color="#7d2c36", text_color="#ffd9dd")
        self.btn_parar.pack(side="right", padx=(8, 14), pady=13)

        self.btn_correr = ctk.CTkButton(
            ctrl, text="Ejecutar", width=190, command=self._ejecutar,
            fg_color=COL_ACENTO, hover_color=COL_ACENTO_ALT,
            font=ctk.CTkFont(size=13, weight="bold"))
        self.btn_correr.pack(side="right", pady=13)

        # --- tira del plan efectivo ---------------------------------------
        # Las tandas de la izquierda son las del DAG completo; esta tira dice
        # que va a pasar con LO QUE ESTA MARCADO ahora.
        tira = ctk.CTkFrame(padre, fg_color=COL_PANEL_HI, corner_radius=8)
        tira.grid(row=1, column=0, columnspan=2, sticky="ew", pady=(0, 10))
        ctk.CTkLabel(tira, text="  plan efectivo  ", text_color=COL_TENUE,
                     font=ctk.CTkFont(size=10, weight="bold")).pack(
            side="left", padx=(10, 4), pady=7)
        self.lbl_tandas = ctk.CTkLabel(tira, text="", text_color="#c3cee8",
                                       anchor="w", font=ctk.CTkFont(size=11))
        self.lbl_tandas.pack(side="left", padx=4)

        # --- tandas con sus etapas -----------------------------------------
        izq = ctk.CTkScrollableFrame(padre, fg_color="transparent")
        izq.grid(row=2, column=0, sticky="nsew", padx=(0, 9))
        izq.grid_columnconfigure(0, weight=1)

        for i, tanda in enumerate(flujo.niveles(flujo.ORDEN), 1):
            caja = ctk.CTkFrame(izq, fg_color=COL_PANEL, corner_radius=12,
                                border_width=1, border_color=COL_BORDE)
            caja.pack(fill="x", pady=(0, 10))

            cab = ctk.CTkFrame(caja, fg_color="transparent")
            cab.pack(fill="x", padx=12, pady=(10, 2))
            ctk.CTkLabel(cab, text="TANDA {}".format(i), text_color=COL_ACENTO,
                         font=ctk.CTkFont(size=11, weight="bold")).pack(side="left")
            detalle = ("{} automatizaciones · corren a la vez".format(len(tanda))
                       if len(tanda) > 1 else "1 automatización")
            ctk.CTkLabel(cab, text="   {}".format(detalle), text_color=COL_TENUE,
                         font=ctk.CTkFont(size=10)).pack(side="left")

            for nombre in tanda:
                fila = FilaEtapa(caja, nombre, flujo.ETAPAS[nombre][0],
                                 flujo.DEPENDENCIAS[nombre],
                                 al_cambiar=self._seleccion_cambio)
                fila.pack(fill="x", padx=10, pady=4)
                self.filas[nombre] = fila

        # --- progreso -------------------------------------------------------
        pie = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=10)
        pie.grid(row=3, column=0, columnspan=2, sticky="ew", pady=(10, 4))
        self.progreso = ctk.CTkProgressBar(pie, height=8,
                                           progress_color=COL_ACENTO,
                                           fg_color=COL_PANEL)
        self.progreso.pack(fill="x", padx=14, pady=(12, 6))
        self.progreso.set(0)
        self.lbl_progreso = ctk.CTkLabel(pie, text="sin correr todavía",
                                         text_color=COL_TENUE, anchor="w",
                                         font=ctk.CTkFont(size=11))
        self.lbl_progreso.pack(anchor="w", padx=14, pady=(0, 10))

        # --- log -----------------------------------------------------------
        der = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=10)
        der.grid(row=2, column=1, sticky="nsew")
        der.grid_rowconfigure(1, weight=1)
        der.grid_columnconfigure(0, weight=1)

        cab = ctk.CTkFrame(der, fg_color="transparent")
        cab.grid(row=0, column=0, sticky="ew", padx=12, pady=(10, 6))
        ctk.CTkLabel(cab, text="Log", text_color=COL_TEXTO,
                     font=ctk.CTkFont(size=13, weight="bold")).pack(side="left")

        ctk.CTkButton(cab, text="limpiar", width=64, height=24,
                      command=self._log_limpiar, fg_color=COL_PANEL,
                      hover_color=COL_BORDE, text_color=COL_TENUE,
                      font=ctk.CTkFont(size=11)).pack(side="right")
        self.var_solo_errores = ctk.BooleanVar(value=False)
        ctk.CTkSwitch(cab, text="sólo errores", variable=self.var_solo_errores,
                      command=self._render_log, progress_color=ROJO,
                      button_color=COL_SUAVE, text_color=COL_TENUE,
                      font=ctk.CTkFont(size=11), switch_width=32,
                      switch_height=16).pack(side="right", padx=10)
        self.var_filtro = ctk.StringVar(value="todas")
        ctk.CTkOptionMenu(cab, values=["todas"] + list(flujo.ORDEN),
                          variable=self.var_filtro, command=lambda _v: self._render_log(),
                          width=152, height=26, fg_color=COL_PANEL,
                          button_color=COL_PANEL_HI, button_hover_color=COL_BORDE,
                          text_color=COL_SUAVE,
                          font=ctk.CTkFont(size=11)).pack(side="right", padx=6)

        self.log = ctk.CTkTextbox(der, fg_color=COL_LOG_FONDO, text_color="#c5cde0",
                                  border_width=0, wrap="none", activate_scrollbars=True,
                                  font=ctk.CTkFont(family="Consolas", size=11))
        self.log.grid(row=1, column=0, sticky="nsew", padx=12, pady=(0, 12))
        for tag, color in (("error", ROJO), ("aviso", AMBAR), ("ok", VERDE),
                           ("titulo", "#8fa6d8"), ("tenue", COL_TENUE),
                           ("etapa", COL_ACENTO), ("normal", "#c5cde0")):
            try:
                self.log.tag_config(tag, foreground=color)
            except Exception:
                pass
        self._mensaje_inicial()
        self._seleccion_cambio()

    def _mensaje_inicial(self):
        self.log.insert("end",
                        "{}\n\nElegí las automatizaciones y dale a Ejecutar "
                        "(Ctrl+R).\nEsc detiene, Ctrl+L limpia, F5 refresca "
                        "las bases de datos.\n".format(APP))

    # ---------------------------------------------------- tab 2: bases de datos
    def _tab_bases(self, padre):
        padre.grid_columnconfigure(0, weight=1)
        padre.grid_rowconfigure(1, weight=1)

        cab = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=10)
        cab.grid(row=0, column=0, sticky="ew", pady=(6, 10))
        izq = ctk.CTkFrame(cab, fg_color="transparent")
        izq.pack(side="left", padx=14, pady=11)
        ctk.CTkLabel(izq, text="Lo que este pipeline publica en S3",
                     text_color=COL_TEXTO, anchor="w",
                     font=ctk.CTkFont(size=13, weight="bold")).pack(anchor="w")
        ctk.CTkLabel(izq, text="agrupado por la automatización que lo produce · "
                              "todo bajo Dana/ — las rutas raíz que lee el CAC no se tocan",
                     text_color=COL_TENUE, anchor="w",
                     font=ctk.CTkFont(size=11)).pack(anchor="w")

        self.btn_refrescar = ctk.CTkButton(
            cab, text="Consultar S3  (F5)", width=150, command=self._refrescar_bases,
            fg_color=COL_ACENTO, hover_color=COL_ACENTO_ALT)
        self.btn_refrescar.pack(side="right", padx=14, pady=11)
        self.lbl_bd = ctk.CTkLabel(cab, text="", text_color=COL_TENUE,
                                   font=ctk.CTkFont(size=11))
        self.lbl_bd.pack(side="right", padx=4)

        self.lista_bd = ctk.CTkScrollableFrame(padre, fg_color="transparent")
        self.lista_bd.grid(row=1, column=0, sticky="nsew")
        self.lista_bd.grid_columnconfigure(0, weight=1)

        salidas = self._salidas_declaradas()
        if not salidas:
            ctk.CTkLabel(self.lista_bd,
                         text="Sin credenciales no puedo leer el config.\n"
                              "Mirá la pestaña Entorno.",
                         text_color=COL_TENUE,
                         font=ctk.CTkFont(size=12)).pack(pady=30)
            return

        # Agrupadas por automatizacion: el grupo ES la etapa que las produce,
        # asi que de paso contesta "quien genera esto".
        por_grupo: dict[str, list] = {}
        for grupo, key, nombre in salidas:
            por_grupo.setdefault(grupo, []).append((key, nombre))

        for grupo in self._orden_grupos(por_grupo):
            filas = por_grupo[grupo]
            caja = ctk.CTkFrame(self.lista_bd, fg_color=COL_PANEL, corner_radius=12,
                                border_width=1, border_color=COL_BORDE)
            caja.pack(fill="x", pady=(0, 10))

            titulo = ctk.CTkFrame(caja, fg_color="transparent")
            titulo.pack(fill="x", padx=12, pady=(10, 4))
            ctk.CTkLabel(titulo, text=grupo, text_color=COL_ACENTO,
                         font=ctk.CTkFont(size=12, weight="bold")).pack(side="left")
            produce = ("la produce la automatización '{}'".format(grupo)
                       if grupo in flujo.ETAPAS else
                       "la produce la automatización 'matriculas'")
            ctk.CTkLabel(titulo, text="   {} objeto(s) · {}".format(len(filas), produce),
                         text_color=COL_TENUE,
                         font=ctk.CTkFont(size=10)).pack(side="left")

            for key, nombre in filas:
                self.filas_bd.append(self._fila_bd(caja, key, nombre))

    def _orden_grupos(self, por_grupo: dict) -> list[str]:
        """Las automatizaciones en el orden del pipeline, y lo demas al final."""
        orden = [g for g in flujo.ORDEN if g in por_grupo]
        return orden + [g for g in por_grupo if g not in orden]

    def _fila_bd(self, padre, key, nombre):
        marco = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=8)
        marco.pack(fill="x", padx=10, pady=3)
        marco.grid_columnconfigure(1, weight=1)

        punto = ctk.CTkLabel(marco, text="●", width=16, text_color=COL_TENUE,
                             font=ctk.CTkFont(size=14))
        punto.grid(row=0, column=0, rowspan=2, padx=(10, 4), pady=7)

        ctk.CTkLabel(marco, text=nombre, text_color=COL_TEXTO, anchor="w",
                     font=ctk.CTkFont(size=12)).grid(row=0, column=1, sticky="w")
        ctk.CTkLabel(marco, text=key, text_color=COL_TENUE, anchor="w",
                     font=ctk.CTkFont(family="Consolas", size=10)).grid(
            row=1, column=1, sticky="w", pady=(0, 6))

        tam = ctk.CTkLabel(marco, text="—", width=78, text_color=COL_SUAVE,
                           anchor="e", font=ctk.CTkFont(size=11))
        tam.grid(row=0, column=2, rowspan=2, padx=6)
        edad = ctk.CTkLabel(marco, text="sin consultar", width=120,
                            text_color=COL_TENUE, anchor="e",
                            font=ctk.CTkFont(size=11))
        edad.grid(row=0, column=3, rowspan=2, padx=(0, 12))
        return {"key": key, "punto": punto, "tam": tam, "edad": edad}

    def _salidas_declaradas(self):
        """(grupo, key_relativa, nombre) de todo lo que el pipeline ESCRIBE.

        Sale del config, no de una lista a mano: si se agrega una salida en
        config.yaml aparece sola.

        Filtra por 'Dana/' a proposito. En salidas.contact_details convive una
        clave de LECTURA (historico_bronze_lectura, que apunta a la ruta raiz y
        este pipeline no produce); sin el filtro apareceria como si fuera una
        salida propia. 'Dana/' es justamente lo que distingue lo que se publica
        de lo que solo se consume."""
        if not self.cfg:
            return []
        sal = self.cfg["salidas"]
        filas = []

        def es_salida(key) -> bool:
            return isinstance(key, str) and "Dana/" in key

        # Los grupos planos {clave: key} se recorren TODOS, no una lista a
        # mano: al agregar una automatizacion nueva en config.yaml aparece sola
        # (con la lista fija, 'recibos' y 'metas_generales' quedaron invisibles).
        # 'pauta' y 'consolidados' van aparte porque su forma es distinta.
        for grupo, bloque in sal.items():
            if grupo in ("pauta", "consolidados") or not isinstance(bloque, dict):
                continue
            for clave, key in bloque.items():
                if es_salida(key):
                    filas.append((grupo, key, "{}.{}".format(grupo, clave)))
        pauta = sal.get("pauta") or {}
        for canal in pauta.get("canales", []):
            for capa in ("bronze", "silver"):
                if es_salida(pauta.get(capa)):
                    filas.append(("pauta", pauta[capa].format(canal=canal),
                                  "pauta.{}.{}".format(canal, capa)))
        for etiqueta, spec in (sal.get("consolidados") or {}).items():
            if es_salida(spec.get("key")):
                filas.append(("consolidados", spec["key"], etiqueta))
        return filas

    def _refrescar_bases(self):
        if not self.cfg or not self.filas_bd:
            return
        self.btn_refrescar.configure(state="disabled", text="consultando…")
        self.lbl_bd.configure(text="")
        for f in self.filas_bd:
            f["edad"].configure(text="…", text_color=COL_TENUE)

        def trabajo():
            # Hilo aparte: head_object es una llamada de red por objeto y
            # bloquear el hilo de tkinter congelaria la ventana.
            try:
                s3 = comun.cliente_s3(self.cfg)
                bucket = self.cfg["aws"]["bucket"]
                existen = frescas = 0
                for f in self.filas_bd:
                    key_abs = comun.key_completa(self.cfg, f["key"])
                    try:
                        h = s3.head_object(Bucket=bucket, Key=key_abs)
                        mb = h["ContentLength"] / 1048576
                        texto, color = edad_legible(h["LastModified"])
                        datos = ("{:,.1f} MB".format(mb), texto, color)
                        existen += 1
                        if color == VERDE:
                            frescas += 1
                    except Exception:
                        datos = ("—", "no existe todavía", COL_TENUE)
                    self.cola.put(("bd", f, datos))
                self.cola.put(("bd_resumen", None,
                               "{} de {} existen · {} con menos de 48 h".format(
                                   existen, len(self.filas_bd), frescas)))
            except Exception as e:
                self.cola.put(("bd_resumen", None, "error consultando S3: {}".format(e)))
            finally:
                self.cola.put(("bd_fin", None, None))

        threading.Thread(target=trabajo, daemon=True).start()

    # ---------------------------------------------------------- tab 3: entorno
    def _tab_entorno(self, padre):
        padre.grid_columnconfigure(0, weight=1)
        padre.grid_rowconfigure(1, weight=1)

        cab = ctk.CTkFrame(padre, fg_color=COL_PANEL_ALT, corner_radius=10)
        cab.grid(row=0, column=0, sticky="ew", pady=(6, 10))
        izq = ctk.CTkFrame(cab, fg_color="transparent")
        izq.pack(side="left", padx=14, pady=11)
        ctk.CTkLabel(izq, text="¿Está listo para correr?", text_color=COL_TEXTO,
                     anchor="w",
                     font=ctk.CTkFont(size=13, weight="bold")).pack(anchor="w")
        ctk.CTkLabel(izq, text="cada punto en rojo bloquea al menos una automatización",
                     text_color=COL_TENUE, anchor="w",
                     font=ctk.CTkFont(size=11)).pack(anchor="w")
        ctk.CTkButton(cab, text="Revisar de nuevo", width=140,
                      command=self._revisar_entorno,
                      fg_color=COL_ACENTO, hover_color=COL_ACENTO_ALT).pack(
            side="right", padx=14, pady=11)

        self.lista_entorno = ctk.CTkScrollableFrame(padre, fg_color="transparent")
        self.lista_entorno.grid(row=1, column=0, sticky="nsew")
        self.lista_entorno.grid_columnconfigure(0, weight=1)
        self._pintar_entorno()

    def _pintar_entorno(self):
        for w in self.lista_entorno.winfo_children():
            w.destroy()

        simbolos = {"ok": ("✓", VERDE), "aviso": ("!", AMBAR), "falla": ("✕", ROJO)}
        for c in self.checks:
            simbolo, color = simbolos[c["nivel"]]
            marco = ctk.CTkFrame(self.lista_entorno, fg_color=COL_PANEL,
                                 corner_radius=10, border_width=1,
                                 border_color=color if c["nivel"] != "ok" else COL_BORDE)
            marco.pack(fill="x", pady=(0, 8))
            marco.grid_columnconfigure(1, weight=1)

            ctk.CTkLabel(marco, text=simbolo, width=30, text_color=color,
                         font=ctk.CTkFont(size=17, weight="bold")).grid(
                row=0, column=0, rowspan=3, padx=(12, 4), pady=12)
            ctk.CTkLabel(marco, text=c["titulo"], text_color=COL_TEXTO, anchor="w",
                         font=ctk.CTkFont(size=13, weight="bold")).grid(
                row=0, column=1, sticky="w", pady=(11, 0))
            ctk.CTkLabel(marco, text=c["detalle"], text_color=COL_SUAVE, anchor="w",
                         justify="left", wraplength=980,
                         font=ctk.CTkFont(size=11)).grid(
                row=1, column=1, sticky="w", pady=(1, 0))
            if c["remedio"]:
                ctk.CTkLabel(marco, text="→ {}".format(c["remedio"]),
                             text_color=color, anchor="w", justify="left",
                             wraplength=980,
                             font=ctk.CTkFont(family="Consolas", size=11)).grid(
                    row=2, column=1, sticky="w", pady=(3, 11))
            else:
                ctk.CTkLabel(marco, text="", height=4).grid(row=2, column=1, pady=(0, 7))

    def _revisar_entorno(self):
        self.checks = revisar_entorno(self.cfg, self.error_cfg)
        self._pintar_entorno()
        fallas = sum(1 for c in self.checks if c["nivel"] == "falla")
        avisos = sum(1 for c in self.checks if c["nivel"] == "aviso")
        if fallas:
            self.chip_estado.configure(
                text="  {} problema(s) — ver Entorno  ".format(fallas), text_color=ROJO)
        elif avisos:
            self.chip_estado.configure(
                text="  listo, con {} aviso(s)  ".format(avisos), text_color=AMBAR)
        else:
            self.chip_estado.configure(text="  listo para correr  ", text_color=VERDE)

    # ------------------------------------------------------------- acciones
    def _aplicar_plan(self, plan):
        etapas = set(flujo.PLANES[plan])
        for nombre, fila in self.filas.items():
            fila.var.set(nombre in etapas)

    def _seleccion_cambio(self):
        """Recalcula el plan efectivo y lo que dice el boton Ejecutar."""
        seleccion = [n for n in flujo.ORDEN if self.filas[n].var.get()]
        if not seleccion:
            self.lbl_tandas.configure(text="no hay nada marcado")
            self.btn_correr.configure(text="Ejecutar")
        else:
            tandas = flujo.niveles(seleccion)
            self.lbl_tandas.configure(
                text="   →   ".join(" + ".join(t) for t in tandas))
            self.btn_correr.configure(
                text="Ejecutar {} etapa{}  (Ctrl+R)".format(
                    len(seleccion), "" if len(seleccion) == 1 else "s"))
        for nombre, fila in self.filas.items():
            if fila.estado_actual in ("pendiente", "omitida"):
                fila.estado("pendiente" if fila.var.get() else "omitida")

    def _log_limpiar(self):
        self.lineas_log.clear()
        self.log.delete("1.0", "end")
        self._mensaje_inicial()

    def _anotar(self, etapa, texto):
        self.lineas_log.append((etapa, texto, clasificar_linea(texto)))
        if len(self.lineas_log) > MAX_LINEAS_LOG:
            del self.lineas_log[:len(self.lineas_log) - MAX_LINEAS_LOG]
        if self._visible(etapa, clasificar_linea(texto)):
            self._escribir(etapa, texto)

    def _visible(self, etapa, tag) -> bool:
        filtro = self.var_filtro.get()
        if filtro != "todas" and etapa != filtro:
            return False
        if self.var_solo_errores.get() and tag not in ("error", "aviso"):
            return False
        return True

    def _escribir(self, etapa, texto):
        tag = clasificar_linea(texto)
        marca = "{:<16}".format(etapa) if etapa else " " * 16
        try:
            self.log.insert("end", marca, "etapa")
            self.log.insert("end", texto + "\n", tag)
        except Exception:
            # Si esta build de CTkTextbox no acepta tags en insert, el log
            # sigue sirviendo sin color -- no vale tirar la corrida por esto.
            self.log.insert("end", "{}{}\n".format(marca, texto))
        self.log.see("end")

    def _render_log(self):
        """Repinta el log con el filtro actual. Se hace de cero y no borrando
        lineas sueltas porque un Text no sabe filtrar: es mas simple y mas
        rapido reescribir el buffer que ya tenemos en memoria."""
        self.log.delete("1.0", "end")
        for etapa, texto, tag in self.lineas_log:
            if self._visible(etapa, tag):
                self._escribir(etapa, texto)

    def _ejecutar(self):
        if self.ejecutor.corriendo:
            return
        if self.error_cfg:
            self._anotar(None, "  [ERROR] No puedo correr: faltan credenciales. "
                               "Mirá la pestaña Entorno.")
            self.tabs.set("Entorno")
            return

        seleccion = [n for n in flujo.ORDEN if self.filas[n].var.get()]
        if not seleccion:
            self._anotar(None, "  [aviso] No hay ninguna automatización marcada.")
            return

        for n in flujo.ORDEN:
            self.filas[n].reset()
        self.arranques.clear()
        self.lineas_log.clear()
        self.log.delete("1.0", "end")
        self.total_etapas = len(seleccion)
        self.hechas = 0
        self.t_corrida = time.time()
        self.progreso.set(0)
        self.btn_correr.configure(state="disabled", text="corriendo…")
        self.btn_parar.configure(state="normal")
        self._guardar_prefs()

        self.ejecutor.arrancar(
            seleccion=seleccion,
            workspace=str(flujo.WORKSPACE_DEFAULT),
            config=str(comun.RUTA_CONFIG),
            paralelo=int(self.var_paralelo.get()),
            re_descargar=self.var_redescargar.get(),
            cd_completo=self.var_cd_completo.get())

    def _detener(self):
        if not self.ejecutor.corriendo:
            return
        self._anotar(None, "  [aviso] deteniendo…")
        self.btn_parar.configure(state="disabled")
        self.ejecutor.cancelar()

    # ---------------------------------------------------------- preferencias
    def _aplicar_prefs(self):
        p = self.prefs
        if p.get("paralelo") in ("1", "2", "3", "4"):
            self.var_paralelo.set(p["paralelo"])
        self.var_redescargar.set(bool(p.get("re_descargar")))
        self.var_cd_completo.set(bool(p.get("cd_completo")))
        etapas = p.get("etapas")
        if isinstance(etapas, list) and etapas:
            for nombre, fila in self.filas.items():
                fila.var.set(nombre in etapas)
        if p.get("plan") in flujo.PLANES:
            self.var_plan.set(p["plan"])
        self._seleccion_cambio()

    def _guardar_prefs(self):
        guardar_prefs({
            "etapas": [n for n in flujo.ORDEN if self.filas[n].var.get()],
            "paralelo": self.var_paralelo.get(),
            "re_descargar": bool(self.var_redescargar.get()),
            "cd_completo": bool(self.var_cd_completo.get()),
            "plan": self.var_plan.get(),
        })

    def _cerrar(self):
        self._guardar_prefs()
        self.destroy()

    def destroy(self):
        # Apagar los after() reprogramables ANTES de bajar la ventana.
        self._vivo = False
        for ident in self._pendientes:
            try:
                self.after_cancel(ident)
            except Exception:
                pass
        self._pendientes.clear()
        super().destroy()

    # ------------------------------------------------------------------- cola
    def _tic(self):
        """Cronometro en vivo. Va por after() y no por un hilo justamente
        porque toca labels: el hilo no puede."""
        if not self._vivo:
            return
        ahora = time.time()
        for nombre, t0 in self.arranques.items():
            fila = self.filas.get(nombre)
            if fila is not None and fila.estado_actual == "corriendo":
                fila.set_tiempo(ahora - t0, vivo=True)
        if self.ejecutor.corriendo and self.t_corrida:
            corriendo = [n for n, f in self.filas.items()
                         if f.estado_actual == "corriendo"]
            self.lbl_progreso.configure(
                text="{} de {} listas · {} en curso ({}) · {} transcurridos".format(
                    self.hechas, self.total_etapas, len(corriendo),
                    ", ".join(corriendo) or "—",
                    formato_duracion(ahora - self.t_corrida)))
        self._pendientes.append(self.after(250, self._tic))

    def _drenar(self):
        """Pasa lo que mandaron los hilos a los widgets. Unico lugar que toca
        la interfaz: tkinter no es thread-safe."""
        if not self._vivo:
            return
        try:
            while True:
                tipo, quien, dato = self.cola.get_nowait()

                if tipo == "log":
                    self._anotar(quien, dato)
                elif tipo == "estado":
                    self.filas[quien].estado(dato)
                    if dato == "corriendo":
                        self.arranques[quien] = time.time()
                elif tipo == "duracion":
                    self.filas[quien].set_tiempo(dato)
                    self.hechas += 1
                    self.progreso.set(self.hechas / max(1, self.total_etapas))
                elif tipo == "tanda":
                    self._anotar(None, "== TANDA {}: {} ==".format(
                        quien, " | ".join(dato)))
                elif tipo == "inicio":
                    self._anotar(None, "== plan: {} ==".format(
                        "   ->   ".join(" + ".join(t) for t in dato)))
                elif tipo == "fin":
                    resultados, segundos = dato
                    self._anotar(None, "")
                    self._anotar(None, "== RESUMEN ({}) ==".format(
                        formato_duracion(segundos)))
                    for n, v in resultados.items():
                        self._anotar(None, "   {:<17} {}".format(n, v))
                    fallaron = [n for n, v in resultados.items() if v != "OK"]
                    self.lbl_progreso.configure(
                        text="terminó en {} · {} OK · {}".format(
                            formato_duracion(segundos),
                            sum(1 for v in resultados.values() if v == "OK"),
                            "sin fallos" if not fallaron
                            else "falló: " + ", ".join(fallaron)))
                    self.btn_correr.configure(state="normal")
                    self.btn_parar.configure(state="disabled")
                    self._seleccion_cambio()
                elif tipo == "bd":
                    tam, texto, color = dato
                    quien["tam"].configure(text=tam)
                    quien["edad"].configure(text=texto, text_color=color)
                    quien["punto"].configure(text_color=color)
                elif tipo == "bd_resumen":
                    self.lbl_bd.configure(text=dato)
                elif tipo == "bd_fin":
                    self.btn_refrescar.configure(state="normal",
                                                 text="Consultar S3  (F5)")
        except queue.Empty:
            pass
        self._pendientes.append(self.after(80, self._drenar))


def main() -> int:
    ctk.set_appearance_mode("dark")
    Tablero().mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
