"""
comun.py — capa compartida del Pipeline UMV Dana.

Tres cosas, y nada de logica de negocio:

  1. Config: lee config.yaml y deja que el ENTORNO pise las credenciales.
  2. SharePoint: login headless (cuenta de servicio sin MFA) + descarga por
     nombre exacto de archivo. Mismo patron que
     Pipeline Orquestado/Bronze/matriculas_utils.py y Nueva Medallion/CAC/CAC.py.
  3. S3 + workspace: cliente, bajar/subir con backup, y el armado del
     directorio de trabajo.

PORTABILIDAD
------------
Nada de esto depende de donde este clonado el repo ni de que exista la
estructura de carpetas de la maquina de origen. El unico requisito es
Python con las dependencias de requirements.txt y `playwright install chromium`
una vez.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import boto3
import yaml

DIR_FLUJO = Path(__file__).resolve().parent
RUTA_CONFIG = DIR_FLUJO / "config.yaml"

LOGIN_TIMEOUT_MS = 60_000
API_TIMEOUT_MS = 120_000

# OJO: esto era 0 ("sin limite") y fue un error.
#
# Un 0 significa que una descarga estancada no falla NUNCA: la etapa se queda
# esperando para siempre, sin imprimir una sola linea, y en la interfaz se ve
# igual que un cuelgue. Paso el 5-nov-2026 con contact_details y metas: el log
# llegaba hasta el login y ahi se quedaba.
#
# Ahora hay un techo finito y generoso. Un ContactDetails de ~280 MB por la
# APIRequestContext de Playwright tarda varios minutos, asi que 20 minutos por
# archivo da margen de sobra y a la vez garantiza que un estancamiento termine
# en un error claro en vez de en un "pensando" eterno.
#
# Se puede subir (o volver a 0, a sabiendas) con SP_DOWNLOAD_TIMEOUT_MS.
#
# Ya NO se usa para el cuerpo del archivo: los bytes no pasan por Playwright
# (ver _bajar_streaming y el comentario de _resolver_lote_async). Queda para
# las llamadas a la API de listado, que si van por ahi.
DOWNLOAD_TIMEOUT_MS = int(os.getenv("SP_DOWNLOAD_TIMEOUT_MS", str(20 * 60_000)))

# Tamanio de chunk al bajar a disco. 1 MB: suficiente para no hacer miles de
# llamadas y chico para que la barra se mueva seguido.
CHUNK_BYTES = 1024 * 1024

# Cada cuanto refrescar la barra de progreso. En consola se reescribe en el
# lugar con \r; en la interfaz (stdout es un pipe, no una terminal) cada
# refresco seria una linea nueva, asi que ahi se emite mucho mas espaciado.
BARRA_SEG_TTY = 0.25
BARRA_SEG_PIPE = 3.0
BARRA_PCT_PIPE = 10.0

# =============================================================================
# 0. COMO SE INVOCA PYTHON EN ESTA MAQUINA
# =============================================================================
# Para EJECUTAR siempre se usa sys.executable, que es el interprete que ya esta
# corriendo: no hay que adivinar nada. Esto es solo para los MENSAJES de ayuda
# ("corre: python vendorizar.py"): en una PC donde python.exe no esta en el PATH
# y solo quedo el lanzador "py", ese mensaje manda a la persona a un comando que
# no existe.
_CMD_PY = None


def comando_python() -> str:
    """"python", "py -3" o la ruta del interprete actual: lo que de verdad
    funciona en esta maquina. Para armar mensajes, no para ejecutar.

    Se prueba ejecutando y no con which/where porque en Windows suele haber un
    stub de la Microsoft Store llamado python.exe que no corre nada."""
    global _CMD_PY
    if _CMD_PY is not None:
        return _CMD_PY

    import subprocess
    for cand in (["python"], ["py", "-3"]):
        try:
            r = subprocess.run(cand + ["-c", "import sys"],
                               capture_output=True, timeout=10)
            if r.returncode == 0:
                _CMD_PY = " ".join(cand)
                return _CMD_PY
        except Exception:
            continue
    # Ninguno en el PATH: la ruta absoluta siempre funciona.
    _CMD_PY = sys.executable
    return _CMD_PY


# =============================================================================
# 1. CONFIG
# =============================================================================
RUTA_DOTENV = DIR_FLUJO / ".env"


def cargar_dotenv(ruta: Path = RUTA_DOTENV) -> list[str]:
    """Carga <flujo>/.env al entorno y devuelve las claves que seteo.

    POR QUE NO python-dotenv: son 15 lineas y una dependencia menos que
    instalar en la PC destino. Formato habitual: 'CLAVE=valor', comentarios
    con '#', comillas opcionales alrededor del valor (utiles porque la clave
    de SharePoint tiene '@' y caracteres raros).

    Lo que YA este en el entorno NO se pisa: una variable exportada a mano (o
    la de un rol de AWS) gana sobre el archivo. Mismo criterio que usa
    cargar_config() con el YAML."""
    if not ruta.exists():
        return []
    puestas = []
    for linea in ruta.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        clave, _, valor = linea.partition("=")
        clave = clave.strip()
        valor = valor.strip().strip('"').strip("'")
        if clave and valor and clave not in os.environ:
            os.environ[clave] = valor
            puestas.append(clave)
    return puestas


def cargar_config(ruta: Path | str = RUTA_CONFIG) -> dict:
    # Antes de leer el YAML: el .env, para que el bloque de overrides lo vea.
    cargar_dotenv()

    with open(ruta, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)

    # El entorno gana. Asi se rota una credencial sin tocar el YAML, y asi se
    # corre en otro equipo sin dejar secretos en el archivo.
    aws = cfg["aws"]
    aws["access_key"] = os.getenv("AWS_ACCESS_KEY_ID") or aws.get("access_key")
    aws["secret_key"] = os.getenv("AWS_SECRET_ACCESS_KEY") or aws.get("secret_key")
    aws["region"] = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or aws.get("region")
    aws["bucket"] = os.getenv("S3_BUCKET") or aws.get("bucket")

    sp = cfg["sharepoint"]
    sp["usuario"] = os.getenv("SP_USER") or sp.get("usuario")
    sp["clave"] = os.getenv("SP_PASS") or sp.get("clave")

    faltan = [k for k in ("access_key", "secret_key", "bucket") if not aws.get(k)]
    if faltan:
        raise SystemExit(
            "\n  ERROR: faltan credenciales de AWS {}.\n\n"
            "  Copia .env.example a .env y completalo (es lo mas facil):\n"
            "      copy .env.example .env        (Windows)\n"
            "      cp .env.example .env          (Linux/Mac)\n\n"
            "  O exportalas al entorno: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,\n"
            "  S3_BUCKET. El .env vive en {} y no se sube a ningun repo."
            .format(faltan, DIR_FLUJO)
        )

    # SharePoint no se exige acá: las etapas de calculo corren sin el (con
    # reusar_descargas y el workspace ya poblado). Lo exige descargar_insumos()
    # cuando hay algo que bajar de verdad, con un mensaje que apunta al .env.
    return cfg


def exigir_sharepoint(cfg: dict) -> None:
    """Valida las credenciales de SharePoint.

    La llama descargar_insumos() solo cuando de verdad hay algo que bajar, y
    las etapas que hacen su propio login. Una etapa que corre con el workspace
    ya poblado no abre navegador y no tiene por que fallar por una credencial
    que no va a usar."""
    sp = cfg.get("sharepoint", {})
    if sp.get("usuario") and sp.get("clave"):
        return
    raise SystemExit(
        "\n  ERROR: faltan las credenciales de SharePoint.\n\n"
        "  Completa SP_USER y SP_PASS en {}\\.env  (copialo de .env.example).\n"
        "  Tiene que ser la cuenta de servicio SIN MFA: si le activan\n"
        "  verificacion en dos pasos, la descarga deja de funcionar."
        .format(DIR_FLUJO)
    )


# =============================================================================
# 2. SHAREPOINT
# =============================================================================
def _norm(s) -> str:
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return s.lower().strip()


def _odata(path: str) -> str:
    return quote(path.replace("'", "''"), safe="/()!*-_")


async def _login_microsoft(page, usuario: str, clave: str) -> None:
    """Login de Microsoft/Azure AD: 2 pantallas + el prompt 'Mantener sesion
    iniciada'. Requiere cuenta SIN verificacion en dos pasos."""
    print("      [login] correo...")
    await page.wait_for_selector('input[type="email"]', timeout=LOGIN_TIMEOUT_MS)
    await page.fill('input[type="email"]', usuario)
    await page.click("#idSIButton9")

    print("      [login] contrasena...")
    await page.wait_for_selector('input[type="password"]', timeout=LOGIN_TIMEOUT_MS)
    await page.fill('input[type="password"]', clave)
    await page.click("#idSIButton9")

    try:
        await page.wait_for_selector("#idSIButton9", timeout=15_000)
        await page.click("#idSIButton9")
    except Exception:
        pass  # el prompt KMSI no siempre aparece

    try:
        await page.wait_for_load_state("networkidle", timeout=20_000)
    except Exception:
        # SharePoint casi nunca llega a networkidle (trafico de fondo). El
        # login ya se completo, asi que no es un error.
        pass


async def _listar(req, web_url: str, carpeta: str) -> list[dict]:
    url = ("{}/_api/web/GetFolderByServerRelativeUrl('{}')"
           "/Files?$select=Name,ServerRelativeUrl,Length,TimeLastModified&$top=5000"
           ).format(web_url, _odata(carpeta))
    r = await req.get(url, headers={"Accept": "application/json;odata=nometadata"},
                      timeout=API_TIMEOUT_MS)
    if not r.ok:
        raise RuntimeError("SharePoint API {} listando {}".format(r.status, carpeta))
    return (await r.json()).get("value", [])


async def _resolver_lote_async(cfg: dict, pedidos: list[tuple[str, str, Path]]
                               ) -> tuple[list[dict], dict]:
    """Login + resolver cada pedido, SIN bajar un solo byte de contenido.

    Devuelve (resueltos, cookies):
        resueltos = [{nombre, destino, url, tamanio, modificado}]
        cookies   = {nombre: valor} de la sesion, para la descarga de afuera

    POR QUE LOS BYTES NO PASAN POR PLAYWRIGHT
    -----------------------------------------
    Antes el cuerpo del archivo se traia con ctx.request.get(...).body(), y con
    los archivos grandes el proceso quedaba congelado SIN trafico de red. El log
    del 5-nov-2026 mostro por que:

        Error: EPIPE: broken pipe, write
            at PipeTransport.send (playwright/driver/.../coreBundle.js)

    El driver Node de Playwright se muere al intentar pasarle el cuerpo a Python
    por su pipe de protocolo. La descarga HTTP ya habia terminado DENTRO del
    driver; lo que reventaba era el traspaso de esos bytes al proceso Python
    (el protocolo los serializa, asi que un archivo de 280 MB se convierte en
    cientos de MB de mensaje). Por eso no habia consumo de datos: no faltaba
    descargar nada, estaba trabado del otro lado.

    Y encaja con los tamanios: pauta (25/15/2 MB) y recibos (31 MB) pasaban;
    ContactDetails (280 MB) y Clever (70 MB) no.

    Asi que Playwright hace lo unico que solo el puede hacer -- el login
    interactivo de Microsoft -- y de ahi salen las cookies. Los bytes se bajan
    afuera, en streaming directo a disco, que ademas nunca tiene el archivo
    entero en memoria y permite una barra de progreso de verdad."""
    from playwright.async_api import async_playwright

    sp = cfg["sharepoint"]
    resueltos, errores = [], []
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        ctx = await browser.new_context()
        page = await ctx.new_page()
        try:
            await page.goto(sp["start_url"], timeout=LOGIN_TIMEOUT_MS)
            await _login_microsoft(page, sp["usuario"], sp["clave"])
            req = ctx.request
            print("      sitio: {}".format(sp["web_url"]))

            # El listado SI va por Playwright: es un JSON chico y ya esta
            # autenticado. Solo el cuerpo del archivo se saca de ese camino.
            cache: dict[str, list[dict]] = {}
            for carpeta, nombre, destino in pedidos:
                if carpeta not in cache:
                    cache[carpeta] = await _listar(req, sp["web_url"], carpeta)
                objetivo = _norm(nombre)
                match = next((a for a in cache[carpeta]
                              if _norm(a["Name"]) == objetivo), None)
                if match is None:
                    vistos = sorted(a["Name"] for a in cache[carpeta])
                    print("      [ERROR] no encontre '{}' en '{}'\n"
                          "              vistos: {}".format(nombre, carpeta, vistos),
                          file=sys.stderr)
                    errores.append(nombre)
                    continue
                resueltos.append({
                    "nombre": nombre,
                    "destino": destino,
                    "url": "{}/_api/web/GetFileByServerRelativeUrl('{}')/$value".format(
                        sp["web_url"], _odata(match["ServerRelativeUrl"])),
                    "tamanio": int(match.get("Length") or 0),
                    "modificado": (match.get("TimeLastModified") or "")[:10],
                })

            galletas = {c["name"]: c["value"] for c in await ctx.cookies()}
        finally:
            await browser.close()

    if errores:
        raise RuntimeError("no se pudieron ubicar en SharePoint: {}".format(errores))
    return resueltos, galletas


def _barra(bajado: int, total: int, velocidad: float) -> str:
    """Barra ASCII. ASCII a proposito: los bloques Unicode se rompen en una
    consola con codepage cp1252, y esto tiene que leerse igual en cmd, en Git
    Bash y en el log de la interfaz."""
    ancho = 24
    if total > 0:
        frac = min(1.0, bajado / total)
        llenos = int(frac * ancho)
        barra = "=" * llenos + (">" if llenos < ancho else "") + " " * (ancho - llenos - 1)
        pct = "{:5.1f}%".format(frac * 100)
        de = "{:>6.1f}/{:.1f} MB".format(bajado / 1048576, total / 1048576)
        if velocidad > 0:
            queda = (total - bajado) / velocidad
            eta = "  eta {:>4.0f}s".format(queda) if queda >= 1 else "  eta   0s"
        else:
            eta = ""
    else:
        # Sin Content-Length no hay porcentaje honesto que mostrar.
        barra = " " * ancho
        pct = "  ? %"
        de = "{:>6.1f} MB".format(bajado / 1048576)
        eta = ""
    return "[{}] {}  {}  {:>5.1f} MB/s{}".format(
        barra, pct, de, velocidad / 1048576, eta)


def _bajar_streaming(url: str, galletas: dict, destino: Path, nombre: str,
                     tamanio: int) -> int:
    """Baja a disco en chunks, con barra de progreso. Devuelve los bytes.

    Escribe a un .parcial y renombra al final: si se corta a mitad, no queda un
    Excel truncado que la etapa siguiente tome por bueno."""
    import urllib.request

    pedido = urllib.request.Request(url, headers={
        "Cookie": "; ".join("{}={}".format(k, v) for k, v in galletas.items()),
        "Accept": "*/*",
        # SharePoint rechaza el User-Agent por defecto de urllib en algunos
        # tenants; con uno de navegador no discute.
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/120.0 Safari/537.36"),
    })

    destino.parent.mkdir(parents=True, exist_ok=True)
    parcial = destino.with_suffix(destino.suffix + ".parcial")

    es_tty = sys.stdout.isatty()
    cada = BARRA_SEG_TTY if es_tty else BARRA_SEG_PIPE
    t0 = ultimo = time.time()
    ultimo_pct = -BARRA_PCT_PIPE
    bajado = 0

    # El timeout es por LECTURA de socket, no total: un archivo grande puede
    # tardar lo que tarde, pero si deja de llegar nada se corta.
    with urllib.request.urlopen(pedido, timeout=120) as r:
        total = tamanio or int(r.headers.get("Content-Length") or 0)
        print("      {}  ({:.1f} MB)".format(nombre, total / 1048576)
              if total else "      {}".format(nombre), flush=True)
        with open(parcial, "wb") as fh:
            while True:
                trozo = r.read(CHUNK_BYTES)
                if not trozo:
                    break
                fh.write(trozo)
                bajado += len(trozo)

                ahora = time.time()
                pct = (bajado / total * 100) if total else 0
                if es_tty:
                    mostrar = (ahora - ultimo) >= cada
                else:
                    # En un pipe cada refresco es una linea: se espacia por
                    # tiempo Y por porcentaje para no inundar el log.
                    mostrar = ((ahora - ultimo) >= cada
                               and (pct - ultimo_pct) >= BARRA_PCT_PIPE)
                if mostrar:
                    vel = bajado / max(0.001, ahora - t0)
                    linea = "      " + _barra(bajado, total, vel)
                    if es_tty:
                        sys.stdout.write("\r" + linea)
                        sys.stdout.flush()
                    else:
                        print(linea, flush=True)
                    ultimo, ultimo_pct = ahora, pct

    if es_tty:
        sys.stdout.write("\r" + " " * 100 + "\r")
        sys.stdout.flush()

    # Verificar el tamanio ANTES de dar el archivo por bueno.
    #
    # urllib NO comprueba que lleguen los bytes que anuncio el Content-Length:
    # si el servidor corta la conexion a mitad, read() devuelve b"" y el bucle
    # termina de lo mas normal, sin excepcion. Sin este chequeo un Excel
    # truncado se renombraba al nombre final y la etapa siguiente lo tomaba por
    # completo -- calculando sobre datos a medias y sin que nadie se enterara.
    # Verificado con un servidor que corta a los 2 MB de 40: pasaba.
    if total and bajado != total:
        parcial.unlink(missing_ok=True)
        raise RuntimeError(
            "descarga incompleta: llegaron {:,} de {:,} bytes ({:.1f}%). "
            "El archivo se descarto para que nadie lo tome por bueno."
            .format(bajado, total, bajado / total * 100))

    parcial.replace(destino)
    return bajado


async def _fechas_async(cfg: dict, pedidos: list[tuple[str, str]],
                        completo: bool = False) -> dict:
    """Solo las fechas de modificacion, sin bajar bytes: para el resumen basta
    listar la carpeta. Un ContactDetails pesa 260 MB, asi que preguntar la
    fecha y descargar el archivo no pueden ser la misma operacion.

    completo=False -> 'YYYY-MM-DD' (lo que muestra el resumen).
    completo=True  -> el TimeLastModified entero, con hora. Lo necesita
        ya_esta()/descargar_insumos para decidir si lo que esta en el workspace
        sigue sirviendo: con solo la fecha, un archivo que Growth actualiza a
        mediodia se veria igual que la copia que bajamos a las 9 am."""
    from playwright.async_api import async_playwright

    sp = cfg["sharepoint"]
    carpetas = sp["carpetas"]
    fechas = {}
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        ctx = await browser.new_context()
        page = await ctx.new_page()
        try:
            await page.goto(sp["start_url"], timeout=LOGIN_TIMEOUT_MS)
            await _login_microsoft(page, sp["usuario"], sp["clave"])
            req = ctx.request

            # Una sola llamada por carpeta, no por archivo.
            cache: dict[str, list] = {}
            for logica, nombre in pedidos:
                carpeta = carpetas.get(logica)
                if carpeta is None:
                    continue
                if carpeta not in cache:
                    cache[carpeta] = await _listar(req, sp["web_url"], carpeta)
                objetivo = _norm(nombre)
                m = next((a for a in cache[carpeta] if _norm(a["Name"]) == objetivo), None)
                if m:
                    crudo = m.get("TimeLastModified", "") or ""
                    fechas[(logica, nombre)] = crudo if completo else crudo[:10]
        finally:
            await browser.close()
    return fechas


def fechas_en_sharepoint(cfg: dict, pedidos: list[tuple[str, str]],
                         completo: bool = False) -> dict:
    """{(carpeta_logica, archivo): 'YYYY-MM-DD'} de los origenes en SharePoint.
    Con completo=True la fecha trae la hora (ver _fechas_async)."""
    if not pedidos:
        return {}
    return asyncio.run(_fechas_async(cfg, pedidos, completo))


def descargar_de_sharepoint(cfg: dict, pedidos: list[tuple[str, str, Path]]) -> None:
    """Baja de SharePoint los `pedidos`, que ya vienen filtrados por quien
    llama (los que se reusan no llegan acá).

    DOS FASES, Y NO ES UN DETALLE
    -----------------------------
      1. Playwright: UN solo login para todo el lote (cada login cuesta ~15 s)
         y resolver nombre -> URL + tamanio. Despues se cierra el navegador.
      2. Descarga en streaming a disco, con barra de progreso, sin Playwright
         en el medio -- ver _resolver_lote_async para el por que (el driver
         Node moria con EPIPE al pasar archivos grandes).

    Cerrar el navegador antes de bajar tambien libera la memoria de Chromium
    justo cuando viene la parte pesada."""
    if not pedidos:
        print("      (nada que bajar de SharePoint)")
        return

    resueltos, galletas = asyncio.run(_resolver_lote_async(cfg, pedidos))
    if not galletas:
        raise RuntimeError(
            "el login no dejo cookies de sesion: sin ellas no se puede bajar "
            "nada por fuera de Playwright")

    errores = []
    for i, item in enumerate(resueltos, 1):
        print("      [{}/{}] bajando...".format(i, len(resueltos)), flush=True)
        t0 = time.time()
        try:
            n = _bajar_streaming(item["url"], galletas, item["destino"],
                                 item["nombre"], item["tamanio"])
        except Exception as e:
            print("      [ERROR] {}: {}".format(item["nombre"], e), file=sys.stderr)
            errores.append(item["nombre"])
            continue
        seg = time.time() - t0
        print("      [OK] {:<34} {:>8.1f} MB en {:>5.0f}s  {:>5.1f} MB/s  (SP {})"
              .format(item["nombre"][:34], n / 1048576, seg,
                      n / 1048576 / max(0.001, seg), item["modificado"]),
              flush=True)

    if errores:
        raise RuntimeError("no se pudieron bajar: {}".format(errores))


# =============================================================================
# 3. S3
# =============================================================================
def cliente_s3(cfg: dict):
    """Cliente con reintentos agresivos.

    POR QUE: las salidas de este flujo son de 90-150 MB, asi que boto3 las sube
    en multipart. El 3-nov-2026 la subida de Consolidado_Leads murio con
    EndpointConnectionError en la parte 13 despues de 355 s de calculo -- un
    corte de red transitorio tiro a la basura la etapa entera. Con el modo
    'adaptive' y 10 intentos, un corte de una parte se reintenta en vez de
    perder todo el trabajo."""
    from botocore.config import Config
    aws = cfg["aws"]
    return boto3.client(
        "s3",
        aws_access_key_id=aws["access_key"],
        aws_secret_access_key=aws["secret_key"],
        region_name=aws["region"],
        config=Config(
            retries={"max_attempts": 10, "mode": "adaptive"},
            connect_timeout=30,
            read_timeout=120,
        ),
    )


def key_completa(cfg: dict, key_relativa: str) -> str:
    return "{}/{}".format(cfg["aws"]["raiz"].rstrip("/"), key_relativa.lstrip("/"))


def existe_en_s3(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def bajar_de_s3(cfg: dict, s3, key_relativa: str, destino: Path) -> bool:
    bucket = cfg["aws"]["bucket"]
    key = key_completa(cfg, key_relativa)
    try:
        destino.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(bucket, key, str(destino))
        print("      [OK] {:<46} {:>8.1f} MB  (S3)".format(
            destino.name[:46], destino.stat().st_size / 1048576))
        return True
    except Exception as e:
        print("      [FALTA] s3://{}/{}  ({})".format(bucket, key, e), file=sys.stderr)
        return False


def subir_a_s3(cfg: dict, s3, local: Path, key_relativa: str, etiqueta: str = "") -> None:
    """Sube con backup opcional del objeto anterior. Mismo criterio de backup
    que el resto del medallion: <prefijo>/_backups/<nombre>_<timestamp>."""
    bucket = cfg["aws"]["bucket"]
    key = key_completa(cfg, key_relativa)

    if cfg.get("opciones", {}).get("hacer_backup", True) and existe_en_s3(s3, bucket, key):
        prefijo, nombre_archivo = key.rsplit("/", 1)
        base, _, ext = nombre_archivo.rpartition(".")
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        bkey = "{}/_backups/{}_{}.{}".format(prefijo, base or nombre_archivo, ts, ext or "parquet")
        s3.copy_object(Bucket=bucket, Key=bkey, CopySource={"Bucket": bucket, "Key": key})
        print("      backup -> s3://{}/{}".format(bucket, bkey))

    s3.upload_file(str(local), bucket, key)
    mb = local.stat().st_size / 1048576
    print("      [OK] {} -> s3://{}/{}  ({:.1f} MB)".format(
        etiqueta or local.name, bucket, key, mb))


# =============================================================================
# 3b. PUENTE CON EL CODIGO VENDORIZADO
# =============================================================================
DIR_VENDOR = DIR_FLUJO / "vendor"


def exportar_credenciales_al_entorno(cfg: dict) -> None:
    """Los scripts de vendor/ sacan las credenciales de Common/aws_config.py,
    que lee del entorno con sus propios defaults. Para que usen LAS MISMAS que
    este flujo (y no las que tengan escritas adentro), se exportan antes de
    importarlos. Si aws_config ya las tenia iguales, no cambia nada."""
    aws = cfg["aws"]
    os.environ["AWS_ACCESS_KEY_ID"] = aws["access_key"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = aws["secret_key"]
    os.environ["AWS_REGION"] = aws["region"]
    os.environ["AWS_DEFAULT_REGION"] = aws["region"]
    os.environ["S3_BUCKET"] = aws["bucket"]

    # SharePoint tambien, porque hay scripts vendorizados que hacen su PROPIO
    # login en vez de recibir el Excel ya bajado: recibos_bronze.py busca el
    # archivo mas reciente (nombre variable, no se puede pre-bajar) y para eso
    # usa matriculas_utils.USER_SP/PASS_SP, que vendorizar.py dejo leyendo de
    # SP_USER/SP_PASS. Sin exportarlas, el login sale con usuario vacio.
    sp = cfg.get("sharepoint", {})
    if sp.get("usuario"):
        os.environ["SP_USER"] = sp["usuario"]
    if sp.get("clave"):
        os.environ["SP_PASS"] = sp["clave"]
    # Sin esto, en Windows el print() de los scripts (tablas de Polars, texto
    # acentuado) revienta con UnicodeEncodeError a mitad de etapa -- mismo
    # motivo por el que Pipeline Orquestado/main.py lo setea.
    os.environ["PYTHONIOENCODING"] = "utf-8"
    # Que NO escriban en Local/: este flujo siempre publica en S3.
    os.environ.pop("GUARDAR_LOCAL", None)


def importar_vendor(subdir: str, modulo: str):
    """Importa un modulo de vendor/<subdir>/ dejando el sys.path como el
    modulo espera: su propia carpeta (para los imports por nombre, tipo
    `from matriculas_utils import ...`) y vendor/ (para `Common.aws_config`,
    que los scripts resuelven con parent.parent)."""
    for ruta in (str(DIR_VENDOR), str(DIR_VENDOR / subdir)):
        if ruta not in sys.path:
            sys.path.insert(0, ruta)
    if not (DIR_VENDOR / subdir / "{}.py".format(modulo)).exists():
        raise SystemExit(
            "\n  ERROR: falta vendor/{}/{}.py\n"
            "  Corre primero:  {} vendorizar.py".format(
                subdir, modulo, comando_python()))
    return __import__(modulo)


def exigir_salidas_en_dana(mod, atributos: list[str]) -> None:
    """Falla ANTES de correr si alguna clave de escritura no cae bajo Dana/.

    POR QUE EXISTE
    --------------
    El 3-nov-2026 la etapa de contact details escribio el historico en la ruta
    RAIZ. El motivo: contact_details_silver.main() sube DOS salidas y solo se
    habia redirigido una, mientras la guarda que debia desactivar la segunda
    era un `if hasattr(mod, "GENERAR_HISTORICO")` -- y ese modulo no tiene esa
    constante, asi que la guarda no hizo nada, en silencio.

    La leccion no es "acordarse de la otra clave": es que redirigir claves a
    mano no se puede verificar leyendo el codigo del modulo vendorizado, que
    ademas puede cambiar al re-vendorizar. Asi que se verifica el resultado:
    toda clave de escritura tiene que tener el segmento Dana/, y si falta, la
    etapa no arranca. Un atributo que no existe en el modulo tambien es error
    -- es exactamente el no-op que causo el problema."""
    problemas = []
    for attr in atributos:
        if not hasattr(mod, attr):
            problemas.append("{}: no existe en {} (redireccion silenciosa)".format(
                attr, mod.__name__))
            continue
        valor = getattr(mod, attr)
        if not isinstance(valor, str) or "/Dana/" not in valor:
            problemas.append("{} = {!r} no esta bajo Dana/".format(attr, valor))

    if problemas:
        raise RuntimeError(
            "claves de salida mal apuntadas en {} -- la etapa NO corre para no "
            "escribir sobre las rutas raiz del CAC:\n    {}".format(
                mod.__name__, "\n    ".join(problemas)))


def entorno_subproceso(con_vendor_en_path: bool = False) -> dict:
    """Entorno para las etapas que corren como subproceso.

    PYTHONIOENCODING es obligatorio en Windows: sin el, el subproceso hereda la
    codepage de la consola (cp1252) y el primer print() con acentos o con los
    caracteres de caja de una tabla de Polars revienta con UnicodeEncodeError,
    dejando la etapa a mitad de camino.

    `con_vendor_en_path` agrega vendor/ al PYTHONPATH. Lo necesita
    metas_generales.py y NO los otros: ese script importa `Common` de una vez
    (`from Common.aws_config import ...`) resolviendolo por una ruta relativa
    al repo de origen, que vendorizado no existe. metas.py y Consolidado
    Leads.py en cambio prueban primero las credenciales del entorno y solo caen
    a Common si no estan, asi que corren sin esto."""
    entorno = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}
    if con_vendor_en_path:
        previo = entorno.get("PYTHONPATH", "")
        entorno["PYTHONPATH"] = (
            str(DIR_VENDOR) + (os.pathsep + previo if previo else ""))
    return entorno


def async_devuelve(data: bytes):
    """Reemplazo para descargar_excel_de_sharepoint() de los bronze: devuelve
    bytes que ya estan en el workspace en vez de volver a SharePoint.

    Los bronze del pipeline bajan el Excel ellos mismos. Acá ya lo bajo la
    su propia etapa, asi que repetirlo seria un segundo login y 40 MB de mas
    -- y, peor, podria traer una version distinta a la que vieron las otras
    etapas. La firma tiene que ser async porque main() hace asyncio.run()."""
    async def _fn(*_args, **_kwargs):
        return data
    return _fn


# =============================================================================
# 4. WORKSPACE
# =============================================================================
def preparar_workspace(ruta: Path | str) -> Path:
    """Arma el arbol que esperan los scripts del pipeline (ver el comentario
    de config.yaml). Es idempotente: si ya existe, no borra nada."""
    ws = Path(ruta).resolve()
    for sub in ("Bases Parquet", "metas", "medallion",
                "medallion/Silver", "medallion/Metas", "medallion/Contact_Details"):
        (ws / sub).mkdir(parents=True, exist_ok=True)
    return ws


def ya_esta(destino: Path, reusar: bool) -> bool:
    """True si el archivo ya esta y se puede reusar. Lo que evita volver a
    bajar los ~756 MB de Contact Details en cada iteracion.

    OJO: esto NO mira frescura, solo existencia. Para los insumos de SharePoint
    usa reusar_local(), que compara contra la fecha del origen. Esta version
    queda para los insumos de S3 y las conversiones a parquet."""
    if reusar and destino.exists() and destino.stat().st_size > 0:
        print("      [reuso] {:<46} {:>8.1f} MB".format(
            destino.name[:46], destino.stat().st_size / 1048576))
        return True
    return False


def _a_utc(texto: str):
    """'2026-11-08T13:03:59Z' -> datetime con tz. None si no se puede leer."""
    from datetime import timezone
    if not texto:
        return None
    t = str(texto).strip().replace("Z", "+00:00")
    try:
        d = datetime.fromisoformat(t)
    except ValueError:
        try:
            d = datetime.fromisoformat(t[:19])
        except ValueError:
            return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def reusar_local(destino: Path, modificado_origen: str | None) -> bool:
    """True si la copia del workspace sirve: existe y NO es mas vieja que el
    origen.

    POR QUE NO ALCANZA CON QUE EL ARCHIVO EXISTA
    --------------------------------------------
    Es el bug que tenia este flujo: ya_esta() devolvia True con solo ver el
    archivo en disco, asi que un insumo bajado una vez no se volvia a traer
    NUNCA. Al 11-nov-2026 el flujo corria con el ContactDetails_2026.xlsx del
    6-nov y sus leads cortaban el 3-nov, mientras el CAC -- que lo lee de S3 --
    ya llegaba al 10.

    La comparacion es mtime local >= modificado en el origen. El mtime local es
    el momento en que NOSOTROS escribimos el archivo, y escribir siempre pasa
    despues de que el origen fue modificado, asi que si el local es mas nuevo,
    nuestra copia ya incluye esa version.

    Sin fecha de origen (no se pudo consultar, o el archivo no aparecio en la
    carpeta) se cae al criterio viejo: reusar si existe. Es a proposito --
    forzar la bajada de 284 MB porque la API no respondio es peor que servir una
    copia de ayer, y el aviso queda en el log."""
    if not (destino.exists() and destino.stat().st_size > 0):
        return False

    from datetime import timezone
    local = datetime.fromtimestamp(destino.stat().st_mtime, tz=timezone.utc)
    remoto = _a_utc(modificado_origen) if modificado_origen else None

    if remoto is None:
        print("      [reuso] {:<46} {:>8.1f} MB  (sin fecha de origen)".format(
            destino.name[:46], destino.stat().st_size / 1048576))
        return True

    if local >= remoto:
        print("      [reuso] {:<46} {:>8.1f} MB  (al dia, origen {:%d-%b %H:%M})"
              .format(destino.name[:46], destino.stat().st_size / 1048576, remoto))
        return True

    print("      [vencido] {:<44} local {:%d-%b %H:%M} < origen {:%d-%b %H:%M}"
          " -> se vuelve a bajar".format(destino.name[:44], local, remoto))
    return False


def excel_a_parquet(origen: Path, destino: Path, hoja=0) -> int:
    """Excel -> parquet, todo texto. metas.py pide los Consolidado Matriculas
    como .parquet (RUTA_MATRICULAS_MES, RUTA_REGION_*) aunque en SharePoint
    sean .xlsx: esta es la conversion que cierra ese hueco.

    infer_schema_length=0 (todo string) para no pelear con columnas mixtas;
    los scripts que lo consumen castean lo que necesitan."""
    import polars as pl
    try:
        df = pl.read_excel(origen, sheet_name=hoja, infer_schema_length=0)
    except Exception:
        import pandas as pd
        df = pl.from_pandas(pd.read_excel(origen, sheet_name=hoja, dtype=str))
    destino.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(destino)
    print("      [conv] {} -> {}  ({:,} filas)".format(origen.name, destino.name, df.height))
    return df.height


# =============================================================================
# 5. CONTACT DETAILS INCREMENTAL
# =============================================================================
# Los tres ContactDetails_<anio>.xlsx pesan ~756 MB y son el tramo mas lento
# del flujo. Pero 2024 y 2025 son anios CERRADOS: su contenido no cambia nunca
# mas. El unico que se mueve es el anio vivo.
#
# Asi que en vez de bajar y re-leer los tres, se baja el parquet consolidado
# que ya esta en S3, se mira que anios trae, y los cerrados se REUSAN de ahi.
# De SharePoint se baja solo el Excel del anio vivo (~277 MB en vez de 756) y
# del parquet se leen solo las filas de los anios cerrados.
#
# El resultado es identico: el bronze concatena las mismas filas. Lo que se
# ahorra es la descarga (~480 MB) y el pico de memoria de parsear dos Excel
# de 230-280 MB que iban a dar exactamente lo que ya estaba guardado.
COL_FECHA_CD = "Fecha de creación"
NOMBRE_PLAN_CD = "_plan_contact_details.json"
_RE_ANIO_CD = re.compile(r"ContactDetails_(\d{4})\.xlsx$", re.IGNORECASE)


def anio_de_contact_details(nombre: str) -> int | None:
    """2026 para 'ContactDetails_2026.xlsx'; None si no sigue ese patron."""
    m = _RE_ANIO_CD.search(str(nombre))
    return int(m.group(1)) if m else None


def _anios_del_parquet(ruta: Path) -> set[int]:
    """Anios presentes en el parquet, leyendo SOLO la columna de fecha.

    scan_parquet + select de una columna: no materializa las 27 columnas ni
    los 2,5 M de filas completos, que es justamente lo que se quiere evitar."""
    import polars as pl
    try:
        anios = (pl.scan_parquet(ruta)
                   .select(pl.col(COL_FECHA_CD).dt.year().alias("a"))
                   .unique()
                   .collect()["a"]
                   .drop_nulls()
                   .to_list())
        return {int(a) for a in anios}
    except Exception as e:
        print("      [aviso] no se pudo leer los anios de {}: {}".format(ruta.name, e))
        return set()


def plan_contact_details(cfg: dict, ws: Path, s3=None,
                         forzar_completo: bool = False) -> dict:
    """Decide que anios se leen de Excel y cuales se reusan del parquet de S3.

    Devuelve un dict con:
        anios_excel     [int]  los que hay que bajar de SharePoint y parsear
        anios_reusados  [int]  los que salen del parquet consolidado de S3
        parquet_base    str    ruta local de ese parquet (o None)
        motivo          str    una linea explicando la decision, para el log

    Se cachea en <ws>/_plan_contact_details.json: queda como registro de
    que se decidio en la corrida, y lo lee validar.py."""
    import polars as pl  # noqa: F401  (lo usa _anios_del_parquet)

    opciones = cfg.get("opciones", {})
    hojas = opciones.get("hojas_contact_details", {})
    anios_todos = sorted(filter(None, (anio_de_contact_details(n) for n in hojas)))

    def _plan(anios_excel, anios_reusados, parquet_base, motivo):
        plan = {"anios_excel": sorted(anios_excel),
                "anios_reusados": sorted(anios_reusados),
                "parquet_base": str(parquet_base) if parquet_base else None,
                "motivo": motivo}
        try:
            (ws / NOMBRE_PLAN_CD).write_text(
                json.dumps(plan, indent=2, ensure_ascii=False), encoding="utf-8")
        except Exception:
            pass          # el cache es una comodidad, no un requisito
        return plan

    if not anios_todos:
        return _plan([], [], None, "no hay ContactDetails_<anio>.xlsx configurados")

    incremental = opciones.get("contact_details_incremental", True)
    anio_vivo = opciones.get("contact_details_anio_vivo") or max(anios_todos)

    if forzar_completo or not incremental:
        return _plan(anios_todos, [], None,
                     "completo: {}".format("--cd-completo" if forzar_completo
                                           else "contact_details_incremental=false"))

    # --- bajar el consolidado que ya esta en S3 --------------------------
    key_rel = cfg["salidas"]["contact_details"]["bronze"]
    destino = ws / "_cache" / "cd_bronze_s3.parquet"
    destino.parent.mkdir(parents=True, exist_ok=True)

    if not (destino.exists() and destino.stat().st_size > 0
            and opciones.get("reusar_descargas", True)):
        s3 = s3 or cliente_s3(cfg)
        if not existe_en_s3(s3, cfg["aws"]["bucket"], key_completa(cfg, key_rel)):
            return _plan(anios_todos, [], None,
                         "completo: todavia no hay consolidado en S3 (primera corrida)")
        print("      -- bajando el consolidado de S3 para ver que anios ya trae --")
        if not bajar_de_s3(cfg, s3, key_rel, destino):
            return _plan(anios_todos, [], None,
                         "completo: no se pudo bajar el consolidado de S3")
    else:
        print("      [reuso] {:<46} {:>8.1f} MB".format(
            destino.name, destino.stat().st_size / 1048576))

    presentes = _anios_del_parquet(destino)
    if not presentes:
        return _plan(anios_todos, [], None,
                     "completo: el consolidado de S3 no dice que anios trae")

    # Un anio se reusa si esta cerrado (no es el vivo) y el parquet lo trae.
    reusados = [a for a in anios_todos if a != anio_vivo and a in presentes]
    excel = [a for a in anios_todos if a not in reusados]

    if not reusados:
        return _plan(anios_todos, [], None,
                     "completo: el consolidado no trae ningun anio cerrado "
                     "(trae {})".format(sorted(presentes) or "nada"))

    return _plan(excel, reusados, destino,
                 "incremental: {} del parquet de S3, {} de Excel".format(
                     reusados, excel))


def leer_plan_contact_details(ws: Path) -> dict | None:
    """El plan de la ultima corrida, si quedo cacheado."""
    ruta = ws / NOMBRE_PLAN_CD
    if not ruta.exists():
        return None
    try:
        return json.loads(ruta.read_text(encoding="utf-8"))
    except Exception:
        return None


# =============================================================================
# 6. INSUMOS POR ETAPA
# =============================================================================
# No hay una etapa 'descargar' global: cada automatizacion baja lo suyo con
# descargar_insumos(). Ver el comentario del bloque insumos: en config.yaml
# para el por que y para el costo (un login a SharePoint por etapa).
def descargar_insumos(cfg: dict, ws: Path, etapa: str, s3=None,
                      anios_cd_excel: set[int] | None = None) -> bool:
    """Baja a <ws> lo que declara insumos.por_etapa[<etapa>] en config.yaml.

    Tres bloques, todos opcionales:
        sharepoint        [{carpeta, archivo, destino}]
        s3                [{key, destino}]          (key relativa a aws.raiz)
        excel_a_parquet   [nombre.xlsx en medallion/]

    `anios_cd_excel` solo lo pasa contact_details: los ContactDetails_<anio>
        cuyo anio no este en ese conjunto se omiten (se reusan del parquet de
        S3). Para el resto de las etapas no aplica.

    Devuelve False si algo esencial no se pudo traer. Las descargas son
    idempotentes: con reusar_descargas (default) lo que ya esta no se baja de
    nuevo, asi que declarar el mismo archivo en dos etapas no cuesta nada."""
    decl = (cfg.get("insumos", {}).get("por_etapa", {}) or {}).get(etapa) or {}
    reusar = cfg.get("opciones", {}).get("reusar_descargas", True)
    ok = True

    if not decl:
        print("      (sin insumos declarados: el script de esta etapa se "
              "autoabastece)")
        return True

    # ------------------------------------------------------------ SharePoint
    pedidos, omitidos = [], []
    carpetas = cfg["sharepoint"]["carpetas"]
    candidatos = []          # (carpeta_logica, carpeta_real, archivo, destino)
    for item in decl.get("sharepoint") or []:
        if anios_cd_excel is not None:
            anio = anio_de_contact_details(item["archivo"])
            if anio is not None and anio not in anios_cd_excel:
                omitidos.append((item["archivo"], anio))
                continue
        carpeta = carpetas.get(item["carpeta"])
        if carpeta is None:
            print("      [ERROR] carpeta desconocida en config: {}".format(
                item["carpeta"]), file=sys.stderr)
            ok = False
            continue
        candidatos.append((item["carpeta"], carpeta, item["archivo"],
                           ws / item["destino"]))

    # El reuso se decide por FRESCURA, no por existencia. Antes bastaba con que
    # el archivo estuviera en el workspace y pesara mas de cero, asi que una vez
    # bajado no se volvia a traer NUNCA: al 11-nov-2026 el flujo venia corriendo
    # con el ContactDetails_2026.xlsx del 6-nov y por eso sus leads cortaban el
    # 3-nov mientras el CAC ya llegaba al 10.
    #
    # Ahora se consulta el TimeLastModified de SharePoint (una llamada por
    # CARPETA, sin bajar bytes: ver fechas_en_sharepoint) y se reusa solo si la
    # copia local es igual o mas nueva. Eso conserva el ahorro -- si nadie toco
    # el archivo, los 284 MB no se bajan -- pero deja de servir datos viejos.
    remotas = {}
    if reusar and candidatos:
        existentes = [(lg, arch) for lg, _c, arch, dest in candidatos
                      if dest.exists() and dest.stat().st_size > 0]
        if existentes:
            print("      Comprobando fechas en SharePoint ({} archivo(s))..."
                  .format(len(existentes)))
            try:
                exigir_sharepoint(cfg)
                remotas = fechas_en_sharepoint(cfg, sorted(set(existentes)),
                                               completo=True)
            except Exception as e:
                # Si no se pudo preguntar, se reusa como antes y se avisa: es
                # peor forzar la bajada de 284 MB por un hipo de red que servir
                # una copia de ayer, pero quien lee el log tiene que saberlo.
                print("      [aviso] no pude comprobar las fechas en SharePoint "
                      "({}); se reusa lo que haya en el workspace. Para forzar: "
                      "--re-descargar".format(e), file=sys.stderr)

    for logica, carpeta, archivo, destino in candidatos:
        if reusar and reusar_local(destino, remotas.get((logica, archivo))):
            continue
        pedidos.append((carpeta, archivo, destino))

    for nombre, anio in omitidos:
        print("      [omitido] {:<28} anio {} se reusa del parquet de S3".format(
            nombre, anio))

    if pedidos:
        print("      SharePoint: {} archivo(s), un solo login".format(len(pedidos)))
        exigir_sharepoint(cfg)
        try:
            descargar_de_sharepoint(cfg, pedidos)
        except Exception as e:
            print("      [ERROR] SharePoint: {}".format(e), file=sys.stderr)
            ok = False

    # -------------------------------------------------------------------- S3
    items_s3 = decl.get("s3") or []
    if items_s3:
        s3 = s3 or cliente_s3(cfg)
        for item in items_s3:
            destino = ws / item["destino"]
            if ya_esta(destino, reusar):
                continue
            if not bajar_de_s3(cfg, s3, item["key"], destino):
                ok = False

    # ----------------------------------------------- Excel -> parquet
    conversiones = decl.get("excel_a_parquet") or []
    if conversiones:
        hojas = cfg.get("opciones", {}).get("hojas_matriculas", {})
        for nombre in conversiones:
            origen = ws / "medallion" / nombre
            destino = origen.with_suffix(".parquet")
            if not origen.exists():
                print("      [FALTA] {} (no se convierte)".format(nombre),
                      file=sys.stderr)
                ok = False
                continue
            # El parquet se regenera si el Excel es MAS NUEVO que el. Antes
            # bastaba con que el parquet existiera, y eso dejaba el peor de los
            # casos posibles: el Excel se bajaba fresco de SharePoint y la
            # conversion se saltaba, asi que los scripts leian un parquet viejo
            # mientras al lado estaba el Excel al dia.
            #
            # Paso el 11-nov-2026 con 'Consolidado Matrículas Mes': el Excel se
            # re-bajo a las 21:29 con 82.676 filas (noviembre: 136 matriculas) y
            # el parquet seguia siendo el del 6-nov con 82.506. metas.py leyo el
            # parquet y el real de matriculas de noviembre salio en CERO, con el
            # dato ahi al lado.
            if reusar and reusar_local(
                    destino, datetime.fromtimestamp(
                        origen.stat().st_mtime, tz=timezone.utc).isoformat()):
                continue
            try:
                excel_a_parquet(origen, destino, hojas.get(nombre, 0))
            except Exception as e:
                print("      [ERROR] convirtiendo {}: {}".format(nombre, e),
                      file=sys.stderr)
                ok = False

    return ok
