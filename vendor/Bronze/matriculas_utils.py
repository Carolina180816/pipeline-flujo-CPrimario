"""
matriculas_utils.py
=====================
Funciones compartidas entre matriculas_bronze.py (Consolidado Matrículas Cohorte)
y matriculas_mes_bronze.py (Consolidado Matrículas Mes): ambos Excel viven en el
MISMO sitio/carpeta de SharePoint y traen prácticamente el mismo esquema de
columnas -- solo cambia el nombre del archivo y qué filas trae cada uno.

Desde octubre 2026 recibos_bronze.py también baja de esa MISMA carpeta de SharePoint
(antes venía de una carpeta compartida del OneDrive de Oscar Arias, con otra cuenta de
servicio y otra estructura de subcarpetas por mes). Por eso el login y la búsqueda de
archivos viven acá: una sola sesión/cuenta para las tres etapas.

  descargar_excel_de_sharepoint()        baja un archivo por NOMBRE exacto (Matrículas)
  descargar_mas_reciente_de_sharepoint() baja el archivo MÁS RECIENTE cuyo nombre contiene
                                         un término (Recibos: "recibos")

No es un script ejecutable: lo importan los scripts de etapa.
"""

from __future__ import annotations

import unicodedata
from datetime import datetime
from urllib.parse import quote

import pandas as pd
import os
import pyarrow as pa

# ─────────────────────────────────────────────────────────────
# SharePoint (mismo sitio para Cohorte y Mes)
# ─────────────────────────────────────────────────────────────
START_URL = "https://scalaco.sharepoint.com"
USER_SP = os.getenv("SP_USER", "")   # vendorizado: sale del .env
PASS_SP = os.getenv("SP_PASS", "")   # vendorizado: sale del .env

WEB_URL_FIJO = "https://scalaco.sharepoint.com/sites/ScalalearningUMV"
CARPETA_FIJA = "/sites/ScalalearningUMV/Documentos compartidos/Bases y Reportes Generales/Matriculas"

LOGIN_TIMEOUT_MS    = 60_000
API_TIMEOUT_MS       = 60_000
DOWNLOAD_TIMEOUT_MS  = 0   # sin límite -- el Excel puede pesar decenas de MB
PROFUNDIDAD_BUSQUEDA = 2
DOWNLOAD_MAX_INTENTOS = 3
DOWNLOAD_ESPERA_S     = 5   # espera entre reintentos (crece linealmente: 5s, 10s, ...)

EXTENSIONES_EXCEL = (".xlsx", ".xlsm", ".xls")


def _norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return s.lower().strip()


def _odata(path: str) -> str:
    return quote(path.replace("'", "''"), safe="/()!*-_")


async def login_microsoft(page, username: str = USER_SP, password: str = PASS_SP):
    """
    Llena el login de Microsoft/Azure AD (2 pantallas + prompt KMSI).
    Requiere cuenta SIN MFA -- si aparece un paso de verificación adicional,
    esto va a colgarse en el timeout y hay que revisar manualmente.
    """
    print("      [login] Ingresando correo...")
    await page.wait_for_selector('input[type="email"]', timeout=LOGIN_TIMEOUT_MS)
    await page.fill('input[type="email"]', username)
    await page.click("#idSIButton9")  # "Siguiente"

    print("      [login] Ingresando contraseña...")
    await page.wait_for_selector('input[type="password"]', timeout=LOGIN_TIMEOUT_MS)
    await page.fill('input[type="password"]', password)
    await page.click("#idSIButton9")  # "Iniciar sesión"

    # Prompt "¿Quiere mantener la sesión iniciada?" -- clic en "Sí" para
    # obtener una cookie persistente. Opcional: si no aparece, seguimos de largo.
    try:
        await page.wait_for_selector("#idSIButton9", timeout=15_000)
        print("      [login] Confirmando 'Mantener sesión iniciada'...")
        await page.click("#idSIButton9")
    except Exception:
        print("      [login] No apareció el prompt KMSI, continuando...")

    try:
        await page.wait_for_load_state("networkidle", timeout=20_000)
    except Exception:
        print("      [login] La página no llegó a 'networkidle' (normal en SharePoint -- "
              "sigue habiendo tráfico de fondo). Sigo igual: el login ya se completó.")


async def _listar_files(req, web_url, folder_srv):
    url = (f"{web_url}/_api/web/GetFolderByServerRelativeUrl('{_odata(folder_srv)}')"
           f"/Files?$select=Name,ServerRelativeUrl,TimeLastModified&$top=5000")
    r = await req.get(url, headers={"Accept": "application/json;odata=nometadata"}, timeout=API_TIMEOUT_MS)
    if not r.ok:
        raise RuntimeError(f"SharePoint API {r.status} listando archivos en {folder_srv}")
    return (await r.json()).get("value", [])


async def _listar_folders(req, web_url, folder_srv):
    url = (f"{web_url}/_api/web/GetFolderByServerRelativeUrl('{_odata(folder_srv)}')"
           f"/Folders?$select=Name,ServerRelativeUrl&$top=5000")
    r = await req.get(url, headers={"Accept": "application/json;odata=nometadata"}, timeout=API_TIMEOUT_MS)
    if not r.ok:
        raise RuntimeError(f"SharePoint API {r.status} listando carpetas en {folder_srv}")
    return (await r.json()).get("value", [])


async def localizar_archivo(req, web_url, base, nombre, max_depth=PROFUNDIDAD_BUSQUEDA):
    """Busca `nombre` en `base`, bajando hasta `max_depth` subcarpetas. Devuelve
    el ServerRelativeUrl del archivo."""
    objetivo = _norm(nombre)
    cola = [(base, 0)]
    vistos = []
    while cola:
        folder, d = cola.pop(0)
        for fl in await _listar_files(req, web_url, folder):
            vistos.append(fl["Name"])
            if _norm(fl["Name"]) == objetivo:
                return fl["ServerRelativeUrl"]
        if d < max_depth:
            for sub in await _listar_folders(req, web_url, folder):
                cola.append((sub["ServerRelativeUrl"], d + 1))
    raise FileNotFoundError(f"No encontré '{nombre}' bajo '{base}'. Vistos: {vistos[:50]}")


async def _descargar_con_reintentos(req, url: str) -> bytes:
    """GET + lectura del body con reintentos. La descarga de archivos grandes
    (~decenas de MB) vía APIRequestContext a veces corta la conexión a mitad
    de la transferencia (ECONNRESET) aunque el request haya llegado con 200 OK
    -- es un hipo de red transitorio, no un error de credenciales/lógica, así
    que reintentamos el GET completo en vez de fallar todo el pipeline."""
    import asyncio

    ultimo_error = None
    for intento in range(1, DOWNLOAD_MAX_INTENTOS + 1):
        try:
            r = await req.get(url, timeout=DOWNLOAD_TIMEOUT_MS)
            if not r.ok:
                raise RuntimeError(f"Error descargando: HTTP {r.status}")
            return await r.body()
        except Exception as e:
            ultimo_error = e
            if intento < DOWNLOAD_MAX_INTENTOS:
                espera = DOWNLOAD_ESPERA_S * intento
                print(f"      [descarga] Intento {intento}/{DOWNLOAD_MAX_INTENTOS} falló "
                      f"({e}). Reintentando en {espera}s...")
                await asyncio.sleep(espera)
    raise RuntimeError(f"Descarga falló tras {DOWNLOAD_MAX_INTENTOS} intentos: {ultimo_error}") from ultimo_error


def _fecha_modificacion(fl: dict) -> datetime:
    """TimeLastModified del archivo como datetime NAIVE en UTC (para poder ordenar junto con
    fechas sacadas del nombre, que vienen sin zona). datetime.min si el campo no viene."""
    tm = fl.get("TimeLastModified")
    if not tm:
        return datetime.min
    ts = pd.to_datetime(tm, utc=True, errors="coerce")
    if pd.isna(ts):
        return datetime.min
    return ts.tz_convert(None).to_pydatetime()


async def localizar_mas_reciente(req, web_url, base, termino: str,
                                 extensiones: tuple[str, ...] = EXTENSIONES_EXCEL,
                                 fecha_de_nombre=None,
                                 max_depth: int = PROFUNDIDAD_BUSQUEDA):
    """Igual que localizar_archivo(), pero para cuando el archivo NO tiene nombre fijo: busca
    bajo `base` (hasta `max_depth` subcarpetas) todos los archivos cuyo nombre CONTIENE
    `termino` y termina en alguna de `extensiones`, y devuelve el más reciente.

    `fecha_de_nombre(nombre) -> datetime | None` deja que el caller saque la fecha del propio
    nombre del archivo (ej. "Recibos 13 de agosto de 2026.xlsx"), que es más confiable que la
    fecha de modificación; si devuelve None se usa TimeLastModified.

    Devuelve (fecha, ServerRelativeUrl, nombre).
    """
    objetivo = _norm(termino)
    candidatos, vistos = [], []
    cola = [(base, 0)]
    while cola:
        folder, d = cola.pop(0)
        for fl in await _listar_files(req, web_url, folder):
            nombre = fl["Name"]
            vistos.append(nombre)
            if nombre.startswith("~$") or not nombre.lower().endswith(extensiones):
                continue
            if objetivo and objetivo not in _norm(nombre):
                continue
            fecha = fecha_de_nombre(nombre) if fecha_de_nombre else None
            if fecha is None:
                fecha = _fecha_modificacion(fl)
            candidatos.append((fecha, fl["ServerRelativeUrl"], nombre))
        if d < max_depth:
            for sub in await _listar_folders(req, web_url, folder):
                if _norm(sub["Name"]) == "forms":
                    continue
                cola.append((sub["ServerRelativeUrl"], d + 1))
    if not candidatos:
        raise FileNotFoundError(
            f"No encontré ningún archivo {extensiones} con '{termino}' en el nombre bajo "
            f"'{base}'. Vistos: {vistos[:50]}"
        )
    candidatos.sort(key=lambda t: t[0], reverse=True)
    if len(candidatos) > 1:
        print(f"      {len(candidatos)} archivos con '{termino}' en el nombre; "
              f"se toma el más reciente")
    return candidatos[0]


async def _bajar_con_sesion(seleccionar,
                            web_url_fijo: str = WEB_URL_FIJO,
                            carpeta_fija: str = CARPETA_FIJA,
                            start_url: str = START_URL,
                            user_sp: str = USER_SP,
                            pass_sp: str = PASS_SP) -> bytes:
    """Login headless + `seleccionar(req, web_url, carpeta) -> (ServerRelativeUrl, nombre)` +
    descarga, todo en una sola sesión de browser. Un solo archivo por llamada (login
    incluido) -- si hay que bajar varios de la misma carpeta, mejor loguear una vez y
    reutilizar `req` en el caller en vez de llamar esto repetidas veces."""
    from playwright.async_api import async_playwright

    print("[0/7] Login headless a SharePoint...")
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        context = await browser.new_context()
        page = await context.new_page()
        try:
            await page.goto(start_url, timeout=LOGIN_TIMEOUT_MS)
            await login_microsoft(page, user_sp, pass_sp)

            print(f"      Sitio  : {web_url_fijo}")
            print(f"      Carpeta: {carpeta_fija}")

            req = context.request
            file_srv, nombre = await seleccionar(req, web_url_fijo, carpeta_fija)
            print(f"      Encontrado: {file_srv}")

            url = f"{web_url_fijo}/_api/web/GetFileByServerRelativeUrl('{_odata(file_srv)}')/$value"
            data = await _descargar_con_reintentos(req, url)
            print(f"      Descargado: {len(data)/1024:,.0f} KB")
            return data
        finally:
            await browser.close()


async def descargar_excel_de_sharepoint(nombre_archivo: str, **kwargs) -> bytes:
    """Baja de SharePoint el archivo con ESE nombre exacto (Consolidado Matrículas
    Cohorte / Mes). kwargs: web_url_fijo / carpeta_fija / start_url / user_sp / pass_sp."""
    async def seleccionar(req, web_url, carpeta):
        file_srv = await localizar_archivo(req, web_url, carpeta, nombre_archivo)
        return file_srv, nombre_archivo

    return await _bajar_con_sesion(seleccionar, **kwargs)


async def descargar_mas_reciente_de_sharepoint(termino: str,
                                               extensiones: tuple[str, ...] = EXTENSIONES_EXCEL,
                                               fecha_de_nombre=None,
                                               max_depth: int = PROFUNDIDAD_BUSQUEDA,
                                               **kwargs) -> bytes:
    """Baja de SharePoint el archivo MÁS RECIENTE cuyo nombre contiene `termino`. Lo usa
    Recibos, cuyo archivo no tiene nombre fijo (cambia con la fecha del reporte). Mismos
    kwargs que descargar_excel_de_sharepoint()."""
    async def seleccionar(req, web_url, carpeta):
        fecha, file_srv, nombre = await localizar_mas_reciente(
            req, web_url, carpeta, termino, extensiones, fecha_de_nombre, max_depth)
        print(f"      Más reciente: {nombre} ({fecha:%Y-%m-%d})")
        return file_srv, nombre

    return await _bajar_con_sesion(seleccionar, **kwargs)


# ─────────────────────────────────────────────────────────────
# Limpieza (mismo esquema de columnas en Cohorte y Mes)
# ─────────────────────────────────────────────────────────────

# Encabezados del Excel -> nombres del view. Ojo con "Programa": en los
# acumulados es el programa CRUDO, o sea el equivalente a "Programa Base".
RENOMBRAR = {
    "Interlocutor"                      : "Interlocutor",
    "Código Centro Costo"               : "Codigo_Centro_Costo",
    "Nombres"                           : "Nombres",
    "Apellidos"                         : "Apellidos",
    "Crédito"                           : "Credito",
    "Matr. Académica"                   : "Matr_Academica",
    "Matr. Financiera"                  : "Matr_Financiera",
    "Rectoría/Vicerrectoría"            : "Rectoria",
    "Sede"                              : "Sede",
    "Periodo Académico"                 : "Periodo_Academico",
    "Categoria"                         : "Categoria",
    "Nivel Académico"                   : "Nivel_Academico",
    "Nivel Formación"                   : "Nivel_Formacion",
    "Descripción Metodología"           : "Descripcion_Metodologia",
    "Snies"                             : "Snies",
    "Código programa SAP"               : "Codigo_SAP",
    "Cod. programa Banner"              : "Codigo_Banner",
    "Programa Base"                     : "Programa_Base",
    "Financiación"                      : "Financiacion",
    "Icetex"                            : "Icetex",
    "Crédito convenio"                  : "Credito_Convenio",
    "Crédito convenio 2"                : "Credito_Convenio_Val",
    "Modo Pago"                         : "Modo_Pago",
    "Tipo estudiante"                   : "Tipo_Estudiante",
    "# Factura"                         : "Num_Factura",
    "Concepto Matrícula"                : "Concepto_Matricula",
    "# Pedido"                          : "Num_Pedido",
    "Cant matricula"                    : "Cant_Matricula",
    "Ingreso bruto"                     : "Ingreso_Bruto",
    "Beca"                              : "Beca",
    "Descuento"                         : "Descuento",
    "Descuento (Convenio)"              : "Descuento_Convenio",
    "Valor - Dcto (Convenio)"           : "Valor_Dcto_Convenio",
    "Vr Alivio"                         : "Vr_Alivio",
    "Desc. Pronto pago"                 : "Desc_Pronto_Pago",
    "Patrocinio"                        : "Patrocinio",
    "Recargo"                           : "Recargo",
    "Subsidio"                          : "Subsidio",
    "Crédito convenio.1"                : "Credito_Convenio_Val",   # variante con header duplicado (Cohorte)
    "Crédito icetex"                    : "Credito_Icetex_Val",
    "Ingreso neto"                      : "Ingreso_Neto",
    "Fecha Contabilización de Factura"  : "Fecha_Contabilizacion",
    "Observaciones Financieras"         : "Observaciones",
    "Periodo CCP"                       : "Periodo_CCP",
    "Categoría Periodo"                 : "Categoria_Periodo",
}

COLS_DECIMALES = [
    "Ingreso_Bruto", "Beca", "Descuento", "Vr_Alivio",
    "Desc_Pronto_Pago", "Patrocinio", "Recargo", "Subsidio",
    "Credito_Convenio_Val", "Credito_Icetex_Val", "Ingreso_Neto",
]


def truncar_fechas_a_segundos(df: pd.DataFrame) -> pd.DataFrame:
    """Red de seguridad final: corta la fracción de segundo de TODA columna
    datetime64 del DataFrame (venga de un valor nuevo recién parseado, o de
    filas viejas releídas desde S3 en el upsert incremental) -- solo queda
    año/mes/día/hora/minuto/segundo. Se llama justo antes de escribir a
    Parquet, además de la limpieza puntual en limpiar_matriculas()."""
    for col in df.select_dtypes(include="datetime64").columns:
        df[col] = df[col].dt.floor("s")
    return df


def fechas_a_timestamp_ms(tabla: pa.Table) -> pa.Table:
    """Red de seguridad de TIPOS, complementaria a truncar_fechas_a_segundos():
    toda columna de fecha del Parquet sale como TIMESTAMP(MILLIS), ninguna como
    DATE32/DATE64.

    truncar_fechas_a_segundos() + coerce_timestamps='ms' ya dejan en ms todo lo
    que pandas tipa como datetime64. Lo que no cubren es una columna de objetos
    `datetime.date` (fecha sin hora): pandas la deja como 'object' y pyarrow la
    infiere como DATE32 al construir la tabla, así que se escaparía del
    coerce_timestamps y quedaría con un tipo distinto al resto de las fechas.
    Acá se castea a timestamp('ms') con hora 00:00:00 -- el mismo criterio que
    usa el Silver (_normalizar_datetimes_seg)."""
    campos_fecha = [
        (i, c.name) for i, c in enumerate(tabla.schema)
        if pa.types.is_date(c.type)
    ]
    if not campos_fecha:
        return tabla
    print(f"      DATE -> TIMESTAMP(ms): {[n for _, n in campos_fecha]}")
    for i, nombre in campos_fecha:
        tabla = tabla.set_column(
            i, nombre, tabla.column(nombre).cast(pa.timestamp("ms"))
        )
    return tabla


def norm_clave(x):
    if x is None or (isinstance(x, float) and pd.isna(x)) or pd.isna(x):
        return None
    if isinstance(x, float) and x.is_integer():
        return str(int(x))
    return str(x).strip() or None


def limpiar_matriculas(df: pd.DataFrame) -> pd.DataFrame:
    """Renombra al esquema común y tipa fechas/decimales/texto. Igual para
    Cohorte y Mes -- lo que difiera (enriquecimiento con Recibos, upsert
    incremental, etc.) lo hace cada script después de llamar a esto."""
    df = df.rename(columns=lambda c: RENOMBRAR.get(str(c).strip(), c))
    # Los reportes anteriores no incluyen el desglose por convenio.
    convenio = df.get("Descuento_Convenio", pd.Series(index=df.index, dtype="string"))
    df["Descuento_Convenio"] = convenio.astype("string").str.strip().replace("", pd.NA)
    valor = df.get("Valor_Dcto_Convenio", pd.Series(index=df.index, dtype="float64"))
    df["Valor_Dcto_Convenio"] = pd.to_numeric(valor, errors="coerce").astype("float64")

    for col in ["Fecha_Contabilizacion", "Periodo_CCP"]:
        if col in df.columns:
            # .dt.floor("s"): pandas guarda datetime64[ns] por defecto (más
            # precisión de la que el Excel realmente trae) y sin esto pyarrow
            # escribe TIMESTAMP(NANOS) en el Parquet -- Databricks no lo
            # soporta. Se deja solo año/mes/día/hora/minuto/segundo.
            df[col] = pd.to_datetime(df[col], errors="coerce").dt.floor("s")

    if "Num_Pedido" in df.columns:
        df["Num_Pedido"] = df["Num_Pedido"].apply(norm_clave)
    if "Interlocutor" in df.columns:
        df["Interlocutor"] = df["Interlocutor"].apply(norm_clave)

    for col in COLS_DECIMALES:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "Cant_Matricula" in df.columns:
        import numpy as np
        serie = pd.to_numeric(df["Cant_Matricula"], errors="coerce")
        df["Cant_Matricula"] = np.trunc(serie).astype("Int64")

    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].apply(lambda x: None if pd.isna(x) else str(x).strip() or None)

    return df
