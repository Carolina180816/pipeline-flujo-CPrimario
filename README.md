# Pipeline UMV Dana

Actualiza las fuentes de datos del tablero **C Primario** desde SharePoint y S3,
y publica los resultados en S3 bajo la subcarpeta `Dana/`.

Es un flujo **aparte de Airflow** y aparte del pipeline unificado: no comparte
scheduler ni rutas de salida con ellos.

> **Las rutas raíz de S3 (sin `Dana/`) son las que lee el CAC.**
> Este flujo no las toca ni las actualiza. Por eso existe la subcarpeta: para
> que dos fuentes del mismo dato no se mezclen.

---

## Correrlo

**La forma fácil:** doble click en **`ejecutar.bat`** (o `./ejecutar.sh` en
Linux/Mac). Abre la interfaz, y la primera vez instala las dependencias y crea
el `.env` solo.

**Por consola:**

```bash
python main.py                  # el plan completo, secuencial
python main.py --paralelo 4     # las automatizaciones independientes, a la vez
python main.py --gui            # la interfaz
python main.py --listar         # etapas, planes, dependencias y tandas
```

### Credenciales: el `.env`

```bash
cp .env.example .env     # copy .env.example .env  en Windows
```

Y completá `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_BUCKET`,
`SP_USER`, `SP_PASS`.

`config.yaml` **ya no lleva secretos**: viaja con la carpeta y se puede
compartir. El `.env` no (está en `.gitignore`). Lo que esté exportado en el
entorno gana sobre el `.env`, así que en un servidor con rol de AWS podés dejar
las dos claves vacías.

### Otras formas

```bash
python main.py --solo pauta             # una automatización sola
python main.py --plan matriculas        # una línea y sus prerrequisitos
python main.py --skip contact_details   # saltar la etapa más lenta
python main.py --re-descargar           # ignorar lo ya bajado
python main.py --cd-completo            # releer los 3 Excel de Contact Details
python main.py --workspace D:/tmp/cp    # otro directorio de trabajo
```

---

## La interfaz

`tablero.py`, en customtkinter — que es tkinter por debajo, así que no arrastra
Qt ni un navegador. Tres pestañas:

| Pestaña | Qué muestra |
|---|---|
| **Ejecución** | las 7 automatizaciones **agrupadas por tanda**, con estado en vivo, cronómetro por etapa y el log coloreado |
| **Bases de datos** | las 28 salidas en S3 agrupadas por la automatización que las produce, con tamaño y frescura |
| **Entorno** | un checklist con semáforo: credenciales, `.env`, SharePoint, `vendor/`, dependencias, workspace y Chromium — cada ítem con su comando de remedio |

**Por qué agrupa por tandas:** una lista plana de 7 etapas no dice nada del
orden real. El pipeline no es una secuencia — son cuatro automatizaciones
independientes, después dos, después una — y eso es lo primero que hay que
entender para saber qué se puede correr solo. Las tandas de la izquierda son las
del plan completo (la estructura del DAG, fija); arriba hay una tira de **plan
efectivo** que se recalcula al marcar o desmarcar etapas.

Otros detalles: filtro de log por etapa y switch de "sólo errores"; colores por
severidad; la frescura en *Bases de datos* va verde (menos de 48 h) / ámbar
(menos de dos semanas) / rojo; atajos `Ctrl+R` ejecutar, `Esc` detener,
`Ctrl+L` limpiar el log, `F5` revisar el entorno; y recuerda la última selección
de etapas y paralelismo en `_tablero_prefs.json` (que no se versiona).

La GUI **no reimplementa nada**: lanza `python main.py --solo <etapa>` usando
`main.comando_etapa()`, y las tandas salen de `main.niveles()` — las mismas
funciones que usa el modo `--paralelo` de la consola. Así la interfaz y la CLI no
se pueden desincronizar.

---

## El flujo de actualización

**No hay fase `descargar`.** Cada automatización baja lo suyo. Antes una sola
etapa bajaba todo, lo que obligaba a esperar los Excel de matrículas para poder
tocar pauta; ahora `python main.py --solo pauta` baja sus tres Excel y corre.

El costo, dicho de frente: ya no es **un** login a SharePoint para todo, sino
uno por automatización que lo necesite. Es el precio de que cada una corra sola.

```
contact_details ──┬─> matriculas ──┐
recibos ──────────┘                │
                  └─> leads ───────┤
pauta ─────────────────────────────┼─> metas
metas_generales ──┬────────────────┘
                  └─> leads
```

Las dependencias están declaradas en `main.DEPENDENCIAS` y de ahí sale todo: el
orden, los planes y el paralelismo. `python main.py --listar` las imprime.

**Tanda por tanda, esto es lo que pasa en una corrida completa:**

| # | Automatización(es) | Qué baja | Qué publica |
|---|---|---|---|
| 1 | `contact_details` ‖ `recibos` ‖ `pauta` ‖ `metas_generales` | el Excel del año vivo ‖ el recibo más reciente ‖ los 3 Excel de canal + TRM ‖ sus Excel del Landing de S3 | 3 + 1 + 6 + 3 objetos |
| 2 | `matriculas` ‖ `leads` | los 4 Consolidado Matrículas ‖ Clever + Referidos | 4 + 3 + 1 objetos |
| 3 | `metas` | CPL_Clever, TRM, Fechas_Cohortes | las 7 salidas del tablero |

Si una etapa falla, **el flujo se detiene** y no arranca la tanda siguiente:
seguir solo dejaría salidas a medias publicadas en S3.

### Las dependencias, una por una

- **`matriculas`** necesita `recibos` y `contact_details`. Su bronze enriquece
  cada matrícula con `N_Cedula` / `Email_Recibos` leyendo el `Recibos.parquet`
  que publica `recibos`, y cruza el silver de contact details.
- **`leads`** necesita `contact_details` (el silver) y `metas_generales` (de su
  `Historico Metas.xlsx` sale `ACTIVO LEADS` / `Programa_Activo`).
- **`metas`** necesita **todo**: `Consolidado_Leads.parquet`, los dos
  `Matriculas_*_Validadas.parquet`, los Silver de pauta y el Historico Metas
  regenerado.
- Las cuatro de la primera tanda no dependen de nada y no se pisan: cada una
  escribe en su propio archivo del workspace.

### `metas_generales` y `metas` son dos automatizaciones distintas

Las dos viven en `Metas/` y las dos hablan de metas, pero hacen cosas
diferentes:

| | qué hace |
|---|---|
| `metas_generales.py` | arma el consolidado de **METAS** (lo que la empresa se propuso): lee la proyección, la meta de ingresos y las planeaciones del Landing de S3, las une con el histórico de Growth, y publica `metas_canal` (mes y cohorte) + el `Historico Metas.xlsx` regenerado |
| `metas.py` | cruza esas metas contra el **REAL** (leads, matrículas, inversión) y produce las 7 salidas del tablero |

O sea: `metas_generales` produce un insumo de `metas.py`. Por eso es su
prerrequisito, y por eso el `Historico Metas.xlsx` que consumen `leads` y
`metas` se lee de `Dana/` — el que esta etapa regenera.

> **Su ENTRADA tiene que seguir siendo la de `Landing/Metas`.** Si se la apunta
> a su propia salida de `Gold`, la etapa se lee a sí misma y borra
> `ACTIVO LEADS` para siempre. Las claves de entrada no se tocan: sólo se
> redirigen las tres de salida.

### Paralelismo

Con `--paralelo N` (o el selector de la GUI) las etapas de una misma tanda
arrancan juntas, cada una **como subproceso**. El aislamiento no es un detalle:
las etapas configuran los scripts vendorizados pisando sus constantes de módulo
(`mod.S3_KEY_* = ...`), así que dos etapas en el mismo proceso se
sobreescribirían esas claves y una podría publicar en la ruta de la otra. Un
proceso por etapa lo hace imposible.

**Dos límites al subir `--paralelo`:**

- **Memoria** — `contact_details` parsea un Excel de ~277 MB y `matriculas` otro
  grande. En un equipo con 8 GB conviene 2, no 4.
- **SharePoint** — cuatro etapas en paralelo son cuatro logins headless
  simultáneos con la *misma* cuenta de servicio. Si empieza a rechazarlos, bajar
  el paralelismo.

---

## Etapas y salidas

28 objetos, todo bajo `s3://<bucket>/Marketing_y_Ventas/UMV/`, siempre con
`Dana/`:

| Automatización | Salidas |
|---|---|
| `contact_details` | `Bronze/Contact Details/Dana/Contact_Details_Consolidado.parquet`, `Silver/.../Contact_Details_Consolidado.parquet` y `.../Historico_Leads.parquet` |
| `recibos` | `Bronze/Recibos/Dana/Recibos.parquet` |
| `pauta` | `{Bronze,Silver}/Pauta/Dana/{Facebook,Google,Tiktok}_{Bronze,Silver}.parquet` |
| `metas_generales` | `Gold/Metas/Dana/metas_canal.parquet`, `.../metas_canal_cohorte.parquet` y `.../Historico Metas.xlsx` |
| `matriculas` | `Bronze/Matriculas/Dana/{Matriculas,Matriculas_Mes}.parquet`, `Silver/Matriculas/Dana/{Matriculas,Matriculas_Mes}_Validadas.parquet`, más los 3 `Consolidado_Matriculas_*.parquet` |
| `leads` | `Silver/Leads/Dana/Consolidado_Leads.parquet` |
| `metas` | las 7: `consolidado_metas_{mes,cohorte}`, `metas_{mes,cohorte}_bi`, `metas_por_canal_{mes,cohorte}` y `Inversion_Prorrateo_Por_Canal.xlsx` |

`metas` es la **etapa final** y publica todo lo que genera `metas.py`. Antes
subía 2 de 7 y las otras 5 quedaban en el workspace: invisibles para el tablero
y perdidas al borrar la carpeta.

**`recibos` es nuevo como automatización.** Antes este flujo sólo *leía* el
`Recibos.parquet` de la ruta raíz, que producía otro proceso; ahora lo genera él
mismo y el bronze de matrículas consume esa salida (`insumos.recibos_key`
apunta a `Dana/`). No declara insumos porque el archivo de recibos **no tiene
nombre fijo**: `recibos_bronze.py` hace el login y se queda con el más reciente
cuyo nombre contenga "recibos", buscando hasta dos subcarpetas dentro de la
misma carpeta de SharePoint de donde salen las matrículas.

---

## Contact Details: incremental por año

**El cambio que más tiempo ahorra.** Los tres `ContactDetails_<año>.xlsx` pesan
~756 MB y eran el tramo más lento. Pero **2024 y 2025 son años cerrados**: su
contenido no cambia nunca más.

Así que el flujo:

1. baja el parquet consolidado que ya está en S3,
2. mira qué años trae (leyendo **solo** la columna de fecha),
3. reusa de ahí los años cerrados,
4. y de SharePoint baja **solo el Excel del año vivo**.

```
antes:  3 Excel de SharePoint  = 756 MB descargados, 3 parseos
ahora:  1 Excel + 1 parquet    = 277 MB descargados, 1 parseo
```

El resultado es **idéntico**: el bronze concatena las mismas filas. Verificado —
`1.618.730` filas reusadas + `947.093` del año vivo = `2.565.823`, el total
exacto del parquet completo.

La decisión se toma una vez por corrida y se cachea en
`_workspace/_plan_contact_details.json`, para que `descargar` y
`contact_details` no puedan discrepar (si una bajara solo 2026 y la otra
esperara los tres, el bronze fallaría).

Se desactiva con `opciones.contact_details_incremental: false`, o por corrida
con `--cd-completo`. Vuelve solo al modo completo si es la primera corrida (no
hay parquet en S3), si no puede bajarlo, o si el parquet no trae ningún año
cerrado.

> **En enero hay que tocar una línea.** `opciones.contact_details_anio_vivo`
> pasa a 2027, y hay que agregar `ContactDetails_2027.xlsx` a
> `insumos.sharepoint` y a `opciones.hojas_contact_details`. Sin eso, 2027 se
> leería como año cerrado y nunca se actualizaría.

---

## Fuentes

**SharePoint** — sitio `ScalalearningUMV`, cuenta de servicio **sin MFA**
(si le activan verificación en dos pasos, la etapa `descargar` deja de
funcionar). Solo esa etapa necesita estas credenciales; el resto del flujo corre
sin ellas.

| Carpeta | Archivos |
|---|---|
| `Bases y Reportes Generales/Matriculas` | los 4 `Consolidado Matrículas` (Cohorte, Mes, y sus dos de Región) |
| `Seguimiento Interno/Leads` | `ContactDetails_<año>.xlsx`, `Clever.xlsx`, `Referidos.xlsx` |
| `Seguimiento Interno/Pauta/<Canal>` | `Facebook.xlsx`, `Google.xlsx`, `Tiktok.xlsx` |
| `Automatizaciones` | `CPL_Clever.xlsx`, `Estandarizacion_TRM.xlsx` |

**S3** — `Gold/Metas/Historico Metas.xlsx`, `Dim/Fechas/Fechas_Cohortes.xlsx`,
`Dim/Calendario/`, `Dim/Programas/`, `Dim/TRM/` y `Bronze/Recibos/Recibos.parquet`
(opcional: enriquece el bronze de matrículas con cédula y correo; si falta, el
bronze corre igual sin eso).

---

## Cómo está armado

### `vendor/` es una copia, no un fork

La lógica de negocio (bronze/silver de matrículas y contact details, metas,
Consolidado Leads, pauta) ya está escrita y validada en el pipeline unificado.
`vendorizar.py` la copia a `vendor/` para que el flujo sea autocontenido.

**No se edita `vendor/` a mano.** Si cambia el original, se vuelve a correr
`python vendorizar.py` — y eso sí necesita los dos repos (`Pipeline Orquestado/`
y `Nueva Medallion/`) al lado. Para **correr** el flujo no hacen falta:
`python vendorizar.py --verificar` lo confirma.

Las claves de S3 no se tocan ahí: cada etapa las sobreescribe en memoria antes
de llamar al `main()` del módulo, y así las salidas van a `Dana/`.
`comun.exigir_salidas_en_dana()` falla **antes** de correr si alguna clave de
escritura quedó apuntando a la raíz.

**Al copiar, `vendorizar.py` borra las credenciales.** Los scripts del repo de
origen las traen escritas como default en el código (`aws_config.PERFILES`,
`matriculas_utils.USER_SP/PASS_SP`); copiarlas tal cual haría que los secretos
viajen dentro de `vendor/`, que es justo lo que evitamos moviéndolos al `.env`.
Los tres los leen del entorno y solo caen al default si la variable no está, y
el flujo siempre exporta las credenciales antes de importar o lanzar un
vendorizado — así que vaciar el default no cambia el comportamiento.

La limpieza va por **patrón**, no por valor: `vendorizar.py` no contiene ningún
secreto y sigue funcionando si rotan la clave en el origen. Si el origen cambia
la *forma* de escribirlas, el patrón no matchea y el script **avisa y falla** en
vez de dejar pasar los secretos en silencio.

### El workspace

Los scripts del pipeline tienen las rutas escritas a mano y relativas, y no se
reescriben. Así que el flujo arma un workspace que reproduce el layout que
esperan:

```
_workspace/
  Bases Parquet/                        <- "../Bases Parquet/..."
  Contact_Details_Consolidado.parquet   <- "../Contact_Details_Consolidado.parquet"
  metas/Historico Metas.xlsx            <- "../metas/Historico Metas.xlsx"
  medallion/                            <- CWD de metas.py y Consolidado Leads.py
    Silver/<canal>_Silver.parquet        <- DIR_SILVER_PAUTA = "./Silver"
    Metas/metas.py
    Contact_Details/Consolidado Leads.py
  _cache/cd_bronze_s3.parquet           <- el consolidado bajado para el incremental
  _logs/<etapa>.log                     <- la salida de cada etapa
  _plan_contact_details.json            <- qué años se leen de Excel
```

Eso es lo que hace que corra en cualquier equipo sin la estructura de carpetas
de la máquina de origen.

### Dos formas de invocar

- **Importando el módulo** (matrículas, contact details): se sobreescriben las
  constantes de S3 y se llama a `main()`. A los bronze se les inyecta además el
  Excel del workspace en lugar de dejarlos ir a SharePoint: evita un segundo
  login, 40 MB de más, y que dos etapas vean versiones distintas del mismo
  archivo.
- **Como subproceso** con `cwd` en el workspace (metas, leads, pauta): toda su
  configuración son rutas relativas al cwd, y `Consolidado Leads.py` tiene un
  espacio en el nombre, así que no es importable.

---

## Llevarlo a otra PC

Es autocontenido: no depende de la estructura de carpetas de la máquina de
origen ni de los repos `Pipeline Orquestado/` y `Nueva Medallion/`.

```bash
git clone <el-remoto> pipeline-umv-dana
cd pipeline-umv-dana

pip install -r requirements.txt
playwright install chromium
cp .env.example .env        # copy en Windows — y completarlo

python main.py --listar     # verificación rápida: etapas, dependencias, tandas
python vendorizar.py --verificar   # confirma que vendor/ está completo
```

Y después `ejecutar.bat` (doble click) o `python main.py --paralelo 4`.

**Requisitos:** Python **3.11 o superior**, y red hacia SharePoint y S3.

**Si no tenés `python` en el PATH**, no importa: los lanzadores detectan el
intérprete probándolo, y si `python` no responde usan `py -3` (el launcher de
Windows, que es lo que queda cuando se instala sin marcar "Add python.exe to
PATH"). La detección se hace **ejecutando**, no con `where`, porque Windows
suele traer un stub de la Microsoft Store llamado `python.exe` que no corre nada
y abre la tienda. Para lanzar sus propias etapas el código usa `sys.executable`
—el intérprete que ya está corriendo—, así que nunca adivina un nombre.

**Si copiás la carpeta a mano** en vez de clonar, dejá afuera `_workspace/`
(~700 MB, se regenera solo), `_bak_*/` y `__pycache__/`. Lo útil son ~600 KB de
código más `vendor/`.

### Lo único que no es automático

`metas` no arranca en frío. `metas.py` lee su propia salida anterior
(`consolidado_metas_mes.parquet`), así que la etapa la siembra desde S3 antes de
correr — y si tampoco está ahí, aborta con el mensaje del arranque en frío en
vez de calcular algo mal. En una instalación nueva eso funciona **siempre que ya
exista esa clave en `Gold/Metas/Dana/`**; si el bucket está vacío, hay que
sembrarla una vez a mano. Las otras seis automatizaciones no tienen este
problema.

---

## El repositorio

La carpeta es un repo git independiente, listo para empujar a un remoto:

```bash
git remote add origin <url>
git push -u origin main
```

**Lo que el `.gitignore` deja afuera, y por qué importa:**

| | |
|---|---|
| `.env` | las credenciales. Nunca al repo. |
| `_workspace/`, `_cache/` | ~700 MB de insumos y salidas intermedias; se regeneran |
| `*.parquet`, `*.xlsx`, `*.csv`, … | **datos**, y no sólo por el tamaño: los recibos y los contact details traen PII (cédula, nombre, correo) |
| `_bak_*/` | backups con timestamp de los cambios a mano |
| `_tablero_prefs.json` | preferencias locales de la interfaz |

El caso que motivó excluir `*.csv`: `recibos_bronze.py` deja un
`recibos_descartados_<ts>.csv` de auditoría **junto al script**, o sea dentro de
`vendor/`, y por eso se colaba al staging con PII adentro.

`vendor/` **sí se versiona**: es lo que hace que el pipeline corra sin los repos
de origen. No lleva secretos — `vendorizar.py` los borra al copiar.

---

## Cosas que conviene saber

**Los bytes de SharePoint NO pasan por Playwright, y hay una razón.**
Los archivos se bajaban con `ctx.request.get(...).body()` de Playwright, y con
los grandes el proceso quedaba **congelado sin tráfico de red**. El log dio el
motivo exacto:

```
Error: EPIPE: broken pipe, write
    at PipeTransport.send (playwright/driver/.../coreBundle.js)
```

El driver Node de Playwright se muere al pasarle el cuerpo del archivo a Python
por su pipe de protocolo. La descarga HTTP ya había terminado *dentro* del
driver; lo que reventaba era el traspaso de esos bytes al proceso Python (el
protocolo los serializa, así que 280 MB se vuelven cientos de MB de mensaje).
Por eso no había consumo de datos: no faltaba descargar nada, estaba trabado del
otro lado. Y encaja con los tamaños — pauta (25/15/2 MB) y recibos (31 MB)
pasaban; ContactDetails (280 MB) y Clever (70 MB) no.

Ahora son **dos fases**: Playwright hace lo único que sólo él puede hacer —el
login de Microsoft— y de ahí salen las cookies; después se cierra el navegador y
los bytes se bajan en **streaming directo a disco** con `urllib`, en chunks de
1 MB, con barra de progreso real (%, MB, MB/s y ETA). Nunca se tiene el archivo
entero en memoria.

La barra se adapta a dónde escribe: en consola se reescribe en el lugar con
`` cuatro veces por segundo; en la interfaz (donde stdout es un pipe y cada
`` sería una línea nueva) se emite espaciada, cada 10% y como mucho cada 3 s.

**Y verifica el tamaño antes de dar el archivo por bueno.** `urllib` no
comprueba que lleguen los bytes del `Content-Length`: si el servidor corta la
conexión a mitad, `read()` devuelve vacío y el bucle termina sin error. Sin ese
chequeo un Excel truncado se renombraba al nombre final y la etapa siguiente
calculaba sobre datos a medias, en silencio. Verificado con un servidor que
corta a los 3 MB de 24: ahora falla y descarta el archivo.

**`metas.py` lee su propia salida previa.** `RUTA_METAS_MES_IN` apunta a
`consolidado_metas_mes.parquet`, el mismo archivo que escribe: el cálculo es
incremental, no reproducible desde cero. Decisión tomada, se deja así. Para que
el resultado sea el mismo en cualquier equipo, la etapa `metas` **siembra** ese
archivo desde S3 antes de arrancar. Un workspace nuevo sin esa semilla da un
resultado distinto a uno que ya corrió — y si tampoco está en S3, la etapa
aborta con el mensaje del arranque en frío en vez de calcular algo mal.

**El histórico 2022-2023 de contact details queda afuera**
(`GENERAR_HISTORICO = False`): no entra en el alcance de C Primario y serían
~300 MB más sin consumidor. El `Historico_Leads.parquet` que igual aparece bajo
`Dana/` es un subproducto: el `main()` del silver sube siempre sus dos salidas y
no tiene flag para saltarse la segunda, así que se redirige para que al menos no
caiga en la ruta raíz.

**`Copia de Fechas de inicio  y fin cohortes .xlsx`** se subió a
`Dim/Fechas/Fechas_Cohortes.xlsx` para que deje de ser un archivo local suelto.
El nombre con **dos espacios** en "inicio  y fin" no es un typo: es como lo
pide `metas.py`.

**Las hojas de los Consolidado Matrículas difieren**: Cohorte usa `"Hoja 1"`
*con* espacio y Mes usa `"Hoja1"` *sin* espacio. Está así en el origen.

**Clever no es un canal de pauta.** No se paga por click, así que no tiene Excel
de campañas ni pasa por el bronze/silver de pauta. Su inversión sale de los
leads por un CPL fijo mensual por nivel (`CPL_Clever.xlsx`), convertido a COP con
la TRM del mes. Lo calculan `metas.py` y `CAC.py`.
