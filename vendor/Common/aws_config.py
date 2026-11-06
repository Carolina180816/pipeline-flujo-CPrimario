#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
====================================================================================================
CONFIG GENERAL — AWS / S3  (Pipeline Orquestado / Common / aws_config.py)
====================================================================================================
DESCRIPTION: ÚNICO lugar donde viven las variables de AWS del pipeline. Antes cada script
(main.py, Bronze/*, Silver/*, Dim/dim.py, Metas/metas_generales.py, scripts/upload_s3_scala.py)
repetía su propio bloque de credenciales pegado a mano: al rotar una clave había que editar ~15
archivos y siempre quedaba alguno viejo. Ahora todos importan de acá.

CÓMO LO USA UNA ETAPA
----------------------------------------------------------------------------------------------------
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # raíz de Pipeline Orquestado
    from Common.aws_config import (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION,
                                   S3_BUCKET, GUARDAR_LOCAL, RUTA_LOCAL_BASE, cliente_s3)

    s3 = cliente_s3()

PERFILES
----------------------------------------------------------------------------------------------------
  "umv"    (por defecto) — todo el pipeline Bronze/Silver/Gold/Dim sobre Marketing_y_Ventas/UMV/.
  "scala"  — la carga vieja de parquet_export (scripts/upload_s3_scala.py), que usa otra clave IAM.

CÓMO CAMBIAR UNA CREDENCIAL
----------------------------------------------------------------------------------------------------
1. Lo normal: editar PERFILES acá abajo (un solo archivo) y listo.
2. Sin tocar código (recomendado para producción / al rotar claves): exportar las variables de
   entorno antes de correr el pipeline. Lo que venga del entorno GANA sobre lo escrito acá:

       set AWS_ACCESS_KEY_ID=...        (Windows)   /   export AWS_ACCESS_KEY_ID=...  (bash)
       set AWS_SECRET_ACCESS_KEY=...
       set AWS_REGION=us-west-2
       set S3_BUCKET=umv-bi

   Para el perfil "scala" las variables son SCALA_AWS_ACCESS_KEY_ID / SCALA_AWS_SECRET_ACCESS_KEY.

>>> PENDIENTE: las claves siguen escritas en texto plano (como estaban antes, repartidas en cada
>>> script). Centralizarlas es el primer paso; lo que falta es moverlas a variables de entorno o a
>>> un secreto (y rotar en IAM la que quedó en los archivos viejos del repo). Esta carpeta NO
>>> debería subirse a git con estas líneas dentro.

DEPENDENCIES (pip):
  - boto3
====================================================================================================
"""

from __future__ import annotations

import os
from pathlib import Path

import boto3
from botocore.config import Config as BotoConfig

# Common/ -> Pipeline Orquestado/
BASE_PIPELINE = Path(__file__).resolve().parent.parent

# ============================== credenciales por perfil ==============================
# (lo que esté en el entorno gana sobre estos valores; ver docstring)
PERFILES: dict[str, dict[str, str]] = {
    "umv": {
        "access_key": "",   # vendorizado: sale de AWS_ACCESS_KEY_ID
        "secret_key": "",   # vendorizado: sale de AWS_SECRET_ACCESS_KEY
        "region":     "us-west-2",
        "bucket":     "umv-bi-322234948578-us-west-2-an",
        "env_prefix": "",          # AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION
    },
    "scala": {
        "access_key": "",   # vendorizado: sale de AWS_ACCESS_KEY_ID
        "secret_key": "",   # vendorizado: sale de AWS_SECRET_ACCESS_KEY
        "region":     "us-west-2",
        "bucket":     "umv-bi-322234948578-us-west-2-an",
        "env_prefix": "SCALA_",    # SCALA_AWS_ACCESS_KEY_ID / SCALA_AWS_SECRET_ACCESS_KEY
    },
}

PERFIL_POR_DEFECTO = "umv"


def _del_entorno(nombre: str, defecto: str) -> str:
    """Valor de la variable de entorno `nombre` si está y no está vacía; si no, `defecto`."""
    valor = os.getenv(nombre)
    return valor if valor not in (None, "") else defecto


def credenciales(perfil: str = PERFIL_POR_DEFECTO) -> dict[str, str]:
    """(access_key, secret_key, region, bucket) del perfil, con el entorno pisando el default."""
    if perfil not in PERFILES:
        raise KeyError(f"Perfil de AWS desconocido: {perfil!r}. Perfiles: {list(PERFILES)}")
    cfg = PERFILES[perfil]
    p = cfg["env_prefix"]
    return {
        "access_key": _del_entorno(f"{p}AWS_ACCESS_KEY_ID", cfg["access_key"]),
        "secret_key": _del_entorno(f"{p}AWS_SECRET_ACCESS_KEY", cfg["secret_key"]),
        "region":     _del_entorno(f"{p}AWS_REGION", _del_entorno(f"{p}AWS_DEFAULT_REGION", cfg["region"])),
        "bucket":     _del_entorno(f"{p}S3_BUCKET", cfg["bucket"]),
    }


# ============================== valores del perfil por defecto ==============================
# Los scripts del pipeline importan estos nombres directamente, igual que cuando los tenían
# definidos en su propio encabezado -- así el cambio no tocó el resto de cada script.
_DEF = credenciales(PERFIL_POR_DEFECTO)
AWS_ACCESS_KEY_ID     = _DEF["access_key"]
AWS_SECRET_ACCESS_KEY = _DEF["secret_key"]
AWS_REGION            = _DEF["region"]
S3_BUCKET             = _DEF["bucket"]

if not AWS_ACCESS_KEY_ID or not AWS_SECRET_ACCESS_KEY:
    raise SystemExit(
        "Faltan credenciales de AWS. Defínelas en Pipeline Orquestado/Common/aws_config.py "
        "o exporta AWS_ACCESS_KEY_ID y AWS_SECRET_ACCESS_KEY."
    )

# ============================== rutas y flags comunes ==============================
# Prefijo bajo el que vive TODO el medallion en el bucket. Se usa para espejar la ruta de S3
# dentro de Local/ cuando se corre con --local (ver ruta_local()).
PREFIJO_UMV = "Marketing_y_Ventas/UMV/"

# Backup previo a sobreescribir una key (cada etapa define su propio S3_BACKUP_PREFIX).
HACER_BACKUP = _del_entorno("HACER_BACKUP", "1") == "1"

# La enciende main.py con --local: cada etapa escribe en Local/<misma ruta que en S3> en vez de
# hacer put_object. Las lecturas de entrada siguen viniendo de S3.
GUARDAR_LOCAL   = os.getenv("GUARDAR_LOCAL", "0") == "1"
RUTA_LOCAL_BASE = BASE_PIPELINE / "Local"

# Timeouts: sin esto boto3 puede quedarse esperando indefinidamente con una red intermitente y
# dejar una etapa colgada a mitad del pipeline.
CONFIG_BOTO = BotoConfig(
    connect_timeout=30,
    read_timeout=300,
    retries={"max_attempts": 5, "mode": "standard"},
)


# ============================== helpers ==============================
def cliente_s3(perfil: str = PERFIL_POR_DEFECTO, **kwargs):
    """Cliente boto3 de S3 ya autenticado con el perfil pedido."""
    cred = credenciales(perfil)
    kwargs.setdefault("config", CONFIG_BOTO)
    return boto3.client(
        "s3",
        aws_access_key_id=cred["access_key"],
        aws_secret_access_key=cred["secret_key"],
        region_name=cred["region"],
        **kwargs,
    )


def bucket(perfil: str = PERFIL_POR_DEFECTO) -> str:
    return credenciales(perfil)["bucket"]


_CLIENTES: dict[str, object] = {}


def cliente_compartido(perfil: str = PERFIL_POR_DEFECTO):
    """Un único cliente por perfil, reutilizado (para helpers que se llaman muchas veces)."""
    if perfil not in _CLIENTES:
        _CLIENTES[perfil] = cliente_s3(perfil)
    return _CLIENTES[perfil]


def s3_key_exists(key: str, s3=None, nombre_bucket: str | None = None) -> bool:
    """True si la key existe en el bucket (head_object)."""
    s3 = s3 or cliente_compartido()
    try:
        s3.head_object(Bucket=nombre_bucket or S3_BUCKET, Key=key)
        return True
    except Exception:
        return False


def exportar_credenciales_a_entorno(perfil: str = PERFIL_POR_DEFECTO) -> None:
    """Deja las credenciales en os.environ para las librerías que las leen de ahí
    (duckdb con httpfs, pyarrow/fsspec, awswrangler...)."""
    cred = credenciales(perfil)
    os.environ["AWS_ACCESS_KEY_ID"]     = cred["access_key"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = cred["secret_key"]
    os.environ["AWS_DEFAULT_REGION"]    = cred["region"]
    os.environ["AWS_REGION"]            = cred["region"]


def configurar_duckdb(con, perfil: str = PERFIL_POR_DEFECTO) -> None:
    """Instala httpfs y carga las credenciales en una conexión de duckdb."""
    cred = credenciales(perfil)
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_region='{cred['region']}';")
    if cred["access_key"] and cred["secret_key"]:
        con.execute(f"SET s3_access_key_id='{cred['access_key']}';")
        con.execute(f"SET s3_secret_access_key='{cred['secret_key']}';")


def ruta_local(key: str) -> Path:
    """Key de S3 -> ruta dentro de Local/ espejando la misma estructura de carpetas.
    (modo --local: Marketing_y_Ventas/UMV/Silver/x.parquet -> Local/Silver/x.parquet)"""
    return RUTA_LOCAL_BASE / key.split(PREFIJO_UMV, 1)[-1]


def uri(key: str, perfil: str = PERFIL_POR_DEFECTO) -> str:
    return f"s3://{bucket(perfil)}/{key}"
