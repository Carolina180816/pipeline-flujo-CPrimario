# -*- coding: utf-8 -*-
"""Módulos compartidos por todas las etapas del Pipeline Orquestado.

  aws_config.py     configuración general de AWS / S3 (credenciales, región,
                    bucket, modo --local) + helpers de cliente.
  homologacion.py   homologación de Canal (mapa canónico + regla ULTIMA-HORA)
                    y de Programa (clave + alias + catálogo Dim_Programas),
                    para que las dos columnas salgan escritas igual en TODAS
                    las tablas del pipeline.

Los scripts de etapa viven en subcarpetas (Bronze/, Silver/, Dim/) y algunos
fuera del pipeline (Nueva Medallion/Metas/), así que importan este paquete
agregando la raíz de "Pipeline Orquestado" al sys.path:

    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from Common import aws_config, homologacion
"""
