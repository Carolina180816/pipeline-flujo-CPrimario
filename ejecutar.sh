#!/usr/bin/env bash
# Pipeline UMV Dana — abre la interfaz (equivalente de ejecutar.bat en Linux/Mac).
set -e
cd "$(dirname "$0")"

if [ ! -f .env ]; then
    echo
    echo "  No existe .env con las credenciales. Lo creo desde la plantilla..."
    cp .env.example .env
    echo "  Listo: edita .env y completa AWS_* y SP_* antes de ejecutar."
    exit 1
fi

if ! python -c "import customtkinter" 2>/dev/null; then
    echo "  Instalando dependencias por primera vez..."
    python -m pip install -r requirements.txt
    python -m playwright install chromium
fi

exec python tablero.py
