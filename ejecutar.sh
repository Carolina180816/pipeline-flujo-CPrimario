#!/usr/bin/env bash
# Pipeline UMV Dana — abre la interfaz (equivalente de ejecutar.bat).
set -e
cd "$(dirname "$0")"

# Que interprete hay. Se prueba ejecutando, no con "which": en Windows/Git Bash
# puede haber un python.exe que es el stub de la Microsoft Store y no corre nada.
PY=""
for cand in python3 python "py -3"; do
    if $cand -c "import sys; sys.exit(0 if sys.version_info>=(3,11) else 1)" \
        >/dev/null 2>&1; then
        PY="$cand"
        break
    fi
done

if [ -z "$PY" ]; then
    echo
    echo "  No encontre Python 3.11 o superior."
    echo "  Probe con python3, python y py -3, y ninguno respondio."
    exit 1
fi
echo "  Interprete: $PY"

if [ ! -f .env ]; then
    echo
    echo "  No existe .env con las credenciales. Lo creo desde la plantilla..."
    cp .env.example .env
    echo "  Listo: completa AWS_* y SP_* antes de ejecutar."
    exit 1
fi

if ! $PY -c "import customtkinter" >/dev/null 2>&1; then
    echo "  Instalando dependencias por primera vez..."
    $PY -m pip install -r requirements.txt
    $PY -m playwright install chromium
fi

exec $PY tablero.py
