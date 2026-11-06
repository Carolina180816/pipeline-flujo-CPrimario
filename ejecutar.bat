@echo off
REM ============================================================================
REM  Pipeline UMV Dana - doble click para abrir la interfaz.
REM  Si falta alguna dependencia, la instala sola la primera vez.
REM ============================================================================
setlocal
cd /d "%~dp0"
title Pipeline UMV Dana

REM --- Que interprete hay en esta maquina -------------------------------------
REM  No alcanza con "where python": en Windows suele haber un stub de la
REM  Microsoft Store que se llama python.exe, no corre nada y abre la tienda.
REM  Asi que se PRUEBA ejecutando, y si no sirve se cae al lanzador "py", que
REM  es lo que queda instalado cuando se marca "py launcher" y no se agrega
REM  python.exe al PATH.
set "PY="
python -c "import sys; sys.exit(0 if sys.version_info>=(3,11) else 1)" >nul 2>&1
if not errorlevel 1 set "PY=python"

if not defined PY (
    py -3 -c "import sys; sys.exit(0 if sys.version_info>=(3,11) else 1)" >nul 2>&1
    if not errorlevel 1 set "PY=py -3"
)

if not defined PY (
    echo.
    echo   No encontre Python 3.11 o superior.
    echo.
    echo   Probe con "python" y con "py -3" y ninguno respondio.
    echo   Instalalo de https://www.python.org/downloads/ y marca
    echo   "Add python.exe to PATH" o "py launcher".
    echo.
    pause
    exit /b 1
)
echo   Interprete: %PY%

REM --- Credenciales -----------------------------------------------------------
if not exist ".env" (
    echo.
    echo   No existe .env con las credenciales. Lo creo desde la plantilla...
    copy ".env.example" ".env" >nul
    echo   Listo: completa AWS_* y SP_* antes de ejecutar.
    echo.
    notepad ".env"
    pause
    exit /b 1
)

REM --- Dependencias -----------------------------------------------------------
%PY% -c "import customtkinter" >nul 2>&1
if errorlevel 1 (
    echo.
    echo   Instalando dependencias por primera vez...
    %PY% -m pip install -r requirements.txt
    %PY% -m playwright install chromium
    echo.
)

%PY% tablero.py
if errorlevel 1 pause
endlocal
