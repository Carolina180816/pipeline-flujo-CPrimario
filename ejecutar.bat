@echo off
REM ============================================================================
REM  Pipeline UMV Dana - doble click para abrir la interfaz.
REM  Si falta alguna dependencia, la instala sola la primera vez.
REM ============================================================================
cd /d "%~dp0"
title Pipeline UMV Dana

if not exist ".env" (
    echo.
    echo   No existe .env con las credenciales. Lo creo desde la plantilla...
    copy ".env.example" ".env" >nul
    echo   Listo: abri .env y completa AWS_* y SP_* antes de ejecutar.
    echo.
    notepad ".env"
    pause
    exit /b 1
)

python -c "import customtkinter" 2>nul
if errorlevel 1 (
    echo.
    echo   Instalando dependencias por primera vez...
    python -m pip install -r requirements.txt
    python -m playwright install chromium
    echo.
)

python tablero.py
if errorlevel 1 pause
