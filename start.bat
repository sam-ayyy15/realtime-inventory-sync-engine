@echo off
setlocal
cd /d "%~dp0"

if not exist .venv (
    echo Creating virtual environment...
    python -m venv .venv
)

call .venv\Scripts\activate.bat
echo Installing/checking Python dependencies...
pip install -q -r requirements.txt

python scripts\run_pipeline.py %*

echo.
pause
