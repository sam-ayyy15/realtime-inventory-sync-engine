@echo off
setlocal
cd /d "%~dp0"
call .venv\Scripts\activate.bat
echo This wipes all data volumes (Postgres, Redpanda, Spark jar cache) so the next start.bat run begins clean.
python scripts\run_pipeline.py --down --wipe
echo.
pause
