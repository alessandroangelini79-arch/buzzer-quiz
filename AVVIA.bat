@echo off
cd /d "%~dp0"
py -3 -m pip install -r requirements.txt
if errorlevel 1 (
  echo Installazione fallita. Controlla Python e connessione Internet.
  pause
  exit /b 1
)
start "" "http://localhost:8000/#host"
py -3 -m uvicorn main:app --host 0.0.0.0 --port 8000
pause
