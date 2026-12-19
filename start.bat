@echo off
cd /d "%~dp0"
echo Starting ArogyaMarg server at http://127.0.0.1:8080/ ...
start "" http://127.0.0.1:8080/
python server.py
