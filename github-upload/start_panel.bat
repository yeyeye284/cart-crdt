@echo off
cd /d "%~dp0"
python -m scripts.run_cluster
echo.
echo Cluster stopped.
pause
