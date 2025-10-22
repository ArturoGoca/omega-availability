@echo off
echo ===============================================
echo Iniciando aplicacion Omega...
echo ===============================================

:: Ir al directorio del proyecto
cd /d C:\xampp\htdocs\Omega

:: Iniciar el servidor Flask
start "" python app.py

:: Esperar 5 segundos para que el servidor arranque
timeout /t 5 /nobreak >nul

:: Abrir Microsoft Edge en el puerto 8000
start msedge http://127.0.0.1:8000

echo.
echo Servidor iniciado y navegador abierto.
pause