@echo off
:: ============================================
:: Ejecutar script de actualización On Hand
:: ============================================

REM Activa el entorno de Python (solo si usas venv)
REM call C:\xampp\htdocs\Omega\venv\Scripts\activate.bat

REM Cambia al directorio del proyecto
cd /d C:\xampp\htdocs\Omega\scripts

REM Muestra mensaje de inicio
echo ============================================
echo Iniciando actualización de existencias (On Hand)...
echo Fecha y hora: %date% %time%
echo ============================================

REM Ejecuta el script Python
python update_onhand.py

REM Pausa para que puedas ver el resultado o errores
echo.
echo Proceso finalizado. Presiona una tecla para salir.
pause