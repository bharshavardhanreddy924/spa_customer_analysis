@echo off
echo ============================================================
echo  Real-Time Customer Analytics with Machine Learning
echo  From Click to Insight: AI-Powered Customer Analysis
echo ============================================================
echo.
echo Starting ML-Enhanced Analytics System...
echo.

REM Navigate to project directory
cd /d "%~dp0"

REM Start browser after delay
start /b cmd /c "timeout /t 4 >nul && start http://localhost:5000"

REM Activate conda and run
call C:\Users\borut\anaconda3\Scripts\activate.bat
python app_ml.py

pause
