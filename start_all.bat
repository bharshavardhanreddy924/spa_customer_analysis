@echo off
echo ======================================================================
echo    REAL-TIME CUSTOMER ANALYTICS SYSTEM
echo    From Click to Insight
echo    Team: Srivanth, Boru Harshavardhan, Niranjan
echo ======================================================================
echo.
echo Starting the complete system...
echo.

REM Activate conda base environment
call C:\Users\borut\anaconda3\Scripts\activate.bat base

echo [1/3] Environment activated: conda base
echo [2/3] Starting Flask Dashboard with Kafka Simulator...
echo [3/3] Opening browser to http://localhost:5000
echo.
echo ======================================================================
echo    Dashboard: http://localhost:5000
echo    Press Ctrl+C to stop the application
echo ======================================================================
echo.

REM Change to project directory
cd /d "C:\Users\borut\Desktop\stream processing\LAB"

REM Open browser after 3 seconds (in background)
start "" cmd /c "timeout /t 3 >nul && start http://localhost:5000"

REM Run the application
python app.py

pause
