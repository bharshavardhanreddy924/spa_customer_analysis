@echo off
REM Setup script for AI Churn Research Agent
REM This script sets up everything you need in 2 minutes

echo.
echo ========================================
echo AI CHURN RESEARCH AGENT SETUP
echo ========================================
echo.

REM Check if Python is installed
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python not found! Please install Python 3.8+
    pause
    exit /b 1
)

echo [1/4] Installing required packages...
pip install crewai groq python-dotenv flask flask-cors numpy pandas -q

if errorlevel 1 (
    echo ERROR: Failed to install packages
    pause
    exit /b 1
)

echo [2/4] Packages installed successfully!
echo.

echo [3/4] Setup instructions:
echo.
echo 1. Visit: https://console.groq.com
echo 2. Sign up (free)
echo 3. Create an API key
echo 4. Copy your API key
echo.

echo [4/4] Configuration:
echo.
echo Edit the .env file and add:
echo    GROQ_API_KEY=your_api_key_here
echo.
echo After updating .env, you can run:
echo    python churn_research_agent.py
echo.
echo ========================================
echo SETUP COMPLETE!
echo ========================================
echo.
pause
