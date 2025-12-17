# ======================================================================
#    REAL-TIME CUSTOMER ANALYTICS SYSTEM
#    From Click to Insight
#    Team: Srivanth, Boru Harshavardhan, Niranjan
# ======================================================================

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "   REAL-TIME CUSTOMER ANALYTICS SYSTEM" -ForegroundColor Green
Write-Host "   From Click to Insight" -ForegroundColor Green
Write-Host "   Team: Srivanth, Boru Harshavardhan, Niranjan" -ForegroundColor Yellow
Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Starting the complete system..." -ForegroundColor White
Write-Host ""

# Step 1: Activate conda base environment
Write-Host "[1/3] Activating conda base environment..." -ForegroundColor Yellow
& C:\Users\borut\anaconda3\shell\condabin\conda-hook.ps1
conda activate base

# Step 2: Change to project directory
Write-Host "[2/3] Setting up project directory..." -ForegroundColor Yellow
Set-Location "C:\Users\borut\Desktop\stream processing\LAB"

# Step 3: Start browser after delay (background job)
Write-Host "[3/3] Starting Flask Dashboard with Kafka Simulator..." -ForegroundColor Yellow
Start-Job -ScriptBlock {
    Start-Sleep -Seconds 3
    Start-Process "http://localhost:5000"
} | Out-Null

Write-Host ""
Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "   Dashboard: http://localhost:5000" -ForegroundColor Green
Write-Host "   Press Ctrl+C to stop the application" -ForegroundColor Yellow
Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host ""

# Run the application
python app.py
