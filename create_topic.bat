@echo off
echo ======================================================================
echo Creating Kafka Topic: shopping-events
echo ======================================================================
cd C:\kafka1
call .\bin\windows\kafka-topics.bat --create --topic shopping-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
echo.
echo ======================================================================
echo Listing all topics:
echo ======================================================================
call .\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
echo.
echo Done!
pause
