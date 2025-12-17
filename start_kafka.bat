@echo off
echo ======================================================================
echo Starting Kafka Broker
echo ======================================================================
echo NOTE: Make sure Zookeeper is running first!
echo ======================================================================
timeout /t 3
cd C:\kafka1
call .\bin\windows\kafka-server-start.bat .\config\server.properties
