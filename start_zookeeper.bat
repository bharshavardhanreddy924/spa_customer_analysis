@echo off
echo ======================================================================
echo Starting Zookeeper for Kafka
echo ======================================================================
cd C:\kafka1
call .\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
