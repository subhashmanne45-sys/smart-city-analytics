@echo off
cd /d C:\Users\subha\Downloads\smart-city-analytics\smart-city-analytics
call venv\Scripts\activate
set "JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
set "HADOOP_HOME=C:\Users\subha\hadoop"
set "SPARK_HOME=C:\Users\subha\Downloads\smart-city-analytics\smart-city-analytics\venv\Lib\site-packages\pyspark"
set "PATH=%JAVA_HOME%\bin;%HADOOP_HOME%\bin;%SPARK_HOME%\bin;%PATH%"
set "PYSPARK_PYTHON=C:\Users\subha\Downloads\smart-city-analytics\smart-city-analytics\venv\Scripts\python.exe"
set "PYSPARK_DRIVER_PYTHON=C:\Users\subha\Downloads\smart-city-analytics\smart-city-analytics\venv\Scripts\python.exe"
set "KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092"
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 spark_streaming\stream_processor.py