@echo off
echo ============================================
echo   Smart City Analytics Platform - Startup
echo ============================================
echo.

set PROJECT_DIR=C:\Users\subha\Downloads\smart-city-analytics\smart-city-analytics
set VENV=%PROJECT_DIR%\venv\Scripts
set JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot
set HADOOP_HOME=C:\Users\subha\hadoop
set SPARK_HOME=%PROJECT_DIR%\venv\Lib\site-packages\pyspark
set PATH=%JAVA_HOME%\bin;%HADOOP_HOME%\bin;%SPARK_HOME%\bin;%PATH%
set PYSPARK_PYTHON=%VENV%\python.exe
set PYSPARK_DRIVER_PYTHON=%VENV%\python.exe
set KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092

echo [1/7] Starting Docker containers...
docker compose -f "%PROJECT_DIR%\docker-compose.yml" up -d
echo     Waiting 15 seconds for Kafka to be ready...
timeout /t 15 /nobreak >nul

echo [2/7] Starting Traffic Producer...
start "Traffic Producer" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && python data_ingestion/traffic_producer.py"

echo [3/7] Starting Weather Producer...
start "Weather Producer" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && python data_ingestion/weather_producer.py"

echo [4/7] Starting Pollution Producer...
start "Pollution Producer" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && python data_ingestion/pollution_producer.py"

echo [5/7] Starting Spark Streaming Processor...
start "Spark Processor" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && set JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot && set HADOOP_HOME=C:\Users\subha\hadoop && set SPARK_HOME=%PROJECT_DIR%\venv\Lib\site-packages\pyspark && set PATH=C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot\bin;C:\Users\subha\hadoop\bin;%PROJECT_DIR%\venv\Lib\site-packages\pyspark\bin;%PATH% && set PYSPARK_PYTHON=%PROJECT_DIR%\venv\Scripts\python.exe && set PYSPARK_DRIVER_PYTHON=%PROJECT_DIR%\venv\Scripts\python.exe && set KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 spark_streaming\stream_processor.py"

echo [6/7] Starting AI Analytics Agent...
start "AI Agent" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && python ai_agent/insights_agent.py"

echo [7/7] Starting Streamlit Dashboard...
timeout /t 10 /nobreak >nul
start "Dashboard" cmd /k "cd /d %PROJECT_DIR% && venv\Scripts\activate && streamlit run dashboard/app.py"

echo.
echo ============================================
echo   All components started!
echo   Dashboard: http://localhost:8501
echo   Kafka UI:  http://localhost:8085
echo ============================================
timeout /t 5 /nobreak >nul
start http://localhost:8501
