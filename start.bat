@echo off
chcp 65001 >nul
echo ========================================
echo   Kafka 日志处理系统 - 一键启动脚本
echo ========================================
echo.

echo [1/4] 正在初始化数据库...
python init_db.py
if %errorlevel% neq 0 (
    echo 数据库初始化失败！
    exit /b %errorlevel%
)
echo 数据库初始化完成！
echo.

echo [2/4] 正在启动Kafka消费者（新窗口）...
start "Kafka Consumer" cmd /k "python kafka_consumer.py"
timeout /t 2 /nobreak >nul
echo.

echo [3/4] 正在启动Flask API服务器（新窗口）...
start "Flask API" cmd /k "python app.py"
timeout /t 3 /nobreak >nul
echo.

echo [4/4] 正在启动测试日志生产者（新窗口）...
start "Kafka Producer" cmd /k "python kafka_producer.py --interval 0.5"
echo.

echo ========================================
echo   所有服务已启动！
echo ========================================
echo.
echo 服务地址:
echo   - Flask API:    http://localhost:5000
echo   - API文档:      http://localhost:5000/
echo   - Grafana:      http://localhost:3000 (admin/admin123)
echo.
echo Kafka主题: %KAFKA_TOPIC%
echo.
echo 要启动Grafana，请在grafana目录中运行:
echo   cd grafana
echo   docker-compose up -d
echo.
echo 按任意键退出...
pause >nul
