#!/bin/bash

echo "========================================"
echo "  Kafka 日志处理系统 - 一键启动脚本"
echo "========================================"
echo ""

echo "[1/4] 正在初始化数据库..."
python init_db.py
if [ $? -ne 0 ]; then
    echo "数据库初始化失败！"
    exit 1
fi
echo "数据库初始化完成！"
echo ""

echo "[2/4] 正在启动Kafka消费者..."
python kafka_consumer.py &
CONSUMER_PID=$!
sleep 2

echo "[3/4] 正在启动Flask API服务器..."
python app.py &
API_PID=$!
sleep 3

echo "[4/4] 正在启动测试日志生产者..."
python kafka_producer.py --interval 0.5 &
PRODUCER_PID=$!
sleep 1

echo ""
echo "========================================"
echo "  所有服务已启动！"
echo "========================================"
echo ""
echo "服务进程:"
echo "  - Kafka Consumer PID: $CONSUMER_PID"
echo "  - Flask API PID:      $API_PID"
echo "  - Producer PID:       $PRODUCER_PID"
echo ""
echo "服务地址:"
echo "  - Flask API:    http://localhost:5000"
echo "  - API文档:      http://localhost:5000/"
echo "  - Grafana:      http://localhost:3000 (admin/admin123)"
echo ""
echo "要停止所有服务，请运行: kill $CONSUMER_PID $API_PID $PRODUCER_PID"
echo ""
echo "要启动Grafana，请在grafana目录中运行:"
echo "  cd grafana && docker-compose up -d"

trap "kill $CONSUMER_PID $API_PID $PRODUCER_PID; exit" INT
wait
