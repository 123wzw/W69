import json
import time
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from config import Config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class LogProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=Config.KAFKA_BROKERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.services = ['user-service', 'order-service', 'payment-service', 'api-gateway', 'auth-service']
        self.levels = ['DEBUG', 'INFO', 'INFO', 'INFO', 'WARN', 'ERROR', 'FATAL']
        self.messages = {
            'user-service': [
                'User login successful',
                'User registration completed',
                'User profile updated',
                'User logout',
                'Failed login attempt',
                'User session expired'
            ],
            'order-service': [
                'Order created successfully',
                'Order status changed to processing',
                'Order shipped',
                'Order delivered',
                'Order cancelled',
                'Inventory check failed'
            ],
            'payment-service': [
                'Payment processed successfully',
                'Payment failed - insufficient funds',
                'Payment refunded',
                'Payment gateway timeout',
                'Credit card expired'
            ],
            'api-gateway': [
                'Request rate limit exceeded',
                'Circuit breaker opened',
                'Circuit breaker closed',
                'Upstream service unavailable',
                'Request routed successfully'
            ],
            'auth-service': [
                'Token generated',
                'Token refreshed',
                'Token revoked',
                'Invalid token provided',
                'Authentication successful',
                'Permission denied'
            ]
        }

    def generate_log(self):
        service = random.choice(self.services)
        level = random.choice(self.levels)
        message = random.choice(self.messages[service])

        log_data = {
            'timestamp': datetime.utcnow().isoformat(),
            'service': service,
            'level': level,
            'message': message,
            'request_id': f'req_{random.randint(100000, 999999)}',
            'duration_ms': random.randint(10, 5000),
            'user_id': random.randint(1, 1000) if level != 'DEBUG' else None
        }
        return log_data

    def send_log(self):
        log_data = self.generate_log()
        try:
            future = self.producer.send(Config.KAFKA_TOPIC, value=log_data)
            future.get(timeout=10)
            logger.info(f"发送: {log_data['level']} - {log_data['service']} - {log_data['message']}")
        except Exception as e:
            logger.error(f"发送失败: {e}")

    def start(self, interval=1.0):
        logger.info(f"开始向Kafka主题 {Config.KAFKA_TOPIC} 发送测试日志...")
        logger.info(f"连接到Kafka broker: {Config.KAFKA_BROKERS}")
        try:
            while True:
                self.send_log()
                time.sleep(interval)
        except KeyboardInterrupt:
            logger.info("生产者已停止")
        finally:
            self.producer.close()


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='Kafka日志测试生产者')
    parser.add_argument('--interval', type=float, default=1.0,
                        help='发送间隔（秒），默认1秒')
    args = parser.parse_args()

    producer = LogProducer()
    producer.start(interval=args.interval)
