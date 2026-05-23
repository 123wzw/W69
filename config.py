import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    KAFKA_BROKERS = os.getenv('KAFKA_BROKERS', 'localhost:9092').split(',')
    KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'logs')
    KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'log-consumer-group')
    KAFKA_AUTO_OFFSET_RESET = os.getenv('KAFKA_AUTO_OFFSET_RESET', 'latest')

    SQLALCHEMY_DATABASE_URI = os.getenv('DATABASE_URL', 'sqlite:///logs.db')
    SQLALCHEMY_TRACK_MODIFICATIONS = False

    FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
    FLASK_PORT = int(os.getenv('FLASK_PORT', 5000))
    FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'True').lower() == 'true'

    LOG_BATCH_SIZE = int(os.getenv('LOG_BATCH_SIZE', 500))
    LOG_POLL_TIMEOUT = int(os.getenv('LOG_POLL_TIMEOUT', 1000))
    LOG_FLUSH_INTERVAL = float(os.getenv('LOG_FLUSH_INTERVAL', 5.0))
    LOG_MAX_POLL_RECORDS = int(os.getenv('LOG_MAX_POLL_RECORDS', 500))

    KAFKA_FETCH_MIN_BYTES = int(os.getenv('KAFKA_FETCH_MIN_BYTES', 10240))
    KAFKA_FETCH_MAX_WAIT_MS = int(os.getenv('KAFKA_FETCH_MAX_WAIT_MS', 500))
    KAFKA_SESSION_TIMEOUT_MS = int(os.getenv('KAFKA_SESSION_TIMEOUT_MS', 45000))
    KAFKA_HEARTBEAT_INTERVAL_MS = int(os.getenv('KAFKA_HEARTBEAT_INTERVAL_MS', 15000))

    LOG_LEVEL_FILTER = os.getenv('LOG_LEVEL_FILTER', '')
    LOG_VALID_LEVELS = ['DEBUG', 'INFO', 'WARN', 'WARNING', 'ERROR', 'FATAL', 'CRITICAL']

    @staticmethod
    def get_filtered_levels():
        filter_str = Config.LOG_LEVEL_FILTER.upper().strip()
        if not filter_str or filter_str == 'ALL':
            return set(Config.LOG_VALID_LEVELS)
        levels = [l.strip() for l in filter_str.split(',')]
        return set(l for l in levels if l in Config.LOG_VALID_LEVELS)
