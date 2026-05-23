import json
import logging
import threading
import time
from datetime import datetime
from collections import defaultdict, deque
from kafka import KafkaConsumer, TopicPartition
from flask import Flask
from models import db, LogEntry
from config import Config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class LogConsumer:
    def __init__(self):
        self.app = Flask(__name__)
        self.app.config.from_object(Config)
        db.init_app(self.app)

        self.batch_size = Config.LOG_BATCH_SIZE
        self.poll_timeout = Config.LOG_POLL_TIMEOUT
        self.max_poll_records = Config.LOG_MAX_POLL_RECORDS
        self.flush_interval = Config.LOG_FLUSH_INTERVAL

        self.filtered_levels = Config.get_filtered_levels()

        self.message_buffer = deque()
        self.buffer_lock = threading.Lock()
        self.last_flush_time = time.time()
        self.running = True

        self.offset_tracker = defaultdict(dict)
        self.filtered_count = 0
        self.processed_count = 0

        self.consumer = KafkaConsumer(
            bootstrap_servers=Config.KAFKA_BROKERS,
            group_id=Config.KAFKA_GROUP_ID,
            auto_offset_reset=Config.KAFKA_AUTO_OFFSET_RESET,
            enable_auto_commit=False,
            max_poll_records=self.max_poll_records,
            fetch_min_bytes=Config.KAFKA_FETCH_MIN_BYTES,
            fetch_max_wait_ms=Config.KAFKA_FETCH_MAX_WAIT_MS,
            fetch_max_bytes=52428800,
            max_partition_fetch_bytes=1048576,
            request_timeout_ms=305000,
            session_timeout_ms=Config.KAFKA_SESSION_TIMEOUT_MS,
            heartbeat_interval_ms=Config.KAFKA_HEARTBEAT_INTERVAL_MS,
            value_deserializer=lambda x: self._deserialize(x),
            api_version_auto_timeout_ms=10000
        )

        self.consumer.subscribe([Config.KAFKA_TOPIC])

        self.flush_thread = threading.Thread(target=self._flush_worker, daemon=True)

    def _deserialize(self, data):
        try:
            return json.loads(data.decode('utf-8'))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return {'message': data.decode('utf-8', errors='replace')}

    def _parse_log_level(self, log_data):
        level = log_data.get('level', log_data.get('log_level', 'INFO'))
        return str(level).upper()

    def _parse_timestamp(self, log_data):
        ts = log_data.get('timestamp', log_data.get('time', log_data.get('ts')))
        if ts:
            if isinstance(ts, (int, float)):
                return datetime.fromtimestamp(ts / 1000 if ts > 10000000000 else ts)
            if isinstance(ts, str):
                try:
                    return datetime.fromisoformat(ts.replace('Z', '+00:00'))
                except ValueError:
                    pass
        return datetime.utcnow()

    def _create_log_entry(self, log_data, topic, partition, offset):
        return LogEntry(
            timestamp=self._parse_timestamp(log_data),
            service=log_data.get('service', log_data.get('app', 'unknown')),
            level=self._parse_log_level(log_data),
            message=log_data.get('message', log_data.get('msg', str(log_data))),
            metadata={k: v for k, v in log_data.items()
                      if k not in ['timestamp', 'time', 'ts', 'service', 'app', 'level', 'log_level', 'message', 'msg']},
            topic=topic,
            partition=partition,
            offset=offset
        )

    def _flush_buffer(self):
        with self.buffer_lock:
            if not self.message_buffer:
                return 0

            batch = list(self.message_buffer)
            self.message_buffer.clear()

        if not batch:
            return 0

        try:
            with self.app.app_context():
                log_entries = []
                for msg_data, topic, partition, offset in batch:
                    if isinstance(msg_data, dict):
                        log_entries.append(
                            self._create_log_entry(msg_data, topic, partition, offset)
                        )
                        self.offset_tracker[partition][offset] = True

                if log_entries:
                    db.session.bulk_save_objects(log_entries)
                    db.session.commit()

                    self._commit_offsets()

                    count = len(log_entries)
                    logger.info(f"批量保存 {count} 条日志，缓冲区长: {len(self.message_buffer)}")
                    return count
        except Exception as e:
            logger.error(f"批量保存失败: {e}")
            db.session.rollback()
            with self.buffer_lock:
                self.message_buffer.extendleft(batch)
        return 0

    def _commit_offsets(self):
        try:
            offsets = {}
            for partition, offset_dict in self.offset_tracker.items():
                if offset_dict:
                    max_offset = max(offset_dict.keys())
                    tp = TopicPartition(Config.KAFKA_TOPIC, partition)
                    offsets[tp] = max_offset + 1

            if offsets:
                self.consumer.commit(offsets)
                self.offset_tracker.clear()
        except Exception as e:
            logger.warning(f"Offset提交失败: {e}")

    def _flush_worker(self):
        while self.running:
            try:
                time.sleep(0.5)
                current_time = time.time()

                should_flush = False
                with self.buffer_lock:
                    buffer_size = len(self.message_buffer)

                if buffer_size >= self.batch_size:
                    should_flush = True
                elif buffer_size > 0 and (current_time - self.last_flush_time) >= self.flush_interval:
                    should_flush = True

                if should_flush:
                    self._flush_buffer()
                    self.last_flush_time = current_time
            except Exception as e:
                logger.error(f"刷新线程错误: {e}")

    def start(self):
        logger.info(f"开始消费Kafka主题: {Config.KAFKA_TOPIC}")
        logger.info(f"连接到Kafka broker: {Config.KAFKA_BROKERS}")
        logger.info(f"批量大小: {self.batch_size}, 刷新间隔: {self.flush_interval}秒")
        logger.info(f"级别筛选: {sorted(self.filtered_levels) if self.filtered_levels != set(Config.LOG_VALID_LEVELS) else '全部级别'}")

        self.flush_thread.start()
        last_report_time = time.time()

        try:
            while self.running:
                records = self.consumer.poll(
                    timeout_ms=self.poll_timeout,
                    max_records=self.max_poll_records
                )

                batch_count = 0
                filtered_in_batch = 0
                for tp, messages in records.items():
                    for message in messages:
                        log_data = message.value
                        log_level = self._parse_log_level(log_data) if isinstance(log_data, dict) else 'INFO'

                        if log_level in self.filtered_levels:
                            with self.buffer_lock:
                                self.message_buffer.append((
                                    log_data,
                                    message.topic,
                                    message.partition,
                                    message.offset
                                ))
                            batch_count += 1
                        else:
                            filtered_in_batch += 1

                self.processed_count += batch_count
                self.filtered_count += filtered_in_batch

                current_time = time.time()
                if (current_time - last_report_time) >= 10:
                    with self.buffer_lock:
                        buffer_size = len(self.message_buffer)
                    filter_rate = (self.filtered_count / max(1, self.processed_count + self.filtered_count)) * 100
                    logger.info(
                        f"消费统计 - 速度: {self.processed_count / 10:.1f} msg/s, "
                        f"过滤: {self.filtered_count / 10:.1f} msg/s ({filter_rate:.1f}%), "
                        f"缓冲区: {buffer_size}, 级别筛选: {sorted(self.filtered_levels)}"
                    )
                    self.processed_count = 0
                    self.filtered_count = 0
                    last_report_time = current_time

        except KeyboardInterrupt:
            logger.info("收到停止信号，正在优雅关闭...")
        except Exception as e:
            logger.error(f"消费者错误: {e}")
        finally:
            self.running = False
            logger.info("等待缓冲区刷新...")
            time.sleep(1)
            self._flush_buffer()
            logger.info("最终提交offset...")
            self._commit_offsets()
            self.consumer.close()
            logger.info("消费者已停止")


if __name__ == '__main__':
    consumer = LogConsumer()
    consumer.start()
