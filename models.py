from datetime import datetime
from flask_sqlalchemy import SQLAlchemy

db = SQLAlchemy()


class LogEntry(db.Model):
    __tablename__ = 'log_entries'

    id = db.Column(db.Integer, primary_key=True)
    timestamp = db.Column(db.DateTime, default=datetime.utcnow, index=True)
    service = db.Column(db.String(100), index=True)
    level = db.Column(db.String(20), index=True)
    message = db.Column(db.Text)
    metadata = db.Column(db.JSON)
    topic = db.Column(db.String(100))
    partition = db.Column(db.Integer)
    offset = db.Column(db.BigInteger)

    def to_dict(self):
        return {
            'id': self.id,
            'timestamp': self.timestamp.isoformat() if self.timestamp else None,
            'service': self.service,
            'level': self.level,
            'message': self.message,
            'metadata': self.metadata,
            'topic': self.topic,
            'partition': self.partition,
            'offset': self.offset
        }
