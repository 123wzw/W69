from flask import Flask
from models import db
from config import Config


def init_database():
    app = Flask(__name__)
    app.config.from_object(Config)
    db.init_app(app)

    with app.app_context():
        db.create_all()
        print("数据库初始化完成！")


if __name__ == '__main__':
    init_database()
