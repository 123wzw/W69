from datetime import datetime, timedelta
from flask import Flask, request, jsonify
from flask_cors import CORS
from sqlalchemy import func, and_
from models import db, LogEntry
from config import Config

app = Flask(__name__)
app.config.from_object(Config)
db.init_app(app)
CORS(app)


def parse_datetime(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace('Z', '+00:00'))
    except ValueError:
        return None


@app.route('/api/health', methods=['GET'])
def health_check():
    return jsonify({'status': 'ok', 'timestamp': datetime.utcnow().isoformat()})


@app.route('/api/logs', methods=['GET'])
def get_logs():
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 50, type=int)
    per_page = min(per_page, 500)

    query = LogEntry.query

    service = request.args.get('service')
    if service:
        query = query.filter(LogEntry.service == service)

    level = request.args.get('level')
    if level:
        query = query.filter(LogEntry.level == level.upper())

    search = request.args.get('search')
    if search:
        query = query.filter(LogEntry.message.like(f'%{search}%'))

    start_time = parse_datetime(request.args.get('start_time'))
    end_time = parse_datetime(request.args.get('end_time'))

    if start_time:
        query = query.filter(LogEntry.timestamp >= start_time)
    if end_time:
        query = query.filter(LogEntry.timestamp <= end_time)

    query = query.order_by(LogEntry.timestamp.desc())
    pagination = query.paginate(page=page, per_page=per_page, error_out=False)

    return jsonify({
        'logs': [log.to_dict() for log in pagination.items],
        'total': pagination.total,
        'page': page,
        'per_page': per_page,
        'pages': pagination.pages
    })


@app.route('/api/logs/<int:log_id>', methods=['GET'])
def get_log(log_id):
    log = LogEntry.query.get_or_404(log_id)
    return jsonify(log.to_dict())


@app.route('/api/logs/levels', methods=['GET'])
def get_log_levels():
    levels = db.session.query(
        LogEntry.level,
        func.count(LogEntry.id).label('count')
    ).group_by(LogEntry.level).all()

    return jsonify([{
        'level': level,
        'count': count
    } for level, count in levels])


@app.route('/api/logs/levels/options', methods=['GET'])
def get_level_options():
    from config import Config
    return jsonify({
        'valid_levels': Config.LOG_VALID_LEVELS,
        'default_level': 'ALL',
        'description': '用于日志筛选的可用级别列表'
    })


@app.route('/api/logs/services', methods=['GET'])
def get_services():
    services = db.session.query(
        LogEntry.service,
        func.count(LogEntry.id).label('count')
    ).group_by(LogEntry.service).all()

    return jsonify([{
        'service': service,
        'count': count
    } for service, count in services])


@app.route('/api/logs/stats', methods=['GET'])
def get_log_stats():
    start_time = parse_datetime(request.args.get('start_time')) or (datetime.utcnow() - timedelta(hours=1))
    end_time = parse_datetime(request.args.get('end_time')) or datetime.utcnow()
    interval = request.args.get('interval', 'minute')

    time_format = {
        'minute': "%Y-%m-%d %H:%M:00",
        'hour': "%Y-%m-%d %H:00:00",
        'day': "%Y-%m-%d 00:00:00"
    }.get(interval, "%Y-%m-%d %H:%M:00")

    stats = db.session.query(
        func.strftime(time_format, LogEntry.timestamp).label('time_bucket'),
        LogEntry.level,
        func.count(LogEntry.id).label('count')
    ).filter(
        and_(
            LogEntry.timestamp >= start_time,
            LogEntry.timestamp <= end_time
        )
    ).group_by('time_bucket', LogEntry.level).order_by('time_bucket').all()

    service_filter = request.args.get('service')
    if service_filter:
        stats = db.session.query(
            func.strftime(time_format, LogEntry.timestamp).label('time_bucket'),
            LogEntry.level,
            func.count(LogEntry.id).label('count')
        ).filter(
            and_(
                LogEntry.timestamp >= start_time,
                LogEntry.timestamp <= end_time,
                LogEntry.service == service_filter
            )
        ).group_by('time_bucket', LogEntry.level).order_by('time_bucket').all()

    result = {}
    for time_bucket, level, count in stats:
        if time_bucket not in result:
            result[time_bucket] = {'time': time_bucket}
        result[time_bucket][level] = count

    return jsonify(list(result.values()))


@app.route('/', methods=['GET'])
def root():
    return jsonify({
        'name': 'Kafka Log API',
        'endpoints': {
            'GET /api/health': '健康检查',
            'GET /api/logs': '日志列表（支持page, per_page, service, level, search, start_time, end_time）',
            'GET /api/logs/<id>': '单条日志详情',
            'GET /api/logs/levels': '日志级别统计',
            'GET /api/logs/levels/options': '可用日志级别列表（供下拉菜单使用）',
            'GET /api/logs/services': '服务列表统计',
            'GET /api/logs/stats': '日志时间序列统计（支持start_time, end_time, interval, service）'
        }
    })


@app.route('/grafana', methods=['GET', 'POST'])
def grafana():
    if request.method == 'GET':
        return jsonify({'status': 'ok'})

    data = request.get_json() or {}
    return jsonify([{
        'target': 'log_levels',
        'datapoints': []
    }])


@app.route('/grafana/search', methods=['POST'])
def grafana_search():
    return jsonify([
        'log_counts',
        'error_rate',
        'service_distribution',
        'level_distribution'
    ])


@app.route('/grafana/query', methods=['POST'])
def grafana_query():
    data = request.get_json() or {}
    targets = data.get('targets', [])
    range_data = data.get('range', {})
    start = parse_datetime(range_data.get('from')) or (datetime.utcnow() - timedelta(hours=1))
    end = parse_datetime(range_data.get('to')) or datetime.utcnow()

    results = []

    for target in targets:
        target_name = target.get('target', 'log_counts')
        ref_id = target.get('refId', 'A')

        if target_name == 'log_counts':
            time_format = "%Y-%m-%d %H:%M:00"
            stats = db.session.query(
                func.strftime(time_format, LogEntry.timestamp).label('time_bucket'),
                func.count(LogEntry.id).label('count')
            ).filter(
                and_(LogEntry.timestamp >= start, LogEntry.timestamp <= end)
            ).group_by('time_bucket').order_by('time_bucket').all()

            datapoints = []
            for time_bucket, count in stats:
                dt = datetime.strptime(time_bucket, "%Y-%m-%d %H:%M:00")
                datapoints.append([count, int(dt.timestamp() * 1000)])

            results.append({
                'target': target_name,
                'datapoints': datapoints,
                'refId': ref_id
            })

        elif target_name == 'error_rate':
            time_format = "%Y-%m-%d %H:%M:00"
            stats = db.session.query(
                func.strftime(time_format, LogEntry.timestamp).label('time_bucket'),
                func.count(LogEntry.id).label('total'),
                func.sum(func.iif(LogEntry.level.in_(['ERROR', 'FATAL', 'CRITICAL']), 1, 0)).label('errors')
            ).filter(
                and_(LogEntry.timestamp >= start, LogEntry.timestamp <= end)
            ).group_by('time_bucket').order_by('time_bucket').all()

            datapoints = []
            for time_bucket, total, errors in stats:
                dt = datetime.strptime(time_bucket, "%Y-%m-%d %H:%M:00")
                rate = (errors / total * 100) if total > 0 else 0
                datapoints.append([round(rate, 2), int(dt.timestamp() * 1000)])

            results.append({
                'target': 'error_rate_percent',
                'datapoints': datapoints,
                'refId': ref_id
            })

        elif target_name == 'level_distribution':
            stats = db.session.query(
                LogEntry.level,
                func.count(LogEntry.id).label('count')
            ).filter(
                and_(LogEntry.timestamp >= start, LogEntry.timestamp <= end)
            ).group_by(LogEntry.level).all()

            datapoints = []
            for level, count in stats:
                datapoints.append({
                    'metric': level,
                    'value': count
                })

            results.append({
                'target': target_name,
                'datapoints': datapoints if datapoints else [],
                'type': 'table',
                'columns': [{'text': 'Level', 'type': 'string'}, {'text': 'Count', 'type': 'number'}],
                'rows': [[level, count] for level, count in stats],
                'refId': ref_id
            })

        elif target_name == 'service_distribution':
            stats = db.session.query(
                LogEntry.service,
                func.count(LogEntry.id).label('count')
            ).filter(
                and_(LogEntry.timestamp >= start, LogEntry.timestamp <= end)
            ).group_by(LogEntry.service).order_by(func.count(LogEntry.id).desc()).all()

            results.append({
                'target': target_name,
                'type': 'table',
                'columns': [{'text': 'Service', 'type': 'string'}, {'text': 'Count', 'type': 'number'}],
                'rows': [[service, count] for service, count in stats],
                'refId': ref_id
            })

    return jsonify(results)


@app.route('/grafana/annotations', methods=['POST'])
def grafana_annotations():
    data = request.get_json() or {}
    range_data = data.get('range', {})
    start = parse_datetime(range_data.get('from')) or (datetime.utcnow() - timedelta(hours=1))
    end = parse_datetime(range_data.get('to')) or datetime.utcnow()

    errors = LogEntry.query.filter(
        and_(
            LogEntry.timestamp >= start,
            LogEntry.timestamp <= end,
            LogEntry.level.in_(['ERROR', 'FATAL', 'CRITICAL'])
        )
    ).order_by(LogEntry.timestamp).all()

    annotations = []
    for error in errors:
        annotations.append({
            'annotation': data.get('annotation', {}),
            'time': int(error.timestamp.timestamp() * 1000),
            'title': f'{error.level} - {error.service}',
            'text': error.message,
            'tags': [error.level, error.service]
        })

    return jsonify(annotations)


if __name__ == '__main__':
    app.run(host=Config.FLASK_HOST, port=Config.FLASK_PORT, debug=Config.FLASK_DEBUG)
