"""PortPulse – Global Port Congestion and Shipping Network Analytics
Main Flask Application Entrypoint
"""
import math
from flask import Flask, jsonify
from flask.json.provider import DefaultJSONProvider
from flask_cors import CORS
from config import Config
from backend.authentication.auth import ensure_default_users, login_manager
from backend.database import db
from backend.database.schema_helper import ensure_mysql_schema
from backend.routes.admin_routes import admin_bp
from backend.routes.analytics_routes import analytics_bp
from backend.routes.auth_routes import auth_bp
from backend.routes.dashboard_routes import dashboard_bp
from backend.routes.dataset_routes import datasets_bp
from backend.routes.page_routes import pages_bp
from backend.routes.processing_routes import processing_bp
from backend.routes.report_routes import reports_bp


def _sanitize_for_json(obj):
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, dict):
        return {k: _sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_for_json(v) for v in obj]
    # Handle numpy / pandas scalar types safely
    if hasattr(obj, "item") and callable(obj.item):
        return _sanitize_for_json(obj.item())
    return obj


class SafeJSONProvider(DefaultJSONProvider):
    """Strict RFC-8259 JSON provider converting NaN/Infinity to null."""
    def dumps(self, obj, **kwargs):
        kwargs.setdefault("allow_nan", False)
        return super().dumps(_sanitize_for_json(obj), **kwargs)


def create_app(config_object=Config, init_db: bool = True) -> Flask:
    app = Flask(
        __name__,
        template_folder="frontend/templates",
        static_folder="frontend/static",
    )
    app.json = SafeJSONProvider(app)
    app.config.from_object(config_object)
    Config.ensure_directories()

    CORS(app, resources={r"/api/*": {"origins": "*"}})

    if init_db and not app.config.get("TESTING"):
        try:
            ensure_mysql_schema(app)
        except Exception as exc:
            app.logger.warning("MySQL schema check skipped or failed: %s", exc)

    db.init_app(app)
    login_manager.init_app(app)

    app.register_blueprint(pages_bp)
    app.register_blueprint(auth_bp)
    app.register_blueprint(dashboard_bp)
    app.register_blueprint(datasets_bp)
    app.register_blueprint(processing_bp)
    app.register_blueprint(analytics_bp)
    app.register_blueprint(reports_bp)
    app.register_blueprint(admin_bp)

    @app.errorhandler(413)
    def file_too_large(_err):
        return jsonify({"error": f"File exceeds max upload limit ({app.config['MAX_UPLOAD_MB']} MB)."}), 413

    with app.app_context():
        try:
            db.create_all()
            ensure_default_users()
        except Exception as exc:
            app.logger.warning("Database initialization warning: %s", exc)

    return app


app = create_app()

if __name__ == "__main__":
    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if sock.connect_ex((Config.HOST, Config.PORT)) == 0:
        sock.close()
        raise SystemExit(
            f"[PortPulse] Port {Config.PORT} on {Config.HOST} is already in use by another process. "
            f"Stop the other server or set PORT=5050 in .env before starting PortPulse."
        )
    sock.close()
    app.run(host=Config.HOST, port=Config.PORT, debug=False)
