import json
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from config import load_config, configure_logging
from db import Database
from rabbitmq import RabbitMQClient, parse_body
from collections.abc import Callable
from typing import Any
import pika
from types import FrameType
from sqlalchemy.exc import SQLAlchemyError

config = load_config()
logger = configure_logging(config.LOG_LEVEL)

def validate_message(payload: dict[str, Any]) -> None:
    if not isinstance(payload, dict):
        raise ValueError("сообщение должно быть JSON-объектом")
    if "data" not in payload or not isinstance(payload["data"], dict):
        raise ValueError("отсутствует или некорректно поле 'data'")
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict) or "timestamp" not in metadata:
        raise ValueError("отсутствует или некорректно поле 'metadata.timestamp'")
    if not isinstance(metadata["timestamp"], (int, float)):
        raise ValueError("'metadata.timestamp' должен быть числом (секунды)")


def _make_health_handler(
    db: Database,
    rabbitmq: RabbitMQClient,
) -> type[BaseHTTPRequestHandler]:

    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/health":
                self.send_response(404)
                self.end_headers()
                return
            db_ok = db.check_connection()
            rmq_ok = rabbitmq.is_open()
            healthy = db_ok and rmq_ok
            body = json.dumps({
                "status": "ok" if healthy else "degraded",
                "postgres": "ok" if db_ok else "unreachable",
                "rabbitmq": "ok" if rmq_ok else "unreachable",
            }).encode("utf-8")
            self.send_response(200 if healthy else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args):
            pass

    return HealthHandler


def start_health_server(db: Database, rabbitmq: RabbitMQClient, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), _make_health_handler(db, rabbitmq))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    logger.info("Health check доступен на порту %d (GET /health)", port)
    return server


def build_on_message(
    db: Database,
    rabbitmq: RabbitMQClient,
) -> Callable[
    [
        pika.adapters.blocking_connection.BlockingChannel,
        pika.spec.Basic.Deliver,
        pika.BasicProperties,
        bytes,
    ],
    None,
]:
    def on_message(
            channel: pika.adapters.blocking_connection.BlockingChannel,
            method: pika.spec.Basic.Deliver,
            properties: pika.BasicProperties,
            body: bytes,
    ) -> None:
        try:
            payload = parse_body(body)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error("Сообщение не является валидным JSON: %s", exc)
            rabbitmq.nack_with_retry(method, properties, body)
            return

        try:
            validate_message(payload)
        except ValueError as exc:
            logger.error("Ошибка валидации сообщения: %s", exc)
            rabbitmq.nack_with_retry(method, properties, body)
            return

        try:
            record_id = db.save_message(payload)
        except SQLAlchemyError:
            logger.exception("Ошибка сохранения сообщения в БД")
            rabbitmq.nack_with_retry(method, properties, body)
            return

        rabbitmq.ack(method.delivery_tag)
        logger.info("Сообщение успешно обработано и сохранено, id=%s", record_id)

    return on_message


def main() -> None:
    logger.info("Запуск message-service (log_level=%s, retry_count=%d)",
                config.LOG_LEVEL, config.RETRY_COUNT)

    db = Database(config)
    db.init_schema()

    rabbitmq = RabbitMQClient(config)
    rabbitmq.connect()

    health_server = start_health_server(db, rabbitmq, config.HEALTH_CHECK_PORT)

    def shutdown(signum: int, frame: FrameType | None) -> None:
        logger.info("Получен сигнал завершения (%s), останавливаемся...", signum)
        rabbitmq.close()
        health_server.shutdown()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    try:
        rabbitmq.consume(build_on_message(db, rabbitmq))
    finally:
        rabbitmq.close()


if __name__ == "__main__":
    main()