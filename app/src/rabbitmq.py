from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.exceptions import AMQPConnectionError
from pika.spec import Basic

if TYPE_CHECKING:
    from config import Config

logger = logging.getLogger("message-service.rabbitmq")

RETRY_HEADER = "x-retry-count"
CONNECTION_ATTEMPTS = 10
RETRY_DELAY_SEC = 5


class RabbitMQClient:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.failed_queue = f"{config.RABBITMQ_QUEUE}.failed"
        self.connection = None
        self.channel = None

    def _require_channel(self) -> BlockingChannel:
        if self.channel is None or not self.channel.is_open:
            raise RuntimeError("RabbitMQ канал не инициализирован или уже закрыт")
        return self.channel

    def connect(self) -> None:
        credentials = pika.PlainCredentials(self.config.RABBITMQ_USER, self.config.RABBITMQ_PASS)
        parameters = pika.ConnectionParameters(
            host=self.config.RABBITMQ_HOST,
            port=self.config.RABBITMQ_PORT,
            credentials=credentials,
            heartbeat=30,
            blocked_connection_timeout=30,
        )

        for attempt in range(1, CONNECTION_ATTEMPTS + 1):
            try:
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()

                self.channel.queue_declare(
                    queue=self.config.RABBITMQ_QUEUE,
                    durable=True,
                )

                self.channel.queue_declare(
                    queue=self.failed_queue,
                    durable=True,
                )

                self.channel.basic_qos(prefetch_count=10)

                logger.info(
                    "Подключение к RabbitMQ установлено (host=%s, queue=%s)",
                    self.config.RABBITMQ_HOST,
                    self.config.RABBITMQ_QUEUE,
                )
                return

            except AMQPConnectionError:
                logger.warning(
                    "Попытка подключения %d/%d неудачна",
                    attempt,
                    CONNECTION_ATTEMPTS,
                )

                if attempt == CONNECTION_ATTEMPTS:
                    logger.exception("Не удалось подключиться к RabbitMQ")
                    raise

                time.sleep(RETRY_DELAY_SEC)

    def is_open(self) -> bool:
        return self.connection is not None and self.connection.is_open

    def consume(
        self,
        on_message_callback: Callable[
            [
                BlockingChannel,
                Basic.Deliver,
                pika.BasicProperties,
                bytes,
            ],
            None,
        ],
    ) -> None:

        channel = self._require_channel()

        channel.basic_consume(
            queue=self.config.RABBITMQ_QUEUE,
            on_message_callback=on_message_callback,
            auto_ack=False,
        )

        logger.info(
            "Ожидание сообщений в очереди '%s'...",
            self.config.RABBITMQ_QUEUE,
        )

        self.channel.start_consuming()

    def ack(self, delivery_tag: int) -> None:
        channel = self._require_channel()
        channel.basic_ack(delivery_tag)

    def reject_to_failed(
            self,
            method: Basic.Deliver,
            properties: pika.BasicProperties,
            body: bytes,
    ) -> None:

        channel = self._require_channel()

        channel.basic_publish(
            exchange="",
            routing_key=self.failed_queue,
            body=body,
            properties=properties,
        )

        channel.basic_ack(method.delivery_tag)

        logger.error(
            "Сообщение перемещено в очередь '%s'",
            self.failed_queue,
        )

    def nack_with_retry(
            self,
            method: Basic.Deliver,
            properties: pika.BasicProperties,
            body: bytes,
    ) -> None:

        channel = self._require_channel()

        headers: dict[str, Any] = dict(properties.headers or {})

        retry_count = int(headers.get(RETRY_HEADER, 0)) + 1

        if retry_count <= self.config.RETRY_COUNT:
            headers[RETRY_HEADER] = retry_count

            retry_properties = pika.BasicProperties(
                content_type=properties.content_type or "application/json",
                delivery_mode=2,
                headers=headers,
            )

            channel.basic_publish(
                exchange="",
                routing_key=self.config.RABBITMQ_QUEUE,
                body=body,
                properties=retry_properties,
            )

            channel.basic_ack(method.delivery_tag)

            logger.warning(
                "Повторная обработка %d/%d",
                retry_count,
                self.config.RETRY_COUNT,
            )

            return

        self.reject_to_failed(method, properties, body)

    def close(self) -> None:
        if self.channel is not None and self.channel.is_open:
            self.channel.stop_consuming()

        if self.connection is not None and self.connection.is_open:
            self.connection.close()

def parse_body(body: bytes) -> dict[str, Any]:
    return json.loads(body.decode("utf-8"))