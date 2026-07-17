import logging
import os
import sys
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()

@dataclass(slots=True)
class Config:
    RABBITMQ_HOST: str = field(default_factory=lambda: os.getenv("RABBITMQ_HOST", "localhost"))
    RABBITMQ_PORT: int = field(default_factory=lambda: int(os.getenv("RABBITMQ_PORT", "5672")))
    RABBITMQ_USER: str = field(default_factory=lambda: os.getenv("RABBITMQ_USER", "guest"))
    RABBITMQ_PASS: str = field(default_factory=lambda: os.getenv("RABBITMQ_PASS", "guest"))
    RABBITMQ_QUEUE: str | None = field(default_factory=lambda: os.getenv("RABBITMQ_QUEUE"))

    POSTGRES_HOST: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    POSTGRES_PORT: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    POSTGRES_USER: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "postgres"))
    POSTGRES_PASS: str = field(default_factory=lambda: os.getenv("POSTGRES_PASS", "postgres"))
    POSTGRES_DB: str | None = field(default_factory=lambda: os.getenv("POSTGRES_DB"))
    POSTGRES_TABLE: str = field(default_factory=lambda: os.getenv("POSTGRES_TABLE", "messages"))

    LOG_LEVEL: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").upper())
    RETRY_COUNT: int = field(default_factory=lambda: int(os.getenv("RETRY_COUNT", "3")))

    HEALTH_CHECK_PORT: int = field(default_factory=lambda: int(os.getenv("HEALTH_CHECK_PORT", "8080")))

    def __post_init__(self) -> None:
        self._validate()

    def _validate(self) -> None:
        required = {
            "RABBITMQ_QUEUE": self.RABBITMQ_QUEUE,
            "POSTGRES_DB": self.POSTGRES_DB,
        }

        missing = [name for name, value in required.items() if not value]

        if missing:
            raise ValueError(
                f"Не заданы обязательные переменные окружения: {', '.join(missing)}"
            )

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql+psycopg2://{self.POSTGRES_USER}:{self.POSTGRES_PASS}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )


def load_config() -> Config:
    return Config()


def configure_logging(log_level: str) -> logging.Logger:
    level = getattr(logging, log_level, logging.INFO)

    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        stream=sys.stdout,
    )

    return logging.getLogger("message-service")