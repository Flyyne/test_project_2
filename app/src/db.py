from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from sqlalchemy import JSON, DateTime, create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker, Mapped, mapped_column
from sqlalchemy.orm import DeclarativeBase

if TYPE_CHECKING:
    from config import Config

logger = logging.getLogger("message-service.db")

class Base(DeclarativeBase):
    pass


class Message(Base):
    __tablename__ = os.getenv("POSTGRES_TABLE", "messages")

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=text("NOW()")
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True
    )


class Database:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.engine = create_engine(
            config.postgres_dsn,
            pool_pre_ping=True,
            pool_size=5,
            max_overflow=10,
            future=True,
        )
        self.session_factory = sessionmaker(
            bind=self.engine,
            future=True,
        )
        self.Message = Message

    def init_schema(self) -> None:
        try:
            Base.metadata.create_all(self.engine, tables=[self.Message.__table__])
            logger.info("Таблица '%s' готова к использованию", self.config.POSTGRES_TABLE)
        except SQLAlchemyError:
            logger.exception("Не удалось инициализировать схему БД")
            raise

    def save_message(
            self,
            payload: dict[str, Any],
    ) -> int:
        with self.session_factory() as session:
            try:
                record = self.Message(
                    payload=payload,
                    processed_at=datetime.now(timezone.utc),
                )

                session.add(record)
                session.commit()
                session.refresh(record)

                return record.id

            except SQLAlchemyError:
                session.rollback()
                logger.exception("Ошибка записи сообщения в БД")
                raise

    def check_connection(self) -> bool:
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except SQLAlchemyError:
            logger.warning("PostgreSQL недоступен", exc_info=True)
            return False