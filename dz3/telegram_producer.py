"""Сбор новых сообщений из заданных Telegram-каналов и отправка в Kafka."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from kafka import KafkaProducer
from telethon import TelegramClient, events
from telethon.errors import UserAlreadyParticipantError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.types import PeerChannel


CHANNEL_IDS = (
    1050820672,
    1149896996,
    1101170442,
    1036362176,
    1310155678,
    1001872252,
    1054549314,
    1073571855,
)

TOPIC_NAME = "telegram_messages"
PROJECT_DIR = Path(__file__).resolve().parent
SESSION_PATH = PROJECT_DIR / "telegram_session"


def json_serializer(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


async def resolve_channel(
    client: TelegramClient,
    channel_id: int,
) -> Any:
    """Resolve a channel from the local Telethon cache or ask for its public link."""
    try:
        entity = await client.get_entity(PeerChannel(channel_id))
    except (ValueError, TypeError):
        link = input(
            f"Не удалось найти канал {channel_id} в сессии Telegram.\n"
            "Введи его @username или публичную ссылку t.me/...: "
        ).strip()
        if not link:
            raise RuntimeError(f"Для канала {channel_id} не указан адрес.")
        entity = await client.get_entity(link)

    actual_id = getattr(entity, "id", None)
    if actual_id != channel_id:
        raise ValueError(
            f"Ожидался канал с ID {channel_id}, но ссылка ведёт на ID {actual_id}."
        )

    try:
        await client(JoinChannelRequest(entity))
    except UserAlreadyParticipantError:
        pass

    return entity


async def main() -> None:
    load_dotenv(PROJECT_DIR / ".env")
    api_id_raw = os.getenv("TELEGRAM_API_ID", "").strip()
    api_hash = os.getenv("TELEGRAM_API_HASH", "").strip()

    if not api_id_raw or not api_hash:
        raise SystemExit(
            "Не заполнены TELEGRAM_API_ID и TELEGRAM_API_HASH. "
            "Скопируй .env.example в .env и добавь данные с my.telegram.org."
        )

    try:
        api_id = int(api_id_raw)
    except ValueError as exc:
        raise SystemExit("TELEGRAM_API_ID должен быть целым числом.") from exc

    producer = KafkaProducer(
        bootstrap_servers="127.0.0.1:9092",
        value_serializer=json_serializer,
        acks="all",
        retries=3,
    )
    client = TelegramClient(str(SESSION_PATH), api_id, api_hash)

    try:
        await client.start()
        # Загружаем доступные сущности в кеш Telethon.
        await client.get_dialogs()

        channels = []
        for channel_id in CHANNEL_IDS:
            channel = await resolve_channel(client, channel_id)
            channels.append(channel)
            logging.info("Подключён канал: %s (ID %s)", channel.title, channel.id)

        @client.on(events.NewMessage(chats=channels))
        async def on_new_message(event) -> None:
            sender = await event.get_sender()
            chat = await event.get_chat()

            username = getattr(sender, "username", None)
            if not username:
                sender_id = event.sender_id
                username = f"id:{sender_id}" if sender_id is not None else "anonymous"

            record = {
                "username": username,
                "user_id": event.sender_id,
                "channel_id": chat.id,
                "channel_title": getattr(chat, "title", str(chat.id)),
                "message_id": event.id,
                "text": event.raw_text or "",
                "date": event.date.isoformat(),
            }

            # Дожидаемся подтверждения Kafka, чтобы ошибка отправки не терялась.
            delivery = producer.send(TOPIC_NAME, record)
            await asyncio.to_thread(delivery.get, timeout=30)
            logging.info(
                "Сообщение отправлено: канал=%s, отправитель=%s",
                record["channel_id"],
                record["username"],
            )

        logging.info(
            "Сборщик запущен. Ожидание новых сообщений; остановка — Ctrl+C."
        )
        await client.run_until_disconnected()

    finally:
        await client.disconnect()
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Сборщик остановлен пользователем.")
