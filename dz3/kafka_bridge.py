"""Передаёт сообщения из Kafka в локальный TCP-сокет для Spark Streaming."""

from __future__ import annotations

import socket
from threading import Event, Thread
from typing import Optional

from kafka import KafkaConsumer


class KafkaSocketBridge:
    """Kafka consumer -> newline-delimited JSON over TCP.

    Spark Streaming подключается к этому сокету через socketTextStream.
    """

    def __init__(
        self,
        topic: str = "telegram_messages",
        bootstrap_servers: str = "127.0.0.1:9092",
        host: str = "127.0.0.1",
        port: int = 9996,
        group_id: str = "bigdata-hw3-stream",
    ) -> None:
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.host = host
        self.port = port
        self.group_id = group_id

        self._stop_event = Event()
        self._thread: Optional[Thread] = None
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((self.host, self.port))
        self._server.listen(1)
        self._server.settimeout(1.0)

        self._connection: Optional[socket.socket] = None
        self._error: Optional[BaseException] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("KafkaSocketBridge уже запущен.")

        self._thread = Thread(
            target=self._forward_messages,
            name="kafka-to-spark-bridge",
            daemon=True,
        )
        self._thread.start()

    def _forward_messages(self) -> None:
        consumer: Optional[KafkaConsumer] = None
        try:
            consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )

            # Spark Streaming подключается к сокету после запуска StreamingContext.
            while not self._stop_event.is_set():
                try:
                    connection, _ = self._server.accept()
                    self._connection = connection
                    break
                except socket.timeout:
                    continue

            if self._connection is None:
                return

            self._connection.settimeout(2.0)
            while not self._stop_event.is_set():
                records = consumer.poll(timeout_ms=1000)
                for partition_records in records.values():
                    for record in partition_records:
                        payload = record.value
                        if not payload.endswith(b"\n"):
                            payload += b"\n"
                        self._connection.sendall(payload)

        except (
            BrokenPipeError,
            ConnectionResetError,
            ConnectionAbortedError,
        ):
            # Spark может закрыть сокет при остановке StreamingContext.
            pass
        except OSError as exc:
            if not self._stop_event.is_set():
                self._error = exc
        except Exception as exc:
            if not self._stop_event.is_set():
                self._error = exc
        finally:
            if consumer is not None:
                consumer.close()
            if self._connection is not None:
                try:
                    self._connection.close()
                except OSError:
                    pass
            try:
                self._server.close()
            except OSError:
                pass

    def stop(self) -> None:
        self._stop_event.set()

        if self._connection is not None:
            try:
                self._connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._connection.close()
            except OSError:
                pass

        try:
            self._server.close()
        except OSError:
            pass

        if self._thread is not None:
            self._thread.join(timeout=5)

        if self._error is not None:
            raise RuntimeError(
                f"Ошибка передачи данных из Kafka в Spark: {self._error}"
            ) from self._error
