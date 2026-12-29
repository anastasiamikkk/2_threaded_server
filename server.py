#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Многопоточный TCP-эхо-сервер.

Сервер принимает входящие подключения в отдельном потоке accept-loop.
На каждого клиента создаётся собственный поток client-N, который читает
данные порциями по 1 КБ и возвращает их обратно (эхо). Благодаря этому
несколько клиентов могут работать с сервером одновременно и независимо.
"""

from __future__ import annotations

import argparse
import itertools
import signal
import socket
import sys
import threading
from datetime import datetime
from typing import Callable

# Значения по умолчанию для адреса и порта сервера.
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 9090

# Размер порции данных, которую поток клиента читает за один вызов recv (1 КБ).
CHUNK_SIZE = 1024

# Максимальное количество символов данных в одном служебном сообщении.
PREVIEW_LIMIT = 80

# Тайм-аут операций accept/recv, чтобы потоки могли проверить флаг остановки.
POLL_TIMEOUT = 0.2


def preview(data: bytes, limit: int = PREVIEW_LIMIT) -> str:
    """Вернуть короткое и безопасное для консоли представление данных."""
    text = data.decode("utf-8", errors="replace")
    text = text.replace("\r", "\\r").replace("\n", "\\n")
    if len(text) > limit:
        text = text[:limit] + "..."
    return repr(text)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Разобрать аргументы командной строки сервера."""
    parser = argparse.ArgumentParser(description="Многопоточный TCP-эхо-сервер.")
    parser.add_argument(
        "--host",
        default=DEFAULT_HOST,
        help=f"адрес, на котором слушать соединения (по умолчанию {DEFAULT_HOST})",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"порт для прослушивания (по умолчанию {DEFAULT_PORT})",
    )
    return parser.parse_args(argv)


def handle_stop_signal(signum: int, frame: object) -> None:
    """Преобразовать сигнал остановки в исключение KeyboardInterrupt."""
    raise KeyboardInterrupt


def install_signal_handlers() -> None:
    """Обеспечить корректную остановку сервера по Ctrl+C и сигналам завершения."""
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, handle_stop_signal)


class ThreadedEchoServer:
    """Многопоточный эхо-сервер: отдельный поток на каждого клиента.

    Класс можно использовать как контекстный менеджер:

        with ThreadedEchoServer("127.0.0.1", 0) as server:
            ...  # server.port содержит фактический порт

    Параметр log_sink позволяет перехватывать служебные сообщения (например,
    в тестах); по умолчанию строки печатаются в стандартный вывод.
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        log_sink: Callable[[str], None] | None = None,
    ) -> None:
        self.host = host
        self.requested_port = port
        # Фактический порт (особенно важен, если запрошен порт 0).
        self.port = port
        self._log_sink = log_sink
        # Блокировка нужна, чтобы строки разных потоков не перемешивались.
        self._log_lock = threading.Lock()
        # Блокировка защищает словарь активных клиентов и список потоков.
        self._clients_lock = threading.Lock()
        self._clients: dict[int, tuple[socket.socket, str]] = {}
        self._client_threads: list[threading.Thread] = []
        self._client_ids = itertools.count(1)
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._server_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._started = False
        self._stopped = False

    @property
    def active_clients(self) -> int:
        """Текущее количество клиентов, обслуживаемых сервером."""
        with self._clients_lock:
            return len(self._clients)

    def log(self, event: str, message: str, thread_name: str | None = None) -> None:
        """Вывести потокобезопасное служебное сообщение сервера."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        name = thread_name or threading.current_thread().name
        line = f"[{timestamp}] [SERVER] [{name}] {event}: {message}"
        # Вывод и перехват логов выполняются под блокировкой, чтобы строки
        # из разных потоков не смешивались и не терялись.
        with self._log_lock:
            if self._log_sink is not None:
                self._log_sink(line)
            else:
                print(line, flush=True)

    def _create_server_socket(self) -> socket.socket:
        """Создать слушающий TCP-сокет и привязать его к заданному адресу."""
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # SO_REUSEADDR позволяет быстро перезапустить сервер на том же порту.
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            server_sock.bind((self.host, self.requested_port))
            # Очередь побольше, чтобы одновременно подключающиеся клиенты
            # не получали отказ, пока accept-поток занят запуском потоков.
            server_sock.listen(128)
            # Тайм-аут нужен, чтобы цикл accept периодически проверял остановку.
            server_sock.settimeout(POLL_TIMEOUT)
        except OSError:
            server_sock.close()
            raise
        return server_sock

    def start(self) -> None:
        """Запустить сервер: открыть порт и запустить поток accept-loop."""
        if self._started:
            return

        self.log("ЗАПУСК СЕРВЕРА", f"подготовка к запуску (host={self.host}, port={self.requested_port})")
        try:
            self._server_sock = self._create_server_socket()
        except OSError as error:
            self.log("ОШИБКА ЗАПУСКА", f"не удалось занять {self.host}:{self.requested_port}: {error}")
            raise

        actual_host, actual_port = self._server_sock.getsockname()
        self.port = actual_port
        self._started = True
        self.log(
            "НАЧАЛО ПРОСЛУШИВАНИЯ",
            f"сервер слушает {actual_host}:{actual_port}; для каждого клиента создаётся отдельный поток",
        )

        # Поток accept-loop только принимает подключения и запускает потоки
        # клиентов. Он не выполняет обмен данными и поэтому не блокируется
        # на медленном клиенте.
        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name="accept-loop",
            daemon=True,
        )
        self._accept_thread.start()
        self._ready_event.set()

    def _accept_loop(self) -> None:
        """Принимать входящие подключения и создавать поток на каждого клиента."""
        assert self._server_sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._server_sock.accept()
            except socket.timeout:
                # Время ожидания истекло — проверяем флаг остановки и продолжаем.
                continue
            except OSError:
                # Слушающий сокет закрыт (обычно при остановке сервера).
                break

            client_id = next(self._client_ids)
            peer = f"{addr[0]}:{addr[1]}"
            # Тайм-аут на чтение нужен, чтобы поток клиента мог проверить
            # флаг остановки, даже если клиент ничего не присылает.
            conn.settimeout(POLL_TIMEOUT)

            thread = threading.Thread(
                target=self._handle_client,
                args=(client_id, conn, addr),
                name=f"client-{client_id}",
                daemon=True,
            )
            with self._clients_lock:
                self._clients[client_id] = (conn, peer)
                # Удаляем ссылки на уже завершившиеся потоки, чтобы список
                # не рос бесконечно при большом числе подключений.
                self._client_threads = [item for item in self._client_threads if item.is_alive()]
                self._client_threads.append(thread)
                active = len(self._clients)

            self.log(
                "ПОДКЛЮЧЕНИЕ КЛИЕНТА",
                f"клиент #{client_id} {peer}; активных клиентов: {active}",
                thread_name="accept-loop",
            )
            self.log(
                "ПОТОК ЗАПУЩЕН",
                f"для клиента #{client_id} создан и запускается поток {thread.name}",
                thread_name="accept-loop",
            )
            # Запускаем поток после записи в лог, чтобы порядок сообщений
            # «ПОДКЛЮЧЕНИЕ КЛИЕНТА → ПОТОК ЗАПУЩЕН → НАЧАЛО ОБСЛУЖИВАНИЯ»
            # был предсказуемым.
            thread.start()

    def _handle_client(self, client_id: int, conn: socket.socket, addr: tuple[str, int]) -> None:
        """Обслужить клиента в отдельном потоке: читать порции по 1 КБ и возвращать их."""
        peer = f"{addr[0]}:{addr[1]}"
        thread_name = threading.current_thread().name
        received_total = 0

        self.log(
            "НАЧАЛО ОБСЛУЖИВАНИЯ",
            f"клиент #{client_id} {peer} обслуживается в потоке {thread_name}",
        )

        try:
            while not self._stop_event.is_set():
                try:
                    data = conn.recv(CHUNK_SIZE)
                except socket.timeout:
                    # Клиент молчит — проверяем флаг остановки и ждём дальше.
                    continue

                if not data:
                    # Пустой результат recv означает, что клиент закрыл соединение.
                    break

                received_total += len(data)
                self.log(
                    "ПРИЁМ ДАННЫХ",
                    f"от клиента #{client_id} {peer} получено {len(data)} байт "
                    f"(всего {received_total}): {preview(data)}",
                )

                # Эхо: возвращаем клиенту ровно то, что от него получили.
                conn.sendall(data)
                self.log(
                    "ОТПРАВКА ДАННЫХ",
                    f"клиенту #{client_id} {peer} возвращено {len(data)} байт: {preview(data)}",
                )
        except (ConnectionError, OSError) as error:
            # При штатной остановке сервера сокет закрывается принудительно,
            # поэтому ошибку обмена в этом случае не считаем аварийной.
            if not self._stop_event.is_set():
                self.log(
                    "ОШИБКА ОБМЕНА",
                    f"соединение с клиентом #{client_id} {peer} прервано: {error}",
                )
        finally:
            try:
                conn.close()
            except OSError:
                pass
            with self._clients_lock:
                self._clients.pop(client_id, None)
                active = len(self._clients)
            self.log(
                "ОТКЛЮЧЕНИЕ КЛИЕНТА",
                f"клиент #{client_id} {peer} отключён; активных клиентов: {active}; "
                f"получено всего {received_total} байт",
            )
            self.log(
                "ПОТОК ЗАВЕРШЁН",
                f"поток {thread_name}, обслуживавший клиента #{client_id}, завершил работу",
            )

    def stop(self) -> None:
        """Остановить сервер: закрыть слушающий сокет и завершить потоки клиентов."""
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()

        server_sock = self._server_sock
        if server_sock is not None:
            try:
                server_sock.close()
            except OSError:
                pass

        # Закрываем сокеты активных клиентов, чтобы их потоки вышли из recv.
        with self._clients_lock:
            clients = list(self._clients.items())
        for _client_id, (conn, _peer) in clients:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass

        if self._accept_thread is not None and self._accept_thread is not threading.current_thread():
            self._accept_thread.join(timeout=3)

        with self._clients_lock:
            threads = list(self._client_threads)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=3)

        if self._started:
            self.log(
                "ОСТАНОВКА СЕРВЕРА",
                "сервер закрыл слушающий сокет и завершил потоки клиентов",
                thread_name=threading.current_thread().name,
            )

    def wait(self, timeout: float | None = None) -> bool:
        """Ждать установки флага остановки; вернуть True, если сервер остановлен."""
        return self._stop_event.wait(timeout)

    def __enter__(self) -> "ThreadedEchoServer":
        self.start()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.stop()


def run_server(host: str, port: int) -> int:
    """Запустить сервер и работать до нажатия Ctrl+C или сигнала завершения."""
    server = ThreadedEchoServer(host, port)
    try:
        server.start()
    except OSError:
        # Сообщение об ошибке уже выведено в start().
        return 1

    try:
        server.wait()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
    return 0


def main(argv: list[str] | None = None) -> int:
    """Точка входа: разобрать аргументы, установить обработчики сигналов и запустить сервер."""
    args = parse_args(argv)
    install_signal_handlers()
    return run_server(args.host, args.port)


if __name__ == "__main__":
    sys.exit(main())
