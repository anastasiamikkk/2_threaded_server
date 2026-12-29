"""Интеграционные тесты многопоточного эхо-сервера и клиента."""

from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from server import ThreadedEchoServer  # noqa: E402  (импорт после настройки sys.path)

CLIENT_SCRIPT = BASE_DIR / "client.py"


def free_port() -> int:
    """Найти свободный TCP-порт на локальном интерфейсе."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(predicate, timeout: float = 3.0, message: str = "условие не выполнено вовремя") -> None:
    """Периодически проверять условие до истечения тайм-аута."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(message)


class RunningServer:
    """Контекстный менеджер: запускает сервер на свободном порту и собирает его логи."""

    def __init__(self) -> None:
        self.logs: list[str] = []
        self._logs_lock = threading.Lock()
        self.server = ThreadedEchoServer(host="127.0.0.1", port=0, log_sink=self._sink)
        self.port = 0

    def _sink(self, line: str) -> None:
        with self._logs_lock:
            self.logs.append(line)

    def log_text(self) -> str:
        with self._logs_lock:
            return "\n".join(self.logs)

    def stop(self) -> str:
        self.server.stop()
        return self.log_text()

    def __enter__(self) -> "RunningServer":
        self.server.start()
        self.port = self.server.port
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def connect(port: int, timeout: float = 3.0) -> socket.socket:
    """Подключиться к серверу на локальном интерфейсе."""
    return socket.create_connection(("127.0.0.1", port), timeout=timeout)


def recv_exact(sock: socket.socket, size: int) -> bytes:
    """Принять ровно size байт, возможно несколькими порциями."""
    chunks: list[bytes] = []
    remaining = size
    while remaining:
        data = sock.recv(min(1024, remaining))
        if not data:
            raise ConnectionError("соединение закрыто раньше времени")
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


def echo_once(sock: socket.socket, message: str) -> str:
    """Отправить сообщение в уже открытый сокет и вернуть эхо."""
    payload = message.encode("utf-8")
    sock.sendall(payload)
    return recv_exact(sock, len(payload)).decode("utf-8")


def run_client(port: int, stdin_text: str) -> subprocess.CompletedProcess[str]:
    """Запустить client.py отдельным процессом с заданным стандартным вводом."""
    return subprocess.run(
        [
            sys.executable,
            "-X",
            "utf8",
            str(CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--timeout",
            "5",
        ],
        input=stdin_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
    )


class ThreadedEchoServerTests(unittest.TestCase):
    def test_single_client_echo_and_all_service_events(self) -> None:
        message = "Привет, многопоточный сервер!"
        with RunningServer() as running:
            with connect(running.port) as sock:
                self.assertEqual(echo_once(sock, message), message)
            wait_for(
                lambda: "ПОТОК ЗАВЕРШЁН" in running.log_text(),
                message="Поток клиента не завершился после отключения",
            )
            server_log = running.stop()

        for event in (
            "ЗАПУСК СЕРВЕРА",
            "НАЧАЛО ПРОСЛУШИВАНИЯ",
            "ПОДКЛЮЧЕНИЕ КЛИЕНТА",
            "ПОТОК ЗАПУЩЕН",
            "НАЧАЛО ОБСЛУЖИВАНИЯ",
            "ПРИЁМ ДАННЫХ",
            "ОТПРАВКА ДАННЫХ",
            "ОТКЛЮЧЕНИЕ КЛИЕНТА",
            "ПОТОК ЗАВЕРШЁН",
            "ОСТАНОВКА СЕРВЕРА",
        ):
            self.assertIn(event, server_log, "Нет служебного сообщения: " + event)
        self.assertIn("[client-1]", server_log)
        self.assertIn("обслуживается в потоке client-1", server_log)
        self.assertIn(message, server_log)

    def test_large_message_is_echoed_in_1024_byte_chunks(self) -> None:
        message = "A" * 2500  # 1024 + 1024 + 452 байта
        with RunningServer() as running:
            with connect(running.port) as sock:
                self.assertEqual(echo_once(sock, message), message)
            wait_for(lambda: "ПОТОК ЗАВЕРШЁН" in running.log_text())
            server_log = running.stop()

        self.assertGreaterEqual(server_log.count("получено 1024 байт"), 2)
        self.assertIn("получено 452 байт", server_log)
        self.assertIn("получено всего 2500 байт", server_log)

    def test_several_clients_are_served_simultaneously_in_separate_threads(self) -> None:
        with RunningServer() as running:
            sockets = [connect(running.port) for _ in range(3)]
            try:
                # Ждём, пока accept-loop примет все три подключения и запустит
                # для каждого отдельный поток. Однопоточный сервер не смог бы
                # довести active_clients до 3, пока первый клиент молчит.
                wait_for(
                    lambda: running.server.active_clients == 3,
                    message="Сервер не принял три подключения одновременно",
                )

                # Клиенты 1 и 3 молчат и не закрывают соединение. Если бы сервер
                # обслуживал клиентов последовательно, ответ клиенту 2 не пришёл бы.
                self.assertEqual(echo_once(sockets[1], "второй клиент"), "второй клиент")
                self.assertEqual(echo_once(sockets[2], "третий клиент"), "третий клиент")
                self.assertEqual(echo_once(sockets[0], "первый клиент"), "первый клиент")
                # Повторное сообщение в том же соединении обрабатывается тем же потоком.
                self.assertEqual(echo_once(sockets[1], "ещё одно сообщение"), "ещё одно сообщение")
            finally:
                for sock in sockets:
                    sock.close()

            wait_for(
                lambda: running.server.active_clients == 0,
                message="Сервер не зафиксировал отключение всех клиентов",
            )
            wait_for(
                lambda: running.log_text().count("ПОТОК ЗАВЕРШЁН") == 3,
                message="Не все потоки клиентов завершились",
            )
            server_log = running.stop()

        for name in ("client-1", "client-2", "client-3"):
            self.assertIn(f"[{name}]", server_log, "Не найден поток " + name)
        self.assertEqual(server_log.count("ПОТОК ЗАПУЩЕН"), 3)
        self.assertEqual(server_log.count("ПОДКЛЮЧЕНИЕ КЛИЕНТА"), 3)
        self.assertIn("активных клиентов: 3", server_log)
        self.assertIn("второй клиент", server_log)
        self.assertIn("третий клиент", server_log)

    def test_client_sends_several_messages_in_one_connection(self) -> None:
        with RunningServer() as running:
            with connect(running.port) as sock:
                for text in ("раз", "два", "три"):
                    self.assertEqual(echo_once(sock, text), text)
            wait_for(lambda: "ПОТОК ЗАВЕРШЁН" in running.log_text())
            server_log = running.stop()

        self.assertEqual(server_log.count("ПОТОК ЗАПУЩЕН"), 1)
        self.assertEqual(server_log.count("ПРИЁМ ДАННЫХ"), 3)
        self.assertEqual(server_log.count("ОТПРАВКА ДАННЫХ"), 3)
        self.assertIn("[client-1]", server_log)

    def test_server_keeps_working_after_client_disconnect(self) -> None:
        with RunningServer() as running:
            with connect(running.port) as first:
                self.assertEqual(echo_once(first, "первое подключение"), "первое подключение")
            wait_for(lambda: running.server.active_clients == 0)

            # После отключения первого клиента сервер продолжает слушать порт.
            with connect(running.port) as second:
                self.assertEqual(echo_once(second, "второе подключение"), "второе подключение")
            wait_for(lambda: "ПОТОК ЗАВЕРШЁН" in running.log_text() and running.log_text().count("ПОТОК ЗАВЕРШЁН") == 2)
            server_log = running.stop()

        self.assertEqual(server_log.count("ПОДКЛЮЧЕНИЕ КЛИЕНТА"), 2)
        self.assertEqual(server_log.count("ПОТОК ЗАПУЩЕН"), 2)
        self.assertIn("[client-2]", server_log)
        self.assertIn("второе подключение", server_log)

    def test_client_program_roundtrip_and_service_messages(self) -> None:
        with RunningServer() as running:
            result = run_client(running.port, "первое сообщение\nвторое сообщение\nexit\n")
            wait_for(lambda: running.server.active_clients == 0)
            wait_for(lambda: running.log_text().count("ПОТОК ЗАВЕРШЁН") == 1)
            server_log = running.stop()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("СОЕДИНЕНИЕ С СЕРВЕРОМ", result.stdout)
        self.assertIn("ОТПРАВКА ДАННЫХ СЕРВЕРУ", result.stdout)
        self.assertIn("ПРИЁМ ДАННЫХ ОТ СЕРВЕРА", result.stdout)
        self.assertIn("РАЗРЫВ СОЕДИНЕНИЯ С СЕРВЕРОМ", result.stdout)
        self.assertIn("Эхо получено полностью: первое сообщение", result.stdout)
        self.assertIn("Эхо получено полностью: второе сообщение", result.stdout)
        self.assertEqual(result.stdout.count("ОТПРАВКА ДАННЫХ СЕРВЕРУ"), 2)
        self.assertEqual(server_log.count("ПРИЁМ ДАННЫХ"), 2)
        self.assertEqual(server_log.count("ОТПРАВКА ДАННЫХ"), 2)

    def test_client_reports_connection_error(self) -> None:
        result = run_client(free_port(), "привет\n")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ОШИБКА", result.stdout)
        self.assertIn("не удалось подключиться", result.stdout)


if __name__ == "__main__":
    unittest.main()
