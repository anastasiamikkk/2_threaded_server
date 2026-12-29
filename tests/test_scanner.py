"""Тесты многопоточного сканера TCP-портов."""

from __future__ import annotations

import io
import socket
import subprocess
import sys
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import scanner  # noqa: E402  (импорт после настройки sys.path)

SCANNER_SCRIPT = BASE_DIR / "scanner.py"


def free_port() -> int:
    """Найти свободный TCP-порт на локальном интерфейсе."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def open_listeners(count: int) -> tuple[list[int], list[socket.socket]]:
    """Занять несколько близких свободных портов в диапазоне 45000–60000."""
    listeners: list[socket.socket] = []
    ports: list[int] = []
    port = 45000
    while len(listeners) < count and port <= 60000:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(("127.0.0.1", port))
            sock.listen(5)
        except OSError:
            sock.close()
            port += 1
            continue
        listeners.append(sock)
        ports.append(port)
        port += 1
    if len(listeners) < count:
        for sock in listeners:
            sock.close()
        raise RuntimeError("Не удалось найти свободные порты для теста")
    return ports, listeners


class ScannerTests(unittest.TestCase):
    def test_parse_port_range(self) -> None:
        self.assertEqual(scanner.parse_port_range("80"), (80, 80))
        self.assertEqual(scanner.parse_port_range(" 1 - 1024 "), (1, 1024))
        self.assertEqual(scanner.parse_port_range("65535"), (65535, 65535))
        for bad in ("", "0-10", "10-5", "70000", "abc", "1-2-3", "80-"):
            with self.subTest(value=bad):
                with self.assertRaises(ValueError):
                    scanner.parse_port_range(bad)

    def test_scan_port_detects_listening_and_closed_ports(self) -> None:
        ports, listeners = open_listeners(1)
        try:
            self.assertTrue(scanner.scan_port("127.0.0.1", ports[0], timeout=0.5))
            self.assertFalse(scanner.scan_port("127.0.0.1", free_port(), timeout=0.2))
        finally:
            for sock in listeners:
                sock.close()

    def test_scan_ports_returns_sorted_open_ports(self) -> None:
        ports, listeners = open_listeners(2)
        try:
            progress = scanner.ProgressBar(total=ports[-1] - ports[0] + 1, enabled=False)
            result = scanner.scan_ports(
                "127.0.0.1",
                ports[0],
                ports[-1],
                timeout=0.3,
                workers=8,
                progress=progress,
            )
        finally:
            for sock in listeners:
                sock.close()

        self.assertIn(ports[0], result)
        self.assertIn(ports[-1], result)
        self.assertEqual(result, sorted(result))
        self.assertTrue(all(ports[0] <= port <= ports[-1] for port in result))

    def test_progress_bar_reaches_100_percent(self) -> None:
        stream = io.StringIO()
        progress = scanner.ProgressBar(total=4, width=10, stream=stream, enabled=True)
        progress.update(2, open_count=1)
        progress.finish(open_count=2)
        text = stream.getvalue()
        self.assertIn("50.0% (2/4)", text)
        self.assertIn("100.0% (4/4)", text)
        self.assertIn("открыто: 2", text)
        self.assertIn("##########", text)
        self.assertTrue(text.endswith("\n"))

    def test_cli_outputs_open_ports_in_order(self) -> None:
        ports, listeners = open_listeners(2)
        try:
            result = subprocess.run(
                [
                    sys.executable,
                    "-X",
                    "utf8",
                    str(SCANNER_SCRIPT),
                    "--host",
                    "127.0.0.1",
                    "--ports",
                    f"{ports[0]}-{ports[-1]}",
                    "--workers",
                    "4",
                    "--timeout",
                    "0.3",
                    "--no-progress",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=20,
            )
        finally:
            for sock in listeners:
                sock.close()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for port in ports:
            self.assertIn(f"Порт {port} открыт", result.stdout)
        self.assertIn("Открытые порты по порядку:", result.stdout)
        self.assertIn("Сканирование завершено", result.stdout)
        first = result.stdout.index(f"Порт {ports[0]} открыт")
        second = result.stdout.index(f"Порт {ports[-1]} открыт")
        self.assertLess(first, second)

    def test_cli_reports_invalid_host(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-X",
                "utf8",
                str(SCANNER_SCRIPT),
                "--host",
                "invalid.invalid.invalid",
                "--ports",
                "80",
                "--no-progress",
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Не удалось разрешить хост", result.stderr)


if __name__ == "__main__":
    unittest.main()
