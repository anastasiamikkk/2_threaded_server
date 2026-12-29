#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Многопоточный сканер TCP-портов (дополнительное задание).

Программа запрашивает имя хоста или IP-адрес, параллельно проверяет порты
диапазона (по умолчанию 1–65535) в пуле потоков, показывает прогресс-бар в
командной строке и выводит открытые порты в порядке возрастания номеров.
"""

from __future__ import annotations

import argparse
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# Значения по умолчанию.
DEFAULT_HOST = "127.0.0.1"
DEFAULT_TIMEOUT = 0.2
DEFAULT_WORKERS = 500
MIN_PORT = 1
MAX_PORT = 65535

# Ширина прогресс-бара в символах.
PROGRESS_WIDTH = 40


def parse_port_range(value: str) -> tuple[int, int]:
    """Разобрать диапазон портов вида «N» или «A-B» и проверить границы."""
    text = value.strip()
    if not text:
        raise ValueError("диапазон портов не может быть пустым")
    if "-" in text:
        parts = text.split("-")
        if len(parts) != 2:
            raise ValueError(f"некорректный диапазон портов: {value!r}")
        start_text, end_text = parts[0].strip(), parts[1].strip()
    else:
        start_text = end_text = text

    try:
        start_port = int(start_text)
        end_port = int(end_text)
    except ValueError as error:
        raise ValueError(f"некорректный диапазон портов: {value!r}") from error

    if not (MIN_PORT <= start_port <= MAX_PORT and MIN_PORT <= end_port <= MAX_PORT):
        raise ValueError(f"порты должны быть в диапазоне {MIN_PORT}–{MAX_PORT}")
    if start_port > end_port:
        raise ValueError(f"начало диапазона больше конца: {value!r}")
    return start_port, end_port


def scan_port(host: str, port: int, timeout: float) -> bool:
    """Проверить один TCP-порт: True, если удалось установить соединение."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        return True
    except OSError:
        # Соединение отклонено, превышен тайм-аут или узел недоступен —
        # в любом случае порт считается закрытым/недоступным.
        return False
    finally:
        sock.close()


class ProgressBar:
    """Простой текстовый прогресс-бар для командной строки."""

    def __init__(self, total: int, width: int = PROGRESS_WIDTH, stream=None, enabled: bool = True) -> None:
        self.total = max(1, total)
        self.width = max(1, width)
        self.stream = stream if stream is not None else sys.stdout
        self.enabled = enabled
        self._finished = False

    def update(self, done: int, open_count: int = 0) -> None:
        """Перерисовать прогресс-бар для числа обработанных портов done."""
        if not self.enabled:
            return
        done = min(max(done, 0), self.total)
        ratio = done / self.total
        filled = int(round(self.width * ratio))
        bar = "#" * filled + "-" * (self.width - filled)
        self.stream.write(
            f"\r[{bar}] {ratio * 100:5.1f}% ({done}/{self.total}), открыто: {open_count}"
        )
        self.stream.flush()

    def finish(self, open_count: int = 0) -> None:
        """Показать итоговое состояние 100% и перейти на новую строку."""
        if not self.enabled or self._finished:
            return
        self._finished = True
        self.update(self.total, open_count)
        self.stream.write("\n")
        self.stream.flush()


def scan_ports(
    host: str,
    start_port: int,
    end_port: int,
    timeout: float = DEFAULT_TIMEOUT,
    workers: int = DEFAULT_WORKERS,
    progress: ProgressBar | None = None,
) -> list[int]:
    """Параллельно просканировать диапазон портов и вернуть открытые по порядку.

    Результаты собираются в список и сортируются после завершения сканирования,
    поэтому порядок вывода не зависит от того, в каком потоке порт ответил
    раньше.
    """
    if start_port > end_port:
        raise ValueError("start_port не может быть больше end_port")
    if workers < 1:
        raise ValueError("число потоков должно быть не меньше 1")

    total = end_port - start_port + 1
    if progress is None:
        progress = ProgressBar(total, enabled=False)

    open_ports: list[int] = []
    done = 0
    last_percent = -1

    # ThreadPoolExecutor создаёт не более workers потоков и переиспользует их.
    # Каждая задача проверяет ровно один порт независимо от остальных.
    with ThreadPoolExecutor(max_workers=min(workers, total), thread_name_prefix="scanner") as executor:
        futures = {
            executor.submit(scan_port, host, port, timeout): port
            for port in range(start_port, end_port + 1)
        }
        try:
            for future in as_completed(futures):
                port = futures[future]
                done += 1
                try:
                    if future.result():
                        open_ports.append(port)
                except Exception:
                    # Ошибка в отдельной задаче не должна прерывать сканирование.
                    pass
                percent = done * 100 // total
                # Перерисовываем бар не чаще одного раза на 1% прогресса.
                if percent != last_percent:
                    progress.update(done, len(open_ports))
                    last_percent = percent
        except KeyboardInterrupt:
            # При прерывании отменяем ещё не начатые задачи.
            for future in futures:
                future.cancel()
            progress.finish(len(open_ports))
            raise

    progress.finish(len(open_ports))
    # Сортировка гарантирует вывод открытых портов по возрастанию.
    return sorted(open_ports)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Разобрать аргументы командной строки сканера."""
    parser = argparse.ArgumentParser(description="Многопоточный сканер TCP-портов.")
    parser.add_argument("--host", default=None, help="имя хоста или IP-адрес; если не задано, запрашивается у пользователя")
    parser.add_argument(
        "--ports",
        default=f"{MIN_PORT}-{MAX_PORT}",
        help=f"диапазон портов вида A-B (по умолчанию {MIN_PORT}-{MAX_PORT})",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"тайм-аут одного подключения в секундах (по умолчанию {DEFAULT_TIMEOUT:g})",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"количество потоков сканирования (по умолчанию {DEFAULT_WORKERS})",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="не показывать прогресс-бар (он также отключается при перенаправленном выводе)",
    )
    return parser.parse_args(argv)


def ask_host() -> str:
    """Запросить у пользователя хост с безопасным значением по умолчанию."""
    try:
        answer = input(f"Введите имя хоста или IP-адрес [{DEFAULT_HOST}]: ").strip()
    except EOFError:
        answer = ""
    return answer or DEFAULT_HOST


def main(argv: list[str] | None = None) -> int:
    """Точка входа: получить хост, просканировать порты и вывести результат."""
    args = parse_args(argv)

    host = args.host if args.host else ask_host()
    try:
        start_port, end_port = parse_port_range(args.ports)
    except ValueError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 2
    if args.workers < 1:
        print("Ошибка: число потоков --workers должно быть не меньше 1", file=sys.stderr)
        return 2
    if args.timeout <= 0:
        print("Ошибка: тайм-аут --timeout должен быть больше 0", file=sys.stderr)
        return 2

    # Разрешаем имя хоста один раз, чтобы сразу сообщить о некорректном адресе.
    try:
        ip_address = socket.gethostbyname(host)
    except OSError as error:
        print(f"Не удалось разрешить хост {host!r}: {error}", file=sys.stderr)
        return 2

    total = end_port - start_port + 1
    worker_count = min(args.workers, total)
    print(
        f"Сканирование {host} ({ip_address}): порты {start_port}-{end_port} ({total} шт.), "
        f"потоков: {worker_count}, тайм-аут: {args.timeout:g} с",
        flush=True,
    )

    # Прогресс-бар показываем только в интерактивном терминале и без --no-progress,
    # чтобы не засорять перенаправленный вывод символами \r.
    progress_enabled = not args.no_progress and sys.stdout.isatty()
    progress = ProgressBar(total, enabled=progress_enabled)

    started = time.perf_counter()
    try:
        open_ports = scan_ports(
            ip_address,
            start_port,
            end_port,
            timeout=args.timeout,
            workers=args.workers,
            progress=progress,
        )
    except KeyboardInterrupt:
        print("\nСканирование прервано пользователем.", file=sys.stderr)
        return 130
    elapsed = time.perf_counter() - started

    if open_ports:
        # Выводим открытые порты строго по возрастанию номеров.
        for port in open_ports:
            print(f"Порт {port} открыт")
        print("Открытые порты по порядку: " + ", ".join(str(port) for port in open_ports))
    else:
        print("Открытых портов не найдено.")

    print(
        f"Сканирование завершено за {elapsed:.2f} с; проверено портов: {total}, "
        f"открыто: {len(open_ports)}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
