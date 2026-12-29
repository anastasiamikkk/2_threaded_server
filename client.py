#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TCP-клиент для многопоточного эхо-сервера.

Клиент подключается к серверу, читает строки со стандартного ввода (или берёт
их из аргументов --message), отправляет каждую строку и проверяет, что сервер
вернул её без изменений. Команда exit (или конец ввода) завершает работу.
"""

from __future__ import annotations

import argparse
import socket
import sys
from datetime import datetime

# Значения по умолчанию для подключения к локальному серверу.
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9090

# Размер порции данных, которую клиент читает за один вызов recv (1 КБ).
CHUNK_SIZE = 1024

# Какую часть длинных данных показывать в служебных сообщениях.
PREVIEW_LIMIT = 80

# Тайм-аут ожидания ответа сервера по умолчанию (секунды).
DEFAULT_TIMEOUT = 5.0

# Команды, завершающие работу клиента.
EXIT_COMMANDS = {"exit", "quit", "выход"}


def log(event: str, message: str) -> None:
    """Вывести служебное сообщение клиента с меткой времени."""
    timestamp = datetime.now().strftime("%H:%M:%S")
    print(f"[{timestamp}] [CLIENT] {event}: {message}", flush=True)


def preview(data: bytes, limit: int = PREVIEW_LIMIT) -> str:
    """Вернуть короткое и безопасное для консоли представление данных."""
    text = data.decode("utf-8", errors="replace")
    text = text.replace("\r", "\\r").replace("\n", "\\n")
    if len(text) > limit:
        text = text[:limit] + "..."
    return repr(text)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Разобрать аргументы командной строки клиента."""
    parser = argparse.ArgumentParser(description="TCP-клиент для многопоточного эхо-сервера.")
    parser.add_argument(
        "--host",
        default=DEFAULT_HOST,
        help=f"адрес сервера (по умолчанию {DEFAULT_HOST})",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"порт сервера (по умолчанию {DEFAULT_PORT})",
    )
    parser.add_argument(
        "--message",
        "-m",
        action="append",
        default=[],
        help="сообщение для отправки; можно указать несколько раз. Если не задано, "
        "строки читаются со стандартного ввода",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"тайм-аут ожидания ответа сервера в секундах (по умолчанию {DEFAULT_TIMEOUT:g})",
    )
    return parser.parse_args(argv)


def iter_stdin_messages():
    """По очереди читать строки со стандартного ввода до EOF или Ctrl+C."""
    interactive = sys.stdin.isatty()
    while True:
        try:
            if interactive:
                # В интерактивном режиме показываем приглашение и читаем строку.
                line = input("Введите сообщение (exit — выход): ")
            else:
                # При перенаправленном вводе приглашение не нужно, чтобы не
                # смешивать его со служебными сообщениями в выводе.
                line = sys.stdin.readline()
        except (EOFError, KeyboardInterrupt):
            break
        if not interactive and line == "":
            # Пустая строка от readline() означает конец файла (EOF).
            break
        yield line.rstrip("\r\n")


def receive_exact(sock: socket.socket, expected_length: int) -> bytes:
    """Принять ровно expected_length байт эха, возможно несколькими порциями."""
    chunks: list[bytes] = []
    received_length = 0
    while received_length < expected_length:
        # Запрашиваем не больше, чем осталось получить: так клиент не заберёт
        # лишние байты, если сервер вернёт несколько сообщений подряд.
        data = sock.recv(min(CHUNK_SIZE, expected_length - received_length))
        if not data:
            raise ConnectionError("сервер закрыл соединение, не вернув сообщение целиком")
        chunks.append(data)
        received_length += len(data)
        log(
            "ПРИЁМ ДАННЫХ ОТ СЕРВЕРА",
            f"получено {len(data)} байт (всего {received_length} из {expected_length}): {preview(data)}",
        )
    return b"".join(chunks)


def send_and_receive(sock: socket.socket, message: str) -> bytes:
    """Отправить одно сообщение серверу и вернуть полученное эхо."""
    payload = message.encode("utf-8")
    sock.sendall(payload)
    log("ОТПРАВКА ДАННЫХ СЕРВЕРУ", f"отправлено {len(payload)} байт: {preview(payload)}")
    return receive_exact(sock, len(payload))


def main(argv: list[str] | None = None) -> int:
    """Точка входа: подключиться к серверу, отправить сообщения и проверить эхо."""
    args = parse_args(argv)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(args.timeout)
    try:
        sock.connect((args.host, args.port))
    except OSError as error:
        log("ОШИБКА", f"не удалось подключиться к {args.host}:{args.port}: {error}")
        sock.close()
        return 1

    try:
        local_host, local_port = sock.getsockname()[:2]
        log(
            "СОЕДИНЕНИЕ С СЕРВЕРОМ",
            f"подключение к {args.host}:{args.port} установлено; локальный адрес {local_host}:{local_port}",
        )
    except OSError:
        log("СОЕДИНЕНИЕ С СЕРВЕРОМ", f"подключение к {args.host}:{args.port} установлено")

    sent_count = 0
    exit_code = 0

    try:
        source = args.message if args.message else iter_stdin_messages()
        for message in source:
            # Команда exit завершает работу клиента, но не отправляется серверу.
            if message.strip().lower() in EXIT_COMMANDS:
                log("КОМАНДА ВЫХОДА", f"получена команда {message!r}, клиент завершает работу")
                break
            if not message:
                log("ПУСТОЕ СООБЩЕНИЕ", "пустая строка не отправляется на сервер")
                continue

            received = send_and_receive(sock, message)
            if received == message.encode("utf-8"):
                print("Эхо получено полностью:", received.decode("utf-8"), flush=True)
                sent_count += 1
            else:
                print(
                    "Внимание: полученные данные отличаются от отправленных:",
                    received.decode("utf-8", errors="replace"),
                    flush=True,
                )
                exit_code = 1
                break
    except KeyboardInterrupt:
        log("ПРЕРЫВАНИЕ РАБОТЫ", "получен Ctrl+C, клиент закрывает соединение")
    except (ConnectionError, OSError) as error:
        log("ОШИБКА ОБМЕНА", f"соединение с сервером прервано: {error}")
        exit_code = 1
    finally:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()
        log(
            "РАЗРЫВ СОЕДИНЕНИЯ С СЕРВЕРОМ",
            f"соединение закрыто; успешно отправлено и подтверждено сообщений: {sent_count}",
        )

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
