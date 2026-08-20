import asyncio
from typing import Awaitable, Callable

# Фрейминг HTTP-ответа: находим конец ответа по протоколу, а не по закрытию
# сокета. Без этого keep-alive к апстриму невозможен — соединение остаётся
# открытым, и надо точно знать, где кончается ОДИН ответ, чтобы не съесть
# начало следующего.
#
# Тела НЕ буферизуем — ни запроса, ни ответа: льём в write() кусками. Иначе
# backpressure фиктивен — writer.write() не блокирует, и одному drain() в конце
# тормозить уже нечего, источник давно вычитан целиком.

CHUNK = 64 * 1024   # ponytail: совпадает с дефолтным high-water mark транспорта

# Верхняя граница 1xx-ответов на один запрос, чтобы апстрим не лил их бесконечно.
_MAX_INFORMATIONAL_RESPONSES = 8

# Куда переливаем тело. Callable обязан применять backpressure (write + drain).
Writer = Callable[[bytes], Awaitable[None]]


def _parse_headers(head: bytes) -> dict[str, str]:
    # head — статус-строка + заголовки, включая финальный \r\n\r\n
    # ponytail: дубли заголовков перезаписываются. Клиенту не вредит — сырые
    # байты head форвардятся как есть, словарь нужен только для фрейминга и
    # keep-alive; dict[str, list[str]] — если словарь понадобится для форвардинга.
    result: dict[str, str] = {}
    for line in head.split(b"\r\n")[1:]:   # [0] — статус-строка, пропускаем
        if b":" in line:
            k, _, v = line.partition(b":")
            result[k.strip().lower().decode()] = v.strip().decode()
    return result


async def _stream_exactly(reader: asyncio.StreamReader, n: int, write: Writer) -> None:
    while n:
        part = await reader.readexactly(min(n, CHUNK))
        await write(part)
        n -= len(part)


async def _stream_chunked(reader: asyncio.StreamReader, write: Writer) -> None:
    # Форвардим СЫРЫЕ байты чанков (с размерами и CRLF) как есть, не разжимаем.
    while True:
        size_line = await reader.readuntil(b"\r\n")
        await write(size_line)
        size = int(size_line.strip().split(b";")[0], 16)   # ; — chunk-extension
        if size == 0:
            trailer = await reader.readuntil(b"\r\n")       # пустая строка или трейлеры
            await write(trailer)
            while trailer != b"\r\n":
                trailer = await reader.readuntil(b"\r\n")
                await write(trailer)
            break
        await _stream_exactly(reader, size + 2, write)      # данные + CRLF


async def read_request_head(reader: asyncio.StreamReader) -> tuple[bytes, dict[str, str]]:
    """Стартовая строка + заголовки запроса. Тело следом переливает stream_body().

    Границы сообщения определяет протокол, а не размер буфера: иначе запрос
    >1024 байт режется на куски, а два склеенных запроса уходят апстриму одной
    записью и второй ответ отравляет пул.
    Кидает IncompleteReadError, если клиент закрыл соединение.
    """
    head = await reader.readuntil(b"\r\n\r\n")
    return head, _parse_headers(head)


async def read_head(reader: asyncio.StreamReader) -> tuple[bytes, dict[str, str]]:
    """Статус-строка + заголовки финального ответа. Точка, до которой ретрай ещё
    возможен: клиенту ничего не отправлено, а протухшее idle-соединение
    отваливается именно здесь (апстрим закрыл его → IncompleteReadError сразу).

    1xx-ответы (100 Continue на Expect: 100-continue) промежуточные: тела у них
    нет, за ними идёт настоящий ответ. Проглатываем — свой 100 Continue клиенту
    мы уже отправили сами (см. handle_client), второй ему не нужен. Иначе 100
    уходит клиенту как финальный ответ, а настоящий остаётся в сокете и
    отравляет пул.
    ponytail: 101 Switching Protocols тоже глотается — апгрейдов (websocket) здесь нет.
    """
    for _ in range(_MAX_INFORMATIONAL_RESPONSES):
        head = await reader.readuntil(b"\r\n\r\n")
        if not head.split(b" ", 2)[1].startswith(b"1"):
            return head, _parse_headers(head)
    raise ValueError("too many 1xx responses from upstream")


async def stream_body(reader: asyncio.StreamReader, headers: dict[str, str], write: Writer) -> None:
    """Перелить тело сообщения в write() кусками по CHUNK.

    Годится в обе стороны: клиент→апстрим (тело запроса) и апстрим→клиент
    (тело ответа) — фрейминг у них общий.

    Медленный write() тормозит чтение из источника → заполняется TCP receive
    window → отправитель сам притормаживает. Это и есть backpressure.
    """
    te = headers.get("transfer-encoding", "").lower()
    cl = headers.get("content-length")
    if "chunked" in te:
        await _stream_chunked(reader, write)
    elif cl is not None:
        await _stream_exactly(reader, int(cl), write)
    # Нет ни Content-Length, ни chunked: 204/304/HEAD — тела нет.
    # ponytail: ответ-до-закрытия (HTTP/1.0-стиль) не фреймится — uvicorn
    # всегда шлёт Content-Length, поэтому сюда для реального тела не попадаем.


def is_keep_alive(head: bytes, headers: dict[str, str]) -> bool:
    conn = headers.get("connection", "").lower()
    if head.startswith(b"HTTP/1.0"):   # для 1.0 умолчание — close, а не keep-alive
        return "keep-alive" in conn
    return "close" not in conn
