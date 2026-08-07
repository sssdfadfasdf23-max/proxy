import asyncio
from typing import Awaitable, Callable

# Фрейминг HTTP-ответа: находим конец ответа по протоколу, а не по закрытию
# сокета. Без этого keep-alive к апстриму невозможен — соединение остаётся
# открытым, и надо точно знать, где кончается ОДИН ответ, чтобы не съесть
# начало следующего.
#
# Тело ответа НЕ буферизуем: льём его в write() кусками. Иначе backpressure
# фиктивен — writer.write() не блокирует, и один drain() в конце тормозить
# уже нечего, источник давно вычитан целиком.

CHUNK = 64 * 1024   # ponytail: совпадает с дефолтным high-water mark транспорта

# Куда переливаем тело. Callable обязан применять backpressure (write + drain).
Writer = Callable[[bytes], Awaitable[None]]


def _parse_headers(head: bytes) -> dict[str, str]:
    # head — статус-строка + заголовки, включая финальный \r\n\r\n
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


async def _read_chunked(reader: asyncio.StreamReader) -> bytes:
    # Тот же разбор, но с накоплением — для запроса, который мы буферизуем.
    raw = bytearray()

    async def collect(part: bytes) -> None:
        raw.extend(part)

    await _stream_chunked(reader, collect)
    return bytes(raw)


async def read_request(reader: asyncio.StreamReader) -> bytes:
    """Прочитать ровно один HTTP-запрос из клиентского потока.

    Зеркало read_head/stream_body: границы сообщения определяет протокол, а не
    размер буфера. Иначе запрос >1024 байт режется на куски, а два склеенных
    запроса уходят апстриму одной записью и второй ответ отравляет пул.
    Кидает IncompleteReadError, если клиент закрыл соединение.

    ponytail: запрос буферизуем целиком (в отличие от ответа) — именно это даёт
    возможность переслать его на другой апстрим при сбое. Так же по умолчанию
    ведёт себя nginx (proxy_request_buffering on). Стримить запрос — только
    если появятся большие загрузки, и ценой отказа от ретраев.
    """
    head = await reader.readuntil(b"\r\n\r\n")
    headers = _parse_headers(head)

    te = headers.get("transfer-encoding", "").lower()
    cl = headers.get("content-length")
    if "chunked" in te:
        body = await _read_chunked(reader)
    elif cl is not None:
        body = await reader.readexactly(int(cl))
    else:
        # GET/HEAD/DELETE без тела — самый частый случай
        body = b""

    return head + body


async def read_head(reader: asyncio.StreamReader) -> tuple[bytes, dict[str, str]]:
    """Статус-строка + заголовки финального ответа. Точка, до которой ретрай ещё
    возможен: клиенту ничего не отправлено, а протухшее idle-соединение
    отваливается именно здесь (апстрим закрыл его → IncompleteReadError сразу).

    1xx-ответы (100 Continue на Expect: 100-continue) промежуточные: тела у них
    нет, за ними идёт настоящий ответ. Проглатываем — запрос мы всё равно
    буферизуем целиком, так что клиенту 100 Continue уже не нужен. Иначе 100 уходит
    клиенту как финальный ответ, а настоящий остаётся в сокете и отравляет пул.
    ponytail: 101 Switching Protocols тоже глотается — апгрейдов (websocket) здесь нет.
    """
    for _ in range(8):   # верхняя граница, чтобы апстрим не смог лить 1xx бесконечно
        head = await reader.readuntil(b"\r\n\r\n")
        if not head.split(b" ", 2)[1].startswith(b"1"):
            return head, _parse_headers(head)
    raise ValueError("too many 1xx responses from upstream")


async def stream_body(reader: asyncio.StreamReader, headers: dict[str, str], write: Writer) -> None:
    """Перелить тело ответа в write() кусками по CHUNK.

    Медленный write() тормозит чтение с апстрима → заполняется TCP receive
    window → апстрим сам притормаживает. Это и есть backpressure.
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


def is_keep_alive(headers: dict[str, str]) -> bool:
    return "close" not in headers.get("connection", "").lower()
