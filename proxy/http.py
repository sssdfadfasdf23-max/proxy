import asyncio

# Фрейминг HTTP-ответа: находим конец ответа по протоколу, а не по закрытию
# сокета. Без этого keep-alive к апстриму невозможен — соединение остаётся
# открытым, и надо точно знать, где кончается ОДИН ответ, чтобы не съесть
# начало следующего.


def _parse_headers(head: bytes) -> dict[str, str]:
    # head — статус-строка + заголовки, включая финальный \r\n\r\n
    result: dict[str, str] = {}
    for line in head.split(b"\r\n")[1:]:   # [0] — статус-строка, пропускаем
        if b":" in line:
            k, _, v = line.partition(b":")
            result[k.strip().lower().decode()] = v.strip().decode()
    return result


async def _read_chunked(reader: asyncio.StreamReader) -> bytes:
    # Возвращаем СЫРЫЕ байты чанков (с размерами и CRLF) — форвардим клиенту как
    # есть, не разжимаем.
    raw = bytearray()
    while True:
        size_line = await reader.readuntil(b"\r\n")
        raw += size_line
        size = int(size_line.strip().split(b";")[0], 16)   # ; — chunk-extension
        if size == 0:
            trailer = await reader.readuntil(b"\r\n")       # пустая строка или трейлеры
            raw += trailer
            while trailer != b"\r\n":
                trailer = await reader.readuntil(b"\r\n")
                raw += trailer
            break
        raw += await reader.readexactly(size + 2)           # данные + CRLF
    return bytes(raw)


async def read_request(reader: asyncio.StreamReader) -> bytes:
    """Прочитать ровно один HTTP-запрос из клиентского потока.

    Зеркало read_response: границы сообщения определяет протокол, а не размер
    буфера. Иначе запрос >1024 байт режется на куски, а два склеенных запроса
    уходят апстриму одной записью и второй ответ отравляет пул.
    Кидает IncompleteReadError, если клиент закрыл соединение.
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


async def read_response(reader: asyncio.StreamReader) -> tuple[bytes, bool]:
    """Прочитать ровно один HTTP-ответ. Вернуть (сырые байты, можно_переиспользовать)."""
    head = await reader.readuntil(b"\r\n\r\n")
    headers = _parse_headers(head)
    print(headers)

    te = headers.get("transfer-encoding", "").lower()
    cl = headers.get("content-length")
    if "chunked" in te:
        body = await _read_chunked(reader)
    elif cl is not None:
        body = await reader.readexactly(int(cl))
    else:
        # Нет ни Content-Length, ни chunked: 204/304/HEAD — тела нет.
        # ponytail: ответ-до-закрытия (HTTP/1.0-стиль) не фреймится — uvicorn
        # всегда шлёт Content-Length, поэтому сюда для реального тела не попадаем.
        body = b""

    keep_alive = "close" not in headers.get("connection", "").lower()
    return head + body, keep_alive