# Запускать из корня репо: PYTHONPATH=. python tests/test_streaming.py
# (импорт proxy.config читает config.yaml из CWD)
import asyncio

from proxy.client_handler import UpstreamAborted, _send_via_pool
from proxy.upstream_pool import Pool

BODY = 200_000
REQ = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"


def head(n: int) -> bytes:
    return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % n


async def serve(handler):
    """Поднять фейковый апстрим на свободном порту, вернуть (server, pool)."""
    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, Pool("127.0.0.1", port, max_conns=4)


async def collector():
    """write-callback + список того, что уже отдано клиенту."""
    parts = []

    async def write(part: bytes) -> None:
        parts.append(part)

    return write, parts


async def wait_until(cond, timeout=2.0):
    for _ in range(int(timeout / 0.01)):
        if cond():
            return True
        await asyncio.sleep(0.01)
    return False


async def test_streams_before_upstream_finishes():
    """Главная проверка: клиент получает байты ДО того, как апстрим дослал тело.
    На старом коде (буферизация целиком) список пуст до самого конца."""
    gate = asyncio.Event()

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(head(BODY))
        writer.write(b"a" * (BODY // 2))
        await writer.drain()
        await gate.wait()                      # апстрим намеренно застрял
        writer.write(b"b" * (BODY // 2))
        await writer.drain()

    server, pool = await serve(upstream)
    write, parts = await collector()
    task = asyncio.create_task(_send_via_pool(pool, REQ, write))

    # ключевое: клиенту ушли байты ТЕЛА, а апстрим ещё не дописал ответ
    got_body = lambda: sum(map(len, parts)) > len(head(BODY))
    assert await wait_until(got_body), "тело не пошло клиенту — оно буферизуется целиком"
    assert not gate.is_set()
    assert sum(map(len, parts)) < len(head(BODY)) + BODY

    gate.set()
    sent = await asyncio.wait_for(task, timeout=5)
    assert sent == len(head(BODY)) + BODY, sent
    assert b"".join(parts) == head(BODY) + b"a" * (BODY // 2) + b"b" * (BODY // 2)
    assert pool._idle, "keep-alive соединение не вернулось в пул"

    server.close()
    await server.wait_closed()


async def test_retry_before_headers():
    """Протухшее соединение (закрыто до заголовков) — ретраим, клиент не заметил."""
    conns = 0

    async def upstream(reader, writer):
        nonlocal conns
        conns += 1
        if conns == 1:
            writer.close()                     # имитируем idle-соединение
            return
        await reader.readuntil(b"\r\n\r\n")
        writer.write(head(4) + b"body")
        await writer.drain()

    server, pool = await serve(upstream)
    write, parts = await collector()
    sent = await asyncio.wait_for(_send_via_pool(pool, REQ, write), timeout=5)
    assert b"".join(parts) == head(4) + b"body"
    assert sent == len(head(4)) + 4

    server.close()
    await server.wait_closed()


async def test_abort_mid_body():
    """Апстрим умер посреди тела — ретрай уже невозможен, ошибка честная."""

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(head(BODY) + b"a" * 1000)  # обещали BODY, отдали 1000
        await writer.drain()
        writer.close()

    server, pool = await serve(upstream)
    write, parts = await collector()
    try:
        await asyncio.wait_for(_send_via_pool(pool, REQ, write), timeout=5)
    except UpstreamAborted:
        pass
    else:
        raise AssertionError("ожидали UpstreamAborted")
    assert parts, "заголовки клиенту уже ушли — потому и нельзя ретраить"

    server.close()
    await server.wait_closed()


async def test_chunked_forwarded_raw():
    """Chunked-тело форвардим сырым, включая чанк больше CHUNK (проверяем дробление)."""
    big = b"z" * 100_000
    body = b"5\r\nhello\r\n" + b"%x\r\n" % len(big) + big + b"\r\n" + b"0\r\n\r\n"
    resp = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + body

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(resp)
        await writer.drain()

    server, pool = await serve(upstream)
    write, parts = await collector()
    sent = await asyncio.wait_for(_send_via_pool(pool, REQ, write), timeout=5)
    assert b"".join(parts) == resp
    assert sent == len(resp)
    assert len(parts) > 3, "большой чанк не раздробили на куски"

    server.close()
    await server.wait_closed()


async def test_skips_100_continue():
    """100 Continue — промежуточный: клиенту он не уходит, ответ читаем следующий."""

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n" + head(4) + b"body")
        await writer.drain()

    server, pool = await serve(upstream)
    write, parts = await collector()
    await asyncio.wait_for(_send_via_pool(pool, REQ, write), timeout=5)
    assert b"".join(parts) == head(4) + b"body"

    server.close()
    await server.wait_closed()


async def main():
    await test_streams_before_upstream_finishes()
    await test_retry_before_headers()
    await test_abort_mid_body()
    await test_chunked_forwarded_raw()
    await test_skips_100_continue()
    print("ok")


if __name__ == "__main__":
    asyncio.run(main())
