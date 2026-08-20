# Запускать из корня репо: PYTHONPATH=. python tests/test_streaming.py
# (get_config() читает config.yaml из CWD)
import asyncio

from proxy.client_handler import ProxyServer, UpstreamAborted
from proxy.config import get_config
from proxy.upstream_pool import Pool

srv = ProxyServer(get_config())

BODY = 200_000
REQ = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"
NO_BODY: dict[str, str] = {}          # заголовки запроса без тела


def head(n: int) -> bytes:
    return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % n


def post(n: int) -> tuple[bytes, dict[str, str]]:
    """Заголовки запроса с телом длиной n."""
    return (b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % n,
            {"content-length": str(n)})


def client(body: bytes = b"", eof: bool = True) -> asyncio.StreamReader:
    """Клиентский поток с готовым телом — заменяет реальное соединение."""
    reader = asyncio.StreamReader()
    if body:
        reader.feed_data(body)
    if eof:
        reader.feed_eof()
    return reader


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
    task = asyncio.create_task(srv._send_via_pool(pool, REQ, NO_BODY, client(), write))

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


async def test_streams_request_before_client_finishes():
    """Зеркало предыдущего, для запроса: апстрим видит начало тела ДО того, как
    клиент дослал остаток. На буферизующем коде апстрим не получал ничего."""
    got = asyncio.Event()
    received = bytearray()

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        received.extend(await reader.read(1000))          # первый кусок тела
        got.set()
        received.extend(await reader.readexactly(BODY - len(received)))
        writer.write(head(2) + b"ok")
        await writer.drain()

    server, pool = await serve(upstream)
    write, parts = await collector()

    req_head, req_headers = post(BODY)
    creader = client(b"a" * (BODY // 2), eof=False)        # половина, дальше молчим
    task = asyncio.create_task(
        srv._send_via_pool(pool, req_head, req_headers, creader, write)
    )

    assert await wait_until(got.is_set), "тело запроса не пошло апстриму — буферизуется"
    assert not parts, "ответ не мог прийти раньше, чем клиент дослал тело"

    creader.feed_data(b"b" * (BODY // 2))
    creader.feed_eof()
    await asyncio.wait_for(task, timeout=5)
    assert bytes(received) == b"a" * (BODY // 2) + b"b" * (BODY // 2)
    assert b"".join(parts) == head(2) + b"ok"

    server.close()
    await server.wait_closed()


async def test_retry_before_body():
    """Протухшее соединение (закрыто до заголовков) — ретраим, клиент не заметил.
    Работает, пока тело запроса не тронуто: у GET его нет вовсе."""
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
    sent = await asyncio.wait_for(
        srv._send_via_pool(pool, REQ, NO_BODY, client(), write), timeout=5
    )
    assert b"".join(parts) == head(4) + b"body"
    assert sent == len(head(4)) + 4

    server.close()
    await server.wait_closed()


async def test_no_retry_once_request_body_sent():
    """А вот тело запроса уже прочитано из клиента — переиграть нечем.
    Честная ошибка вместо тихого ретрая с полупустым запросом."""
    conns = 0

    async def upstream(reader, writer):
        nonlocal conns
        conns += 1
        await reader.readuntil(b"\r\n\r\n")
        await reader.readexactly(10)
        writer.close()                         # умер, приняв часть тела

    server, pool = await serve(upstream)
    write, parts = await collector()
    req_head, req_headers = post(10)
    try:
        await asyncio.wait_for(
            srv._send_via_pool(pool, req_head, req_headers, client(b"x" * 10), write),
            timeout=5,
        )
    except UpstreamAborted:
        pass
    else:
        raise AssertionError("ожидали UpstreamAborted")
    assert conns == 1, "ретрая быть не должно: тело запроса уже отдано"
    assert not parts, "клиенту ничего не ушло — ответа не было"

    server.close()
    await server.wait_closed()


async def test_stale_pooled_conn_not_reused():
    """Апстрим сам закрыл простоявшее соединение (у uvicorn keep-alive 5s).
    Из пула его брать нельзя: writer.is_closing() про FIN не знает, а тело
    запроса стримится — ретраить на новом соединении будет уже нечем."""

    async def upstream(reader, writer):
        req = await reader.readuntil(b"\r\n\r\n")
        if b"content-length: 4" in req.lower():
            await reader.readexactly(4)         # дочитываем тело, чтобы не рвать запись
        writer.write(head(4) + b"body")
        await writer.drain()
        writer.close()                          # keep-alive со стороны апстрима истёк

    server, pool = await serve(upstream)
    write, parts = await collector()

    # 1) обычный запрос — соединение вернётся в пул как переиспользуемое
    await asyncio.wait_for(
        srv._send_via_pool(pool, REQ, NO_BODY, client(), write), timeout=5
    )
    assert pool._idle, "соединение не попало в пул"
    assert await wait_until(lambda: pool._idle[0][0].at_eof()), "апстрим не закрыл idle"

    # 2) запрос С ТЕЛОМ поверх протухшего слота — должен уйти в новое соединение
    write2, parts2 = await collector()
    req_head, req_headers = post(4)
    await asyncio.wait_for(
        srv._send_via_pool(pool, req_head, req_headers, client(b"data"), write2), timeout=5
    )
    assert b"".join(parts2) == head(4) + b"body"

    server.close()
    await server.wait_closed()


async def test_failover_to_next_upstream():
    """Мёртвый апстрим отваливается ещё на connect — до чтения тела клиента,
    поэтому forward спокойно уходит на следующий."""

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(head(4) + b"body")
        await writer.drain()

    server, live = await serve(upstream)
    dead = Pool("127.0.0.1", 1, max_conns=4)   # порт 1 никто не слушает
    pools = iter([dead, live])
    orig, srv._pools.next_pool = srv._pools.next_pool, lambda: next(pools)
    try:
        write, parts = await collector()
        await asyncio.wait_for(
            srv.forward(REQ, NO_BODY, client(), write), timeout=5
        )
        assert b"".join(parts) == head(4) + b"body"
    finally:
        srv._pools.next_pool = orig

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
        await asyncio.wait_for(
            srv._send_via_pool(pool, REQ, NO_BODY, client(), write), timeout=5
        )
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
    sent = await asyncio.wait_for(
        srv._send_via_pool(pool, REQ, NO_BODY, client(), write), timeout=5
    )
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
    await asyncio.wait_for(
        srv._send_via_pool(pool, REQ, NO_BODY, client(), write), timeout=5
    )
    assert b"".join(parts) == head(4) + b"body"

    server.close()
    await server.wait_closed()


async def test_client_abort_does_not_retry_upstreams():
    """Клиент оборвал загрузку на середине — апстримы тут ни при чём, перебирать
    их бессмысленно (и накладно: соединение на каждый)."""
    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")

    server, pool = await serve(upstream)

    tried = 0

    def counting_next_pool():          # считаем обходы forward, а не accept'ы:
        nonlocal tried                 # у апстрима они асинхронны и гоняются
        tried += 1
        return pool

    orig, srv._pools.next_pool = srv._pools.next_pool, counting_next_pool
    try:
        write, parts = await collector()
        req_head, req_headers = post(4)
        try:
            # обещали 4 байта тела, прислали 2 и закрылись
            await asyncio.wait_for(
                srv.forward(req_head, req_headers, client(b"xx"), write), timeout=5
            )
        except UpstreamAborted:
            pass
        else:
            raise AssertionError("ожидали UpstreamAborted")
    finally:
        srv._pools.next_pool = orig

    assert tried == 1, f"клиент оборвался, а forward перебрал {tried} апстрима"
    assert not parts, "клиенту ничего не ушло"

    server.close()
    await server.wait_closed()


async def test_expect_100_continue():
    """Клиент с Expect: 100-continue не пришлёт тело, пока не разрешим. Раньше
    100 отдавал апстрим (запрос буферизовался целиком), теперь тело надо читать
    сразу — без своего 100 получается взаимная блокировка до total_ms."""

    async def upstream(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        await reader.readexactly(4)
        writer.write(head(4) + b"body")
        await writer.drain()

    up, pool = await serve(upstream)
    orig, srv._pools.next_pool = srv._pools.next_pool, lambda: pool
    proxy = await asyncio.start_server(srv.handle_client, "127.0.0.1", 0)
    port = proxy.sockets[0].getsockname()[1]
    try:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n"
                b"Expect: 100-continue\r\n\r\n")
        await w.drain()

        # тело НЕ шлём, пока не увидим 100 — ровно как настоящий клиент
        cont = await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), timeout=2)
        assert cont.startswith(b"HTTP/1.1 100 "), cont

        w.write(b"data")
        await w.drain()
        resp = await asyncio.wait_for(r.readexactly(len(head(4)) + 4), timeout=2)
        assert resp == head(4) + b"body", resp
        w.close()
    finally:
        srv._pools.next_pool = orig
        proxy.close()
        await proxy.wait_closed()

    up.close()
    await up.wait_closed()


async def main():
    await test_streams_before_upstream_finishes()
    await test_streams_request_before_client_finishes()
    await test_retry_before_body()
    await test_no_retry_once_request_body_sent()
    await test_stale_pooled_conn_not_reused()
    await test_failover_to_next_upstream()
    await test_abort_mid_body()
    await test_chunked_forwarded_raw()
    await test_skips_100_continue()
    await test_client_abort_does_not_retry_upstreams()
    await test_expect_100_continue()
    print("ok")


if __name__ == "__main__":
    asyncio.run(main())
