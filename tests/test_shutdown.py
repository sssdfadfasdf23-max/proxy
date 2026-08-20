# Запускать из корня репо: PYTHONPATH=. python tests/test_shutdown.py
# (get_config() читает config.yaml из CWD)
import asyncio

from proxy.client_handler import ProxyServer
from proxy.config import get_config


async def main():
    srv = ProxyServer(get_config())

    # 1) Заголовки запроса уже в буфере → возвращаем их, shutdown не мешает.
    r = asyncio.StreamReader()
    req = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"
    r.feed_data(req)
    head, headers = await srv._next_head(r)
    assert head == req
    assert headers == {"host": "x"}, headers

    # 2) Соединение простаивает + shutdown → None, без зависания.
    idle = asyncio.StreamReader()          # ничего не пришло
    srv.shutdown.set()
    got = await asyncio.wait_for(srv._next_head(idle), timeout=1)
    assert got is None, got

    print("ok")


if __name__ == "__main__":
    asyncio.run(main())
