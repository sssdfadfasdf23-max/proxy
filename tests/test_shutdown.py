# Запускать из корня репо: PYTHONPATH=. python tests/test_shutdown.py
# (импорт proxy.config читает config.yaml из CWD)
import asyncio

from proxy import client_handler as ch


async def main():
    ch.shutdown.clear()

    # 1) Заголовки запроса уже в буфере → возвращаем их, shutdown не мешает.
    r = asyncio.StreamReader()
    req = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"
    r.feed_data(req)
    head, headers = await ch._next_head(r)
    assert head == req
    assert headers == {"host": "x"}, headers

    # 2) Соединение простаивает + shutdown → None, без зависания.
    idle = asyncio.StreamReader()          # ничего не пришло
    ch.shutdown.set()
    got = await asyncio.wait_for(ch._next_head(idle), timeout=1)
    assert got is None, got

    ch.shutdown.clear()
    print("ok")


if __name__ == "__main__":
    asyncio.run(main())
