import asyncio
from collections import deque
from itertools import cycle

from proxy.config import UpstreamConfig, get_config

config = get_config()


class Pool:
    """Пул keep-alive соединений к одному апстриму.

    Переиспользуем открытые соединения вместо open+close на каждый запрос —
    иначе под нагрузкой TIME_WAIT выжигает эфемерные порты (EADDRNOTAVAIL).
    Semaphore ограничивает одновременные соединения (max_conns_per_upstream).
    """

    def __init__(self, host: str, port: int, max_conns: int):
        self.host = host
        self.port = port
        self._idle: deque[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = deque()
        self._sem = asyncio.Semaphore(max_conns)

    async def acquire(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        await self._sem.acquire()
        try:
            while self._idle:
                reader, writer = self._idle.popleft()
                # at_eof(), а не только is_closing(): когда апстрим сам закрывает
                # простоявшее соединение (у uvicorn keep-alive 5s), к нам приходит
                # FIN — reader видит EOF, а writer об этом не знает и остаётся
                # "живым". Отдать такое наружу нельзя: тело запроса стримится и
                # переиграть его на новом соединении уже нечем.
                if not writer.is_closing() and not reader.at_eof():
                    return reader, writer
                writer.close()   # протухло — выбрасываем, берём следующее/открываем новое
            async with asyncio.timeout(config.timeouts.connect_ms / 1000):
                return await asyncio.open_connection(self.host, self.port)
        except BaseException:
            self._sem.release()  # слот не удержали (напр. апстрим мёртв) — вернуть
            raise

    def release(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, reusable: bool
    ) -> None:
        if reusable and not writer.is_closing():
            self._idle.append((reader, writer))
        else:
            writer.close()
        self._sem.release()

    def discard(self, writer: asyncio.StreamWriter) -> None:
        # Соединение непригодно (ошибка/протухло) — закрыть и вернуть слот семафора.
        writer.close()
        self._sem.release()


_pools: dict[tuple[str, int], Pool] = {}


def _pool_for(up: UpstreamConfig) -> Pool:
    key = (up.host, up.port)
    if key not in _pools:
        _pools[key] = Pool(up.host, up.port, config.limits.max_conns_per_upstream)
    return _pools[key]


# бесконечный курсор по апстримам; next() атомарен в event loop
_rr = cycle(config.upstreams)


def next_pool() -> Pool:
    return _pool_for(next(_rr))
