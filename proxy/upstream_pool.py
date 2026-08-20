import asyncio
from collections import deque
from itertools import cycle

from proxy.config import AppConfig


class Pool:
    """Пул keep-alive соединений к одному апстриму.

    Переиспользуем открытые соединения вместо open+close на каждый запрос —
    иначе под нагрузкой TIME_WAIT выжигает эфемерные порты (EADDRNOTAVAIL).
    Semaphore ограничивает одновременные соединения (max_conns_per_upstream).
    """

    def __init__(self, host: str, port: int, max_conns: int, connect_timeout: float = 1.0):
        self.host = host
        self.port = port
        self._idle: deque[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = deque()
        self._sem = asyncio.Semaphore(max_conns)
        self._connect_timeout = connect_timeout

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
            async with asyncio.timeout(self._connect_timeout):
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


class PoolRegistry:
    """Пулы всех апстримов + round-robin между ними.

    Экземпляр вместо прежних модульных глобалей (_pools, _rr): тесты поднимают
    независимые наборы пулов, конфиг приходит явно. next() атомарен в event loop.
    """

    def __init__(self, config: AppConfig):
        self._rr = cycle([
            Pool(
                up.host,
                up.port,
                config.limits.max_conns_per_upstream,
                config.timeouts.connect_ms / 1000,
            )
            for up in config.upstreams
        ])

    def next_pool(self) -> Pool:
        return next(self._rr)
