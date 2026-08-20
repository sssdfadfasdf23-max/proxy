import asyncio
import logging

from proxy.config import AppConfig
from proxy.http import Writer, is_keep_alive, read_head, read_request_head, stream_body
from proxy.upstream_pool import Pool, PoolRegistry

logger = logging.getLogger("server.client_handler")


# expected idle connection errors
_CONN_ERRORS = (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError)


class UpstreamAborted(Exception):
    """Точка невозврата пройдена — ретрай невозможен, рвём соединение с клиентом.

    Пройдена, когда необратимо ушёл первый байт: либо тела запроса прочитано из
    клиента (переиграть нечем, в памяти его больше нет), либо ответа отдано
    клиенту (второй ответ поверх первого его сломает).

    Нужен свой класс: сбой посреди тела — это OSError/IncompleteReadError,
    которые входят в _CONN_ERRORS, и без сентинела циклы ретрая их проглотят.
    """


class ProxyServer:
    """Всё состояние сервера в одном месте: конфиг, пулы, лимит клиентов,
    живые обработчики, shutdown. Раньше это были глобали трёх модулей —
    экземпляры независимы (тесты поднимают свои), зависимости явные."""

    def __init__(self, config: AppConfig):
        self._config = config
        self._pools = PoolRegistry(config)
        # Лимит одновременно ОБРАБАТЫВАЕМЫХ клиентов. Соединение к этому моменту
        # уже принято ядром — лишние ждут здесь, а не получают connection refused.
        self._clients = asyncio.Semaphore(config.limits.max_client_conns)
        self._active: set[asyncio.Task] = set()    # живые обработчики клиентов
        self.shutdown = asyncio.Event()            # взводится при остановке сервера

    async def _send_via_pool(
        self,
        pool: Pool,
        head: bytes,
        req_headers: dict[str, str],
        client_reader: asyncio.StreamReader,
        write: Writer,
    ) -> int:
        """Перелить запрос в апстрим и ответ обратно в write(). Обе стороны — потоком.

        In case when we got an idle-connection, we retry with new one only once.
        (Similar to httpx, requests, nginx)

        Ретрай жив ровно до точки невозврата (см. UpstreamAborted). Заголовки
        запроса лежат в памяти, их можно переписать в новое соединение; тело —
        нет, оно читается из клиента ровно один раз. Поэтому запрос без тела
        (GET/HEAD/DELETE — большинство) ретраится как раньше, а запрос с телом
        после первого прочитанного чанка — уже нет.
        """
        timeouts = self._config.timeouts
        last_err = None
        for attempt in range(2):
            reader, writer = await pool.acquire()
            committed = False
            sent = 0

            async def to_upstream(part: bytes) -> None:
                nonlocal committed
                committed = True   # чанк тела вычитан из клиента — replay невозможен
                writer.write(part)
                async with asyncio.timeout(timeouts.write_ms / 1000):
                    await writer.drain()

            async def counting_write(part: bytes) -> None:
                nonlocal sent, committed
                committed = True
                await write(part)
                sent += len(part)

            try:
                writer.write(head)
                async with asyncio.timeout(timeouts.write_ms / 1000):
                    await writer.drain()
                async with asyncio.timeout(timeouts.read_ms / 1000):
                    # тело запроса: читаем кусками у клиента — сразу пишем апстриму
                    try:
                        await stream_body(client_reader, req_headers, to_upstream)
                    except _CONN_ERRORS as e:
                        # Оборвался клиент, а не апстрим (либо тело уже частично
                        # ушло — committed). В обоих случаях перебирать апстримы
                        # бессмысленно: слать туда нечего.
                        raise UpstreamAborted(f"request body not delivered: {e}") from e

                    resp_head, headers = await read_head(reader)
                    await counting_write(resp_head)
                    await stream_body(reader, headers, counting_write)
            except _CONN_ERRORS as e:
                pool.discard(writer)
                if committed:
                    raise UpstreamAborted(f"failed after {sent} bytes sent to client") from e
                last_err = e
                # try again with new one connection
                continue
            except BaseException:
                # Именно BaseException: CancelledError (таймаут/shutdown) тоже оставляет
                # соединение в неопределённом состоянии — возвращать его в пул нельзя.
                pool.discard(writer)
                raise
            else:
                # release только после того, как тело вычитано ПОЛНОСТЬЮ — иначе
                # соединение вернётся в пул с хвостом и отравит следующий запрос
                pool.release(reader, writer, reusable=is_keep_alive(resp_head, headers))
                return sent

        # return error to the client
        raise last_err

    async def forward(
        self,
        head: bytes,
        req_headers: dict[str, str],
        client_reader: asyncio.StreamReader,
        write: Writer,
    ) -> int:
        last_err = None

        for _ in range(len(self._config.upstreams)):  # no more than upstreams count
            pool = self._pools.next_pool()
            try:
                # UpstreamAborted не наследует OSError → пролетает мимо except ниже
                sent = await self._send_via_pool(pool, head, req_headers, client_reader, write)
                logger.info("upstream %s:%s -> %s bytes", pool.host, pool.port, sent)
                return sent
            except _CONN_ERRORS as e:  # upstream is dead, try next one
                last_err = e
                logger.warning("upstream %s:%s failed: %s, trying next", pool.host, pool.port, e)

        # in case when all the upstreams are dead
        # last_err не None: конфиг гарантирует непустой upstreams → цикл выполнился
        raise last_err

    # --- graceful shutdown ---------------------------------------------------

    async def drain(self, grace: float) -> None:
        """Дать текущим соединениям завершить in-flight запрос, потом отменить
        не уложившихся. Вызывается после server.close(), когда новых клиентов уже
        нет: keep-alive циклы выходят сами, как только соединение простаивает."""
        self.shutdown.set()
        if not self._active:
            return
        _, pending = await asyncio.wait(self._active, timeout=grace)
        for task in pending:              # не успели за grace — рубим
            task.cancel()
        if pending:
            logger.warning("force-cancelled %d connection(s) after %ss", len(pending), grace)

    async def _next_head(self, reader: asyncio.StreamReader) -> tuple[bytes, dict[str, str]] | None:
        """Заголовки следующего запроса — или None, если объявлен shutdown и
        соединение простаивает. Гонка read vs shutdown: уже пришедший запрос
        дочитываем и возвращаем, но НЕ ждём новый — так простаивающий keep-alive
        закрывается сразу, а не висит до total_ms."""
        read = asyncio.ensure_future(read_request_head(reader))
        stop = asyncio.ensure_future(self.shutdown.wait())
        try:
            done, _ = await asyncio.wait({read, stop}, return_when=asyncio.FIRST_COMPLETED)
            return read.result() if read in done else None
        finally:
            stop.cancel()
            read.cancel()

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._active.add(asyncio.current_task())
        addr = writer.get_extra_info("peername")
        logger.info("Client %s connected.", addr)

        async def to_client(part: bytes) -> None:
            writer.write(part)
            async with asyncio.timeout(self._config.timeouts.write_ms / 1000):
                await writer.drain()   # ← вот здесь и живёт backpressure

        try:
            async with self._clients:
                while True:
                    try:
                        # total_ms — бюджет на один цикл запрос→ответ; заодно и
                        # idle-таймаут: молчащий клиент (slow-loris) не держит
                        # корутину вечно.
                        async with asyncio.timeout(self._config.timeouts.total_ms / 1000):
                            try:
                                head = await self._next_head(reader)
                            except asyncio.IncompleteReadError as e:
                                if e.partial:
                                    logger.warning("Client %s sent truncated request.", addr)
                                else:
                                    logger.debug("Client %s disconnected peacefully.", addr)
                                break
                            except (asyncio.LimitOverrunError, ValueError):
                                logger.warning("Client %s sent malformed request.", addr)
                                break

                            if head is None:  # graceful shutdown, соединение простаивало
                                logger.debug("Client %s closed on shutdown.", addr)
                                break

                            start_line = head[0].split(b"\r\n", 1)[0].decode(errors="replace")
                            logger.info("Client %s -> %s", addr, start_line)

                            if head[1].get("expect", "").lower() == "100-continue":
                                # Клиент не пришлёт тело, пока не разрешим. Раньше это
                                # делал апстрим, но теперь тело нужно начать читать СРАЗУ,
                                # иначе взаимная блокировка: клиент ждёт 100, мы ждём тело.
                                # Отвечаем сами, как nginx; свой 100 апстрима read_head
                                # потом проглотит.
                                await to_client(b"HTTP/1.1 100 Continue\r\n\r\n")

                            # Тела в память целиком не попадают ни в одну сторону:
                            # запрос льётся апстриму, ответ — клиенту, по мере чтения.
                            sent = await self.forward(*head, client_reader=reader, write=to_client)
                            logger.info("Client %s -> sent %s bytes back to client.", addr, sent)
                    except UpstreamAborted as e:
                        logger.warning("Client %s aborted mid-stream: %s", addr, e)
                        break
                    except TimeoutError:
                        logger.warning("Client %s request cycle timed out.", addr)
                        break

        except asyncio.CancelledError:
            pass
        except Exception as e:
            # Падение одного клиента не должно ронять event loop и остальные задачи:
            # логируем и закрываем только это соединение.
            logger.warning("Error handling client %s: %s", addr, e)
        finally:
            self._active.discard(asyncio.current_task())
            # Gracefully shut down the connection
            writer.close()
            await writer.wait_closed()
            logger.info("Client %s connection closed.", addr)
