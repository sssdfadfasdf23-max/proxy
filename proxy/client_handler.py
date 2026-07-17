import asyncio
import logging

from proxy.config import config
from proxy.http import read_request, read_response
from proxy.upstream_pool import Pool, next_pool

logger = logging.getLogger("server.client_handler")


# expected idle connection errors
_CONN_ERRORS = (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError)


async def _send_via_pool(pool: Pool, message: bytes) -> bytes:
    """
    Send a message via pool of connections.

    In case when we got an idle-connection, we retry with new one only once.
    (Similar to httpx, requests, nginx)
    """
    last_err = None
    for attempt in range(2):
        reader, writer = await pool.acquire()
        try:
            writer.write(message)
            async with asyncio.timeout(config.timeouts.write_ms / 1000):
                await writer.drain()
            async with asyncio.timeout(config.timeouts.read_ms / 1000):
                resp, keep_alive = await read_response(reader)
        except _CONN_ERRORS as e:
            pool.discard(writer)
            last_err = e
            # try again with new one connection
            continue
        except BaseException:
            pool.discard(writer)
            raise
        else:
            # release in case when everything is alright
            pool.release(reader, writer, reusable=keep_alive)
            return resp

    # return error to the client
    raise last_err


async def forward(message: bytes) -> bytes:
    last_err = None
    upstreams_count = len(config.upstreams)

    for _ in range(upstreams_count):  # no more than upstreams count
        pool = next_pool()
        try:
            resp = await _send_via_pool(pool, message)
            logger.info(f"upstream {pool.host}:{pool.port} -> {len(resp)} bytes")
            return resp
        except _CONN_ERRORS as e:  # upstream is dead, try next one
            last_err = e
            logger.warning(f"upstream {pool.host}:{pool.port} failed: {e}, trying next")

    # in case when all the upstreams are dead
    raise last_err


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    addr = writer.get_extra_info('peername')
    logger.info(f"Client {addr} connected.")

    try:
        while True:
            try:
                # total_ms — бюджет на один цикл запрос→ответ; заодно и
                # idle-таймаут: молчащий клиент (slow-loris) не держит
                # корутину вечно.
                async with asyncio.timeout(config.timeouts.total_ms / 1000):
                    try:
                        data = await read_request(reader)
                    except asyncio.IncompleteReadError as e:
                        if e.partial:
                            logger.warning(f"Client {addr} sent truncated request.")
                        else:
                            logger.debug(f"Client {addr} disconnected peacefully.")
                        break
                    except (asyncio.LimitOverrunError, ValueError):
                        logger.warning(f"Client {addr} sent malformed request.")
                        break

                    logger.info(f"Client {addr} -> read {len(data)} bytes from client.")

                    data = await forward(message=data)
                    logger.info(f"Client {addr} <- got {len(data)} bytes from upstream.")

                    # Send data back to the client
                    writer.write(data)
                    await writer.drain()  # Clear the underlying buffer
                    logger.info(f"Client {addr} -> sent {len(data)} bytes back to client.")
            except TimeoutError:
                logger.warning(f"Client {addr} request cycle timed out.")
                break

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.warning(f"Error handling client {addr}: {e}")
    finally:
        # Gracefully shut down the connection
        writer.close()
        await writer.wait_closed()
        logger.info(f"Client {addr} connection closed.")
