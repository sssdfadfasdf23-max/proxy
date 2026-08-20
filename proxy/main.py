import asyncio
import logging
import signal

from proxy.client_handler import ProxyServer
from proxy.config import AppConfig, get_config

logger = logging.getLogger("server")


async def main(config: AppConfig):
    proxy = ProxyServer(config)
    server = await asyncio.start_server(proxy.handle_client, host=config.host, port=config.port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets)
    logger.info("Serving on %s", addrs)

    # SIGINT (Ctrl+C) / SIGTERM (kill, docker stop) → штатная остановка.
    # ponytail: add_signal_handler только для Unix; на Windows нужен иной путь.
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    # start_server уже принимает соединения — просто висим до сигнала.
    await stop.wait()

    logger.info("Shutdown requested: closing listener, draining connections")
    server.close()                                       # больше не принимаем новых
    await proxy.drain(config.timeouts.total_ms / 1000)   # даём in-flight доиграть
    await server.wait_closed()
    logger.info("Stopped.")


if __name__ == "__main__":
    config = get_config()
    logging.basicConfig(
        level=config.logging.level.upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    asyncio.run(main(config))
