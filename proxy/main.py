import asyncio
import logging

from proxy.client_handler import handle_client
from proxy.config import config

logger = logging.getLogger("server")



async def main():
    server = await asyncio.start_server(handle_client, host=config.host, port=config.port)
    addrs = ', '.join(str(sock.getsockname()) for sock in server.sockets)
    logger.info(f'Serving on {addrs}')

    # Keep the server running until explicitly stopped
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    # todo - setup logger according to config
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    asyncio.run(main())
