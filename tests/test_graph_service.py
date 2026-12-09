import asyncio

import pytest

from ezmsg.core.graphserver import GraphService


@pytest.mark.asyncio
async def test_a_handshake_cancelled_mid_read_closes_its_connection():
    """Cancelled while waiting for the server's version, open_connection must
    close the socket itself: nothing else holds the writer, and a GraphServer
    stopping later waits for every client connection to close."""
    accepted: asyncio.Future[asyncio.StreamWriter] = (
        asyncio.get_running_loop().create_future()
    )
    peer_closed = asyncio.Event()

    async def silent_server(reader, writer):  # accepts, never sends a version
        accepted.set_result(writer)
        await reader.read()  # returns at EOF, once the client closes
        peer_closed.set()

    server = await asyncio.start_server(silent_server, "127.0.0.1", 0)
    try:
        port = server.sockets[0].getsockname()[1]
        task = asyncio.create_task(GraphService(("127.0.0.1", port)).open_connection())
        await accepted
        task.cancel()
        # Not awaited, as when a caller only cancels its tasks: the task's
        # traceback then keeps a leaked writer, and its socket, alive.
        await asyncio.wait_for(peer_closed.wait(), 2.0)
        assert task.cancelled()
    finally:
        if accepted.done():
            accepted.result().transport.abort()  # don't let a leak hang teardown
        server.close()
        await server.wait_closed()
