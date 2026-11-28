"""MTProto-over-HTTP transport for networks that only pass HTTP.

On this box raw TCP to Telegram's DCs is answered by an HTTP proxy, so the
normal TCP transports fail ("IncompleteReadError ... 1347703872 expected
bytes" = the bytes "HTTP"). Telegram officially supports MTProto over plain
HTTP POST /api (port 80); payloads are still MTProto-encrypted end to end.

Each encrypted packet is sent as its own short HTTP request on its own TCP
connection (no pipelining), so a request the server holds open (long-poll /
ack-only) never blocks the others. `http_long_poll` keeps one http_wait
request open so RPC results and updates are delivered promptly.
"""
import asyncio
import logging

from telethon.network.connection.connection import Connection, PacketCodec

_log = logging.getLogger("jobwatch.transport")


class _NoCodec(PacketCodec):
    tag = None
    obfuscate_tag = None

    def encode_packet(self, data):
        return data

    async def read_packet(self, reader):  # not used
        raise NotImplementedError


class ConnectionHttpPool(Connection):
    packet_codec = _NoCodec
    PORT = 80
    MAX_PARALLEL = 8
    REQUEST_TIMEOUT = 75

    def __init__(self, ip, port, dc_id, **kwargs):
        super().__init__(ip, self.PORT, dc_id, **kwargs)
        self.outstanding = 0
        self._tasks: set[asyncio.Task] = set()
        self._sem = asyncio.Semaphore(self.MAX_PARALLEL)

    async def connect(self, timeout=None, ssl=None):
        # Probe TCP reachability so connection errors surface here.
        r, w = await asyncio.wait_for(asyncio.open_connection(self._ip, self._port), timeout or 10)
        w.close()
        self._codec = self.packet_codec(self)
        self._connected = True
        loop = asyncio.get_running_loop()
        self._send_task = loop.create_task(self._send_loop())
        self._recv_task = loop.create_task(asyncio.Event().wait())  # placeholder

    async def _send_loop(self):
        try:
            while self._connected:
                data = await self._send_queue.get()
                t = asyncio.get_running_loop().create_task(self._post(data))
                self._tasks.add(t)
                t.add_done_callback(self._tasks.discard)
        except asyncio.CancelledError:
            pass

    async def _post(self, data: bytes):
        self.outstanding += 1
        writer = None
        try:
            async with self._sem:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self._ip, self._port), 15)
                writer.write(('POST /api HTTP/1.1\r\nHost: {}:{}\r\n'
                              'Content-Type: application/x-www-form-urlencoded\r\n'
                              'Connection: close\r\nContent-Length: {}\r\n\r\n'
                              .format(self._ip, self._port, len(data))).encode('ascii') + data)
                await writer.drain()
                body = await asyncio.wait_for(self._read_response(reader), self.REQUEST_TIMEOUT)
            if body:
                await self._recv_queue.put((body, None))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if self._connected:
                _log.warning("HTTP transport error: %r", e)
                await self._recv_queue.put((None, ConnectionError(f"HTTP transport: {e!r}")))
        finally:
            self.outstanding = max(0, self.outstanding - 1)
            if writer:
                writer.close()

    @staticmethod
    async def _read_response(reader) -> bytes:
        status = await reader.readline()
        parts = status.split(b' ', 2)
        code = parts[1] if len(parts) > 1 else b'?'
        length = None
        while True:
            line = await reader.readline()
            if not line.endswith(b'\n'):
                raise asyncio.IncompleteReadError(line, None)
            if line in (b'\r\n', b'\n'):
                break
            name, _, value = line.partition(b':')
            if name.strip().lower() == b'content-length':
                length = int(value.strip())
        body = await (reader.readexactly(length) if length is not None else reader.read())
        if code != b'200':
            raise ConnectionError(f"HTTP {code.decode(errors='replace')}")
        return body

    async def disconnect(self):
        if not self._connected:
            return
        self._connected = False
        for t in list(self._tasks) + [self._send_task, self._recv_task]:
            if t:
                t.cancel()
        self._tasks.clear()

    def __str__(self):
        return f"{self._ip}:{self._port}/HttpPool"


async def http_long_poll(client, max_wait_ms: int = 25000, tick: float = 0.1):
    """Keep one MTProto http_wait request open whenever nothing else is in
    flight. Start as a task before client.connect(); cancel on shutdown."""
    from telethon.network.requeststate import RequestState
    from telethon.tl.types import HttpWait
    while True:
        await asyncio.sleep(tick)
        sender = getattr(client, "_sender", None)
        conn = getattr(sender, "_connection", None) if sender else None
        if (not isinstance(conn, ConnectionHttpPool) or not conn._connected
                or not getattr(sender, "_user_connected", False) or sender._reconnecting
                or not sender.auth_key):
            continue
        if conn.outstanding == 0 and not sender._send_queue._deque:
            sender._send_queue.append(RequestState(HttpWait(max_delay=0, wait_after=0,
                                                            max_wait=max_wait_ms)))
            await asyncio.sleep(0.5)
