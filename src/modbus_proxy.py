# -*- coding: utf-8 -*-
#
# This file is part of the modbus-proxy project
#
# Copyright (c) 2020-2021 Tiago Coutinho
# Distributed under the GPLv3 license. See LICENSE for more info.


import asyncio
import pathlib
import signal
import argparse
import warnings
import contextlib
import logging.config
from urllib.parse import urlparse

__version__ = "0.8.0"

CLOSE_TIMEOUT = 2.0
DEFAULT_TIMEOUT = 10


DEFAULT_LOG_CONFIG = {
    "version": 1,
    "formatters": {
        "standard": {"format": "%(asctime)s %(levelname)8s %(name)s: %(message)s"}
    },
    "handlers": {
        "console": {"class": "logging.StreamHandler", "formatter": "standard"}
    },
    "root": {"handlers": ["console"], "level": "INFO"},
}

log = logging.getLogger("modbus-proxy")


def parse_url(url):
    if "://" not in url:
        url = f"tcp://{url}"
    result = urlparse(url)
    if not result.hostname:
        url = result.geturl().replace("://", "://0")
        result = urlparse(url)
    return result


class Connection:
    def __init__(self, name, reader, writer):
        self.name = name
        self.reader = reader
        self.writer = writer
        self.log = log.getChild(name)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, tb):
        await self.close()

    @property
    def opened(self):
        return (
            self.writer is not None
            and not self.writer.is_closing()
            and not self.reader.at_eof()
        )

    async def close(self):
        # Work on the writer captured here: close() also runs from shutdown without the
        # lock, and a retry may have replaced self.writer by the time the wait returns.
        writer = self.writer
        if writer is None:
            return
        self.log.info("closing connection...")
        try:
            writer.close()
            # A stalled peer can keep wait_closed() pending, and
            # with it the caller and the lock it holds. Every wait_closed() on a writer
            # awaits one shared future, so the deadline must not cancel the waiter
            # (asyncio.wait_for would): that would cancel an overlapping close() too.
            closed = asyncio.ensure_future(writer.wait_closed())
            closed.add_done_callback(lambda fut: fut.cancelled() or fut.exception())
            try:
                done, _ = await asyncio.wait({closed}, timeout=CLOSE_TIMEOUT)
            except asyncio.CancelledError:
                self._abort(writer)
                raise
            if not done:
                self.log.info("close timed out, aborting connection")
                self._abort(writer)
            elif closed.cancelled():
                self.log.info("failed to close: cancelled")
            elif closed.exception() is not None:
                self.log.info("failed to close: %r", closed.exception())
            else:
                self.log.info("connection closed")
        except Exception as error:
            self.log.info("failed to close: %r", error)
        finally:
            if self.writer is writer:
                self.reader = None
                self.writer = None

    def _abort(self, writer):
        # Must not raise: in the cancellation path an error here would replace the
        # CancelledError and let the cancelled caller carry on.
        try:
            writer.transport.abort()
        except Exception as error:
            self.log.info("failed to abort: %r", error)

    async def _write(self, data):
        self.log.debug("sending %r", data)
        self.writer.write(data)
        await self.writer.drain()

    async def write(self, data):
        try:
            await self._write(data)
        except Exception as error:
            self.log.error("writting error: %r", error)
            await self.close()
            return False
        return True

    async def _read(self):
        """Read ModBus TCP message"""
        # TODO: Handle Modbus RTU and ASCII
        header = await self.reader.readexactly(6)
        size = int.from_bytes(header[4:], "big")
        if header[2:4] != bytes(2) or not 2 <= size <= 254:
            raise ValueError("invalid Modbus TCP header")
        reply = header + await self.reader.readexactly(size)
        self.log.debug("received %r", reply)
        return reply

    async def read(self):
        try:
            return await self._read()
        except asyncio.IncompleteReadError as error:
            if error.partial:
                self.log.error("reading error: %r", error)
            else:
                self.log.info("client closed connection")
            await self.close()
        except Exception as error:
            self.log.error("reading error: %r", error)
            await self.close()


class Client(Connection):
    def __init__(self, reader, writer):
        peer = writer.get_extra_info("peername")
        super().__init__("Client", reader, writer)
        self.log.info("new client connection from %s", peer)


class ModBus(Connection):
    def __init__(self, config):
        modbus = config["modbus"]
        url = parse_url(modbus["url"])
        bind = parse_url(config["listen"]["bind"])
        super().__init__(f"ModBus({url.hostname}:{url.port})", None, None)
        self.host = bind.hostname
        self.port = 502 if bind.port is None else bind.port
        self.modbus_host = url.hostname
        self.modbus_port = url.port
        self.timeout = modbus.get("timeout")
        if self.timeout is None:
            self.timeout = DEFAULT_TIMEOUT
        self.connection_time = modbus.get("connection_time") or 0
        self.unit_id_remapping = config.get("unit_id_remapping") or {}
        self.request_timeout = modbus.get("request_timeout")
        if self.request_timeout is None:
            self.request_timeout = 4 * self.timeout + 2 * self.connection_time
        self.server = None
        self.clients = {}
        self.stopped = asyncio.Event()
        self.lock = asyncio.Lock()

    @property
    def address(self):
        if self.server is not None:
            return self.server.sockets[0].getsockname()

    async def open(self):
        self.log.info("connecting to modbus...")
        self.reader, self.writer = await asyncio.open_connection(
            self.modbus_host, self.modbus_port
        )
        self.log.info("connected!")

    async def connect(self):
        if not self.opened:
            await self.close()
            await asyncio.wait_for(self.open(), self.timeout)
            if self.connection_time > 0:
                self.log.info("delay after connect: %s", self.connection_time)
                await asyncio.sleep(self.connection_time)

    async def write_read(self, data, attempts=2):
        # The caller's deadline includes time queued behind other clients.
        try:
            return await asyncio.wait_for(
                self._exchange(data, attempts), self.request_timeout
            )
        except asyncio.TimeoutError:
            self.log.warning("request deadline exceeded")

    async def _exchange(self, data, attempts):
        # Losing the reply to a write does not mean the write failed.
        if data[7] not in (1, 2, 3, 4):
            attempts = 1
        async with self.lock:
            try:
                for i in range(attempts):
                    try:
                        await self.connect()
                        return await asyncio.wait_for(
                            self._write_read(data), self.timeout
                        )
                    except Exception as error:
                        self.log.error(
                            "write_read error [%s/%s]: %r", i + 1, attempts, error
                        )
                        await self.close()
            except asyncio.CancelledError:
                # Never reuse a stream with an outstanding reply.
                if self.writer is not None:
                    self._abort(self.writer)
                    self.reader = self.writer = None
                raise

    async def _write_read(self, data):
        await self._write(data)
        reply = await self._read()
        function = data[7]
        if reply[:2] != data[:2] or reply[6] != data[6]:
            raise ValueError("transaction or unit mismatch")
        if reply[7] == (function | 0x80):
            if len(reply) != 9:
                raise ValueError("invalid exception response")
        elif reply[7] != function:
            raise ValueError("function mismatch")
        elif function in (1, 2, 3, 4):
            quantity = int.from_bytes(data[10:12], "big")
            size = (quantity + 7) // 8 if function <= 2 else 2 * quantity
            if len(reply) != 9 + size or reply[8] != size:
                raise ValueError("read length mismatch")
        return reply

    def _transform_request(self, request):
        uid = request[6]
        new_uid = self.unit_id_remapping.get(uid, uid)
        if uid != new_uid:
            request = bytearray(request)
            request[6] = new_uid
            self.log.debug("remapping unit ID %s to %s in request", uid, new_uid)
        return request

    def _accept(self, reader, writer):
        if self.stopped.is_set():
            writer.close()
            return
        task = asyncio.create_task(self.handle_client(reader, writer))
        self.clients[task] = writer
        task.add_done_callback(self._client_done)

    def _client_done(self, task):
        self.clients.pop(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            self.log.error("client handler failed", exc_info=error)

    async def handle_client(self, reader, writer):
        async with Client(reader, writer) as client:
            while True:
                request = await client.read()
                if not request:
                    break
                if request[7] in (1, 2, 3, 4) and len(request) != 12:
                    break
                reply = await self.write_read(self._transform_request(request))
                if not reply:
                    break
                # Reverse mapping is ambiguous when two clients share a unit.
                if reply[6] != request[6]:
                    reply = reply[:6] + request[6:7] + reply[7:]
                result = await client.write(reply)
                if not result:
                    break

    async def start(self):
        self.server = await asyncio.start_server(
            self._accept, self.host, self.port, start_serving=True
        )

    async def __aexit__(self, exc_type, exc_value, tb):
        await self.stop()

    async def stop(self):
        self.stopped.set()
        if self.server is not None:
            self.server.close()
            tasks = list(self.clients)
            for task in tasks:
                self.clients[task].close()
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await asyncio.wait_for(self.server.wait_closed(), CLOSE_TIMEOUT)
            except asyncio.TimeoutError:
                self.log.warning("listener shutdown timed out")
        await self.close()

    async def serve_forever(self):
        if self.server is None:
            await self.start()
        self.log.info("Ready to accept requests on %s:%d", self.host, self.port)
        await self.stopped.wait()


def load_config(file_name):
    file_name = pathlib.Path(file_name)
    ext = file_name.suffix
    if ext.endswith("toml"):
        from toml import load
    elif ext.endswith("yml") or ext.endswith("yaml"):
        import yaml

        def load(fobj):
            return yaml.safe_load(fobj)

    elif ext.endswith("json"):
        from json import load
    else:
        raise NotImplementedError
    with open(file_name) as fobj:
        return load(fobj)


def prepare_log(config):
    cfg = config.get("logging")
    if not cfg:
        cfg = DEFAULT_LOG_CONFIG
    if cfg:
        cfg.setdefault("version", 1)
        cfg.setdefault("disable_existing_loggers", False)
        logging.config.dictConfig(cfg)
    warnings.simplefilter("always", DeprecationWarning)
    logging.captureWarnings(True)
    return log


def parse_args(args=None):
    parser = argparse.ArgumentParser(
        description="ModBus proxy",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "-c", "--config-file", default=None, type=str, help="config file"
    )
    parser.add_argument("-b", "--bind", default=None, type=str, help="listen address")
    parser.add_argument(
        "--modbus",
        default=None,
        type=str,
        help="modbus device address (ex: tcp://plc.acme.org:502)",
    )
    parser.add_argument(
        "--modbus-connection-time",
        type=float,
        default=0,
        help="delay after establishing connection with modbus before first request",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help="modbus connection and request timeout in seconds",
    )
    options = parser.parse_args(args=args)

    if not options.config_file and not options.modbus:
        parser.exit(1, "must give a config-file or/and a --modbus")
    return options


def create_config(args):
    if args.config_file is None:
        assert args.modbus
    config = load_config(args.config_file) if args.config_file else {}
    prepare_log(config)
    log.info("Starting...")
    devices = config.setdefault("devices", [])
    if args.modbus:
        listen = {"bind": ":502" if args.bind is None else args.bind}
        devices.append(
            {
                "modbus": {
                    "url": args.modbus,
                    "timeout": args.timeout,
                    "connection_time": args.modbus_connection_time,
                },
                "listen": listen,
            }
        )
    return config


def create_bridges(config):
    return [ModBus(cfg) for cfg in config["devices"]]


async def start_bridges(bridges):
    coros = [bridge.start() for bridge in bridges]
    await asyncio.gather(*coros)


async def run_bridges(bridges, ready=None):
    async with contextlib.AsyncExitStack() as stack:
        coros = [stack.enter_async_context(bridge) for bridge in bridges]
        await asyncio.gather(*coros)
        await start_bridges(bridges)
        if ready is not None:
            ready.set(bridges)
        coros = [bridge.serve_forever() for bridge in bridges]
        await asyncio.gather(*coros)


async def run(args=None, ready=None):
    args = parse_args(args)
    config = create_config(args)
    bridges = create_bridges(config)
    await run_bridges(bridges, ready=ready)


async def _main():
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await run()
    except asyncio.CancelledError:
        log.info("stopping")


def main():
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        log.warning("Ctrl-C pressed. Bailing out!")


if __name__ == "__main__":
    main()
