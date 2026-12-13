"""Exercise the proxy with synthetic streams, including delayed and lost replies."""

import asyncio
import logging
from unittest.mock import AsyncMock, Mock

import pytest

import modbus_proxy
from modbus_proxy import ModBus

from .conftest import REQ, REP, REP2

pytestmark = pytest.mark.asyncio


def bridge(**settings):
    return ModBus(
        {
            "modbus": {"url": "127.0.0.1:502", **settings},
            "listen": {"bind": "127.0.0.1:0"},
        }
    )


def stream(data=b"", *, eof=True):
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    if eof:
        reader.feed_eof()
    writer = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    writer.is_closing.return_value = False
    return reader, writer


@pytest.mark.parametrize(
    "settings, expected",
    [
        ({}, (10, 0, 40)),
        ({"timeout": None, "connection_time": None}, (10, 0, 40)),
        ({"timeout": 2, "request_timeout": None, "connection_time": 0.5}, (2, 0.5, 9)),
        ({"timeout": None, "request_timeout": 4}, (10, 0, 4)),
    ],
)
async def test_timeout_defaults(settings, expected):
    proxy = bridge(**settings)
    assert (proxy.timeout, proxy.connection_time, proxy.request_timeout) == expected


@pytest.mark.parametrize(
    "header",
    [
        b"\x00\x01\x00\x01\x00\x06",  # nonzero protocol
        b"\x00\x01\x00\x00\x00\x01",  # no function
        b"\x00\x01\x00\x00\x00\xff",  # oversized frame
    ],
)
async def test_invalid_header_is_rejected_without_waiting_for_body(header):
    proxy = bridge()
    proxy.reader, proxy.writer = stream(header, eof=False)
    with pytest.raises(ValueError, match="invalid Modbus TCP header"):
        await asyncio.wait_for(proxy._read(), 1)


@pytest.mark.parametrize(
    "reply, error",
    [
        (b"XX" + REP[2:], "transaction or unit mismatch"),
        (REP[:6] + b"\x02" + REP[7:], "transaction or unit mismatch"),
        (REP[:7] + b"\x04" + REP[8:], "function mismatch"),
        (REP2, "read length mismatch"),
        (REP[:8] + b"\x06" + REP[9:], "read length mismatch"),
        (REP[:7] + b"\x83" + REP[8:], "invalid exception response"),
    ],
)
async def test_reject_unrelated_or_malformed_reply(reply, error):
    proxy = bridge()
    proxy.reader, proxy.writer = stream(reply)
    with pytest.raises(ValueError, match=error):
        await proxy._write_read(REQ)


async def test_short_read_request_never_reaches_device():
    proxy = bridge()
    proxy.write_read = AsyncMock()
    reader, writer = stream(REQ[:4] + b"\x00\x02" + REQ[6:8])
    await proxy.handle_client(reader, writer)
    proxy.write_read.assert_not_awaited()
    writer.close.assert_called_once_with()


async def test_valid_exception_response_is_returned_without_retry():
    proxy = bridge()
    exception = REQ[:4] + b"\x00\x03\x01\x83\x02"
    proxy.reader, proxy.writer = stream(exception)
    assert await proxy.write_read(REQ) == exception
    proxy.writer.write.assert_called_once_with(REQ)


async def test_bad_read_response_retried_once_on_new_stream(monkeypatch):
    proxy = bridge()
    first = stream(b"XX" + REP[2:])
    second = stream(REP)
    connect = AsyncMock(side_effect=[first, second])
    monkeypatch.setattr(asyncio, "open_connection", connect)
    assert await proxy.write_read(REQ) == REP
    assert connect.await_count == 2
    first[1].close.assert_called_once_with()
    for _, writer in (first, second):
        writer.write.assert_called_once_with(REQ)


@pytest.mark.parametrize("function", [5, 6, 15, 16, 23])
async def test_lost_write_reply_is_never_replayed(monkeypatch, function):
    proxy = bridge()
    request = REQ[:7] + bytes([function]) + REQ[8:]
    reader, writer = stream(REP[:4])
    connect = AsyncMock(return_value=(reader, writer))
    monkeypatch.setattr(asyncio, "open_connection", connect)
    assert await proxy.write_read(request) is None
    assert connect.await_count == 1
    writer.write.assert_called_once_with(request)
    writer.close.assert_called_once_with()


async def test_remapped_unit_is_restored_for_each_request():
    proxy = bridge()
    proxy.unit_id_remapping = {1: 7, 2: 7}
    proxy.write_read = AsyncMock(return_value=REP[:6] + b"\x07" + REP[7:])
    reader, writer = stream(REQ + REQ[:6] + b"\x02" + REQ[7:])
    await proxy.handle_client(reader, writer)
    assert [call.args[0][6] for call in proxy.write_read.await_args_list] == [7, 7]
    assert [call.args[0][6] for call in writer.write.call_args_list] == [1, 2]


async def test_queued_request_expires_without_disturbing_current_exchange():
    proxy = bridge(request_timeout=0.02)
    reader, writer = stream(REP)
    proxy.reader, proxy.writer = reader, writer
    async with proxy.lock:
        assert await asyncio.wait_for(proxy.write_read(REQ), 2) is None
        assert proxy.lock.locked()
    writer.write.assert_not_called()
    writer.transport.abort.assert_not_called()
    assert await proxy.write_read(REQ) == REP


async def test_inflight_deadline_retires_stream_and_releases_lock(monkeypatch):
    proxy = bridge(timeout=10, request_timeout=0.05)
    reader, writer = stream(eof=False)
    connect = AsyncMock(side_effect=[(reader, writer), stream(REP)])
    monkeypatch.setattr(asyncio, "open_connection", connect)
    assert await asyncio.wait_for(proxy.write_read(REQ), 2) is None
    writer.transport.abort.assert_called_once_with()
    assert not proxy.lock.locked()
    assert proxy.reader is proxy.writer is None
    assert await proxy.write_read(REQ) == REP
    assert connect.await_count == 2


async def test_shutdown_drains_idle_clients_and_rejects_new_ones():
    proxy = bridge()
    proxy.server = Mock(wait_closed=AsyncMock())
    clients = [stream(eof=False), stream(eof=False)]
    for reader, writer in clients:
        proxy._accept(reader, writer)
    await asyncio.sleep(0)
    tasks = list(proxy.clients)
    assert len(tasks) == 2
    await asyncio.wait_for(proxy.stop(), 2)
    assert all(task.cancelled() for task in tasks)
    assert not proxy.clients
    for _, writer in clients:
        writer.close.assert_called()
    proxy.server.close.assert_called_once_with()
    proxy.server.wait_closed.assert_awaited_once_with()
    reader, writer = stream()
    proxy._accept(reader, writer)
    writer.close.assert_called_once_with()
    assert not proxy.clients


async def test_shutdown_aborts_outstanding_reply_without_retry(caplog):
    proxy = bridge()
    proxy.server = Mock(wait_closed=AsyncMock())
    proxy.reader, proxy.writer = stream(eof=False)
    upstream = proxy.writer
    sent = asyncio.Event()
    upstream.write.side_effect = lambda data: sent.set()
    reader, writer = stream(REQ, eof=False)
    with caplog.at_level(logging.ERROR, logger="modbus-proxy"):
        proxy._accept(reader, writer)
        await asyncio.wait_for(sent.wait(), 2)
        await asyncio.wait_for(proxy.stop(), 2)
    upstream.write.assert_called_once_with(REQ)
    upstream.transport.abort.assert_called_once_with()
    writer.write.assert_not_called()
    assert not proxy.clients
    assert not proxy.lock.locked()
    assert "client handler failed" not in caplog.text


async def test_unexpected_client_failure_is_logged_and_task_released(caplog):
    proxy = bridge()
    proxy.handle_client = AsyncMock(side_effect=RuntimeError("synthetic error"))
    with caplog.at_level(logging.ERROR, logger="modbus-proxy"):
        proxy._accept(*stream())
        await asyncio.wait_for(asyncio.wait(set(proxy.clients)), 2)
    assert not proxy.clients
    assert "client handler failed" in caplog.text
    assert "synthetic error" in caplog.text


async def test_stalled_close_aborts_without_cancelling_shared_waiter(monkeypatch):
    monkeypatch.setattr(modbus_proxy, "CLOSE_TIMEOUT", 0.02)
    proxy = bridge()
    proxy.reader, writer = stream()
    proxy.writer = writer
    closed = asyncio.get_running_loop().create_future()
    writer.wait_closed = Mock(return_value=closed)
    try:
        await asyncio.wait_for(proxy.close(), 2)
        writer.transport.abort.assert_called_once_with()
        assert not closed.done()
        assert proxy.reader is proxy.writer is None
    finally:
        if not closed.done():
            closed.set_result(None)
