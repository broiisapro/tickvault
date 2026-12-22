"""Writer disk guard: ``tickvault consume --max-gb`` (issue #166).

The ingester and the writer share the ingest tick's size check: the data root's
size at start-up plus the bytes this process wrote, checked once per tick, with
a graceful stop that records ``stopped_by="max_gb"`` and exits 3.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Sequence
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tickvault import pipeline as pipeline_module
from tickvault.buffer import MemoryBroker, MemoryBuffer, open_buffer
from tickvault.cli import app
from tickvault.models import RawMessage
from tickvault.pipeline import run_live, run_writer
from tickvault.rawio import encode_line, iter_raw

runner = CliRunner()

_BASE_NS = 1_793_491_200_000_000_000
_EXCHANGE_TS = "2026-11-01T00:00:00.000000000Z"
_LIMIT_GB = 0.000000001
"""One byte: any flushed raw record crosses it."""


def _coinbase_message(sequence: int, recv_ts_ns: int) -> RawMessage:
    event: dict[str, object] = {
        "type": "snapshot" if sequence == 1 else "update",
        "product_id": "BTC-USD",
        "updates": [
            {
                "side": "bid",
                "event_time": _EXCHANGE_TS,
                "price_level": "81199.9",
                "new_quantity": "0.5",
            }
        ],
    }
    payload = json.dumps(
        {
            "channel": "l2_data",
            "timestamp": _EXCHANGE_TS,
            "sequence_num": sequence,
            "events": [event],
        }
    )
    return RawMessage(
        venue="coinbase",
        connection_id="coinbase-consume-max-gb",
        ingest_seq=sequence - 1,
        recv_ts_ns=recv_ts_ns,
        kind="msg",
        payload=payload,
    )


def _messages() -> list[RawMessage]:
    """Two messages one receive second apart: the second flushes the raw frame."""
    return [
        _coinbase_message(1, _BASE_NS),
        _coinbase_message(2, _BASE_NS + 1_000_000_000),
    ]


def _publish_all(broker: MemoryBroker) -> list[RawMessage]:
    messages = _messages()
    for message in messages:
        broker.append_raw(encode_line(message))
    return messages


@pytest.fixture(autouse=True)
def fast_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the writer's one-second tick on a test-scale interval."""
    monkeypatch.setattr(pipeline_module, "_LIVE_TICK_S", 0.01)


async def test_writer_stops_with_max_gb_over_a_memory_buffer(tmp_path: Path) -> None:
    broker = MemoryBroker()
    messages = _publish_all(broker)
    out = tmp_path / "data"

    stats = await asyncio.wait_for(
        run_writer(MemoryBuffer(broker), out, max_gb=_LIMIT_GB), timeout=20
    )

    assert stats.mode == "writer"
    assert stats.stopped_by == "max_gb"
    assert list(iter_raw(out)) == messages


def test_consume_max_gb_exits_3(tmp_path: Path) -> None:
    address = "memory://cli-consume-max-gb"
    publisher = open_buffer(address)
    messages = _messages()
    asyncio.run(publisher.start())
    for message in messages:
        asyncio.run(publisher.publish_raw(encode_line(message)))
    out = tmp_path / "data"

    result = runner.invoke(
        app,
        [
            "consume",
            "--buffer",
            address,
            "--out",
            str(out),
            "--max-gb",
            str(_LIMIT_GB),
        ],
    )

    assert result.exit_code == 3, result.output
    assert "writer stopped: max_gb" in result.output
    assert list(iter_raw(out)) == messages


async def test_writer_without_max_gb_ignores_the_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pipeline_module, "_WRITER_COMMIT_RECORDS", 1)
    broker = MemoryBroker()
    messages = _publish_all(broker)
    out = tmp_path / "data"
    stop_event = asyncio.Event()

    async def stop_after_records() -> None:
        while broker.committed < len(messages) - 1:
            await asyncio.sleep(0.005)
        stop_event.set()

    stopper = asyncio.create_task(stop_after_records())
    try:
        stats = await asyncio.wait_for(
            run_writer(MemoryBuffer(broker), out, stop_event=stop_event), timeout=20
        )
    finally:
        stopper.cancel()
        await asyncio.gather(stopper, return_exceptions=True)

    assert stats.stopped_by == "stop_event"
    assert list(iter_raw(out)) == messages


class _EmptyConnector:
    """A connector that ends immediately, so only the ingester log line is tested."""

    venue = "coinbase"

    def __init__(self) -> None:
        self.closed = False

    async def subscribe(self, symbols: Sequence[str]) -> None:
        return None

    async def resync(self, symbol: str, reason: str) -> None:
        return None

    async def close(self) -> None:
        self.closed = True

    async def stream(self) -> AsyncIterator[RawMessage]:
        messages: list[RawMessage] = []
        for message in messages:
            yield message


async def test_buffered_ingest_log_points_at_consume_max_gb(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="tickvault.pipeline")
    connector = _EmptyConnector()
    broker = MemoryBroker()

    stats = await run_live(
        ["coinbase"],
        ["BTC-USD"],
        tmp_path / "data",
        max_gb=1.0,
        connector_factories={"coinbase": lambda symbols: connector},
        buffer=MemoryBuffer(broker),
        progress_interval=0,
    )

    assert stats.mode == "live"
    lines = [
        record.getMessage()
        for record in caplog.records
        if record.name == "tickvault.pipeline" and "max_gb" in record.getMessage()
    ]
    assert lines, [record.getMessage() for record in caplog.records]
    assert "consume --max-gb" in lines[0]
    assert "writer enforces it" not in lines[0]
