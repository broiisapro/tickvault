"""Bitfinex frames that arrive before their ``subscribed`` ack (issue #165).

A Bitfinex array frame names only a numeric channel id. A frame that carries no
records (``hb``, ``cs``, ``tu``) can arrive before the channel's ``subscribed``
acknowledgement is seen; it must still hand its sequence number to the tracker
so the connection stays contiguous. A data frame on an unknown channel has no
symbol to go to and stays a counted normalize error, never guessed.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from tickvault.book.processor import BookProcessor
from tickvault.models import RawMessage
from tickvault.normalize import NormalizeError, bitfinex
from tickvault.normalize.bitfinex import normalize
from tickvault.pipeline import run_replay

_CONNECTION = "bitfinex-20261028T033934Z-8dad90eb"
_RECV_TS = 1_793_158_778_146_393_000
_BOOK_CHAN = 396954
_TRADES_CHAN = 258792
_TS_MS = 1_793_158_779_000


@pytest.fixture(autouse=True)
def _clean_connection_state() -> None:
    bitfinex._CONNECTIONS.clear()
    yield
    bitfinex._CONNECTIONS.clear()


def _message(payload: object, ingest_seq: int = 0, *, kind: str = "msg") -> RawMessage:
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return RawMessage(
        venue="bitfinex",
        connection_id=_CONNECTION,
        ingest_seq=ingest_seq,
        recv_ts_ns=_RECV_TS,
        kind="msg" if kind == "msg" else "control",
        payload=text,
    )


def _connect(ingest_seq: int = 0) -> None:
    payload = {
        "event": "connect",
        "url": "wss://api-pub.bitfinex.com/ws/2",
        "symbols": ["BTC-USD"],
        "subscriptions": [{"event": "conf", "flags": 229376}],
    }
    normalize(_message(payload, ingest_seq, kind="control"))


def _subscribe(channel: str, chan_id: int, ingest_seq: int = 0) -> None:
    payload = {
        "event": "subscribed",
        "channel": channel,
        "chanId": chan_id,
        "symbol": "tBTCUSD",
        "pair": "BTCUSD",
    }
    normalize(_message(payload, ingest_seq))


def test_heartbeat_before_the_book_ack_produces_no_gap() -> None:
    """The live situation: a book heartbeat arrives before the book ack."""
    processor = BookProcessor()
    _connect()
    _subscribe("trades", _TRADES_CHAN, 1)

    # The book channel has not been acknowledged yet, but the venue already
    # sends its heartbeat (sequence 3, after the two ack-less setup frames).
    heartbeat = normalize(_message('[396954,"hb",3,1793158779620]', 2))
    assert heartbeat.sequence == 3
    assert (heartbeat.trades, heartbeat.book_updates, heartbeat.channel) == ((), (), None)
    assert processor.process(heartbeat).events == []

    # The book ack arrives late and does not consume a sequence number.
    _subscribe("book", _BOOK_CHAN, 3)

    snapshot = normalize(
        _message(json.dumps([_BOOK_CHAN, [[100, 1, 1], [101, 1, -1]], 4, _TS_MS + 4]), 4)
    )
    snapshot_output = processor.process(snapshot)
    assert snapshot_output.events == []
    assert snapshot_output.book_snapshots

    update = normalize(
        _message(json.dumps([_BOOK_CHAN, [100, 1, 2], 5, _TS_MS + 5]), 5)
    )
    update_output = processor.process(update)
    assert update_output.events == []
    assert update_output.book_deltas

    assert processor.stale_messages == 0


@pytest.mark.parametrize(
    ("payload", "sequence"),
    [
        ('[396954,"hb",7,1793158779620]', 7),
        ('[396954,"cs",-123,8,1793158779620]', 8),
        ('[258792,"tu",[2000903773,1793158780785,0.00016301,81170],9,1793158780846]', 9),
    ],
)
def test_unacknowledged_dataless_frames_keep_their_sequence_only(
    payload: str, sequence: int
) -> None:
    _connect()
    message = normalize(_message(payload, 1))
    assert message.sequence == sequence
    assert message.channel is None
    assert (message.trades, message.book_updates, message.control) == ((), (), None)


def test_heartbeat_without_a_connect_line_still_keeps_its_sequence() -> None:
    message = normalize(_message('[396954,"hb",4,1793158779620]', 0))
    assert message.sequence == 4
    assert (message.trades, message.book_updates) == ((), ())


def test_unacknowledged_data_frames_raise_and_never_guess_a_symbol(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _connect()
    _subscribe("trades", _TRADES_CHAN, 1)
    caplog.set_level("DEBUG", logger="tickvault.normalize.bitfinex")

    with pytest.raises(NormalizeError, match="no 'subscribed' ack"):
        normalize(_message("[396954,[81154,0,1],3,1793158779620]", 2))
    with pytest.raises(NormalizeError, match="no 'subscribed' ack"):
        normalize(_message("[396954,[[81154,1,1],[81155,1,-1]],4,1793158779620]", 3))
    with pytest.raises(NormalizeError, match="no 'subscribed' ack"):
        normalize(
            _message(
                '[999999,"te",[2000903773,1793158780785,0.00016301,81170],5,1793158780846]',
                4,
            )
        )
    assert "data frame" in caplog.text


def test_data_frame_without_a_connect_line_still_raises() -> None:
    with pytest.raises(NormalizeError, match="no connect line"):
        normalize(_message("[396954,[81154,0,1],3,1793158779620]", 0))


def test_fixture_replay_norm_output_is_byte_identical(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    """The recorded fixture has no unacked frame; its replay is unchanged."""
    out = tmp_path / "data"
    run_replay(fixtures_dir / "bitfinex_btc_5m.jsonl.zst", out)
    files = {
        path.relative_to(out).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(out.rglob("*"))
        if path.is_file()
    }
    digest = hashlib.sha256(
        "\n".join(f"{name}:{value}" for name, value in files.items()).encode()
    ).hexdigest()
    assert digest == "2b1b69e5f63271fce3ff06f9a3c05533321722fe472b283666768d897c6cdcf4"
    assert len(files) == 16
