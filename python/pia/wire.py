"""Zero-dependency decoder for Orpia Wire Binary v1 (OWB1).

Matches `orpia-tickflow::wire` (`spec/golden-v1.json`) byte-for-byte.
"""

from __future__ import annotations

import math
import struct
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple, Union
from urllib.parse import parse_qsl, urlparse

WIRE_VERSION = 0x01
WS_SUBPROTOCOL = "orpia.v1.bin"
FRAME_HEADER_LEN = 4
RECORD_HEADER_LEN = 3

MSG_SYMBOL_DEF = 0x01
MSG_PRICE_TICK = 0x02
MSG_CANDLE_UPDATE = 0x03
MSG_ORDERBOOK_SNAPSHOT = 0x04
MSG_SNAPSHOT_END = 0x05

_TICK_FLAG_IS_TRADE = 0x01
_TICK_FLAG_DIR_MASK = 0x06
_TICK_FLAG_DIR_SHIFT = 1
_TICK_FLAG_HAS_BID_ASK = 0x08
_TICK_FLAG_HAS_VOLUME = 0x10
_TICK_FLAG_HAS_24H_STATS = 0x20
_TICK_FLAG_IS_LIVE = 0x40
_TICK_FLAG_HAS_RECV_TS = 0x80

_CANDLE_FLAG_CLOSED = 0x01
_CANDLE_FLAG_CORRECTED = 0x02

_BOOK_FLAG_SYNTHETIC = 0x01
_BOOK_FLAG_IS_LIVE = 0x02
_BOOK_FLAG_INST_MASK = 0x0C
_BOOK_FLAG_INST_SHIFT = 2

_CANDLE_PAYLOAD_LEN = 64
_SNAPSHOT_END_PAYLOAD_LEN = 12

_SOURCE_NAMES: Dict[int, str] = {
    1: "market_data",
    2: "binance_spot",
    3: "binance_futures",
    4: "ctrader_fix",
    5: "okx",
    6: "finnhub",
    7: "idx_realtime",
    8: "global_quotes",
    9: "options_feed",
}

_VOLUME_BASIS_NAMES: Dict[int, str] = {
    0: "unknown",
    1: "trade",
    2: "unavailable",
}

_RESOLUTION_NAMES: Dict[int, str] = {
    0: "1s",
    1: "1m",
    2: "5m",
    3: "15m",
    4: "1h",
    5: "4h",
    6: "1d",
}

_VENUE_NAMES: Dict[int, str] = {
    0: "UNKNOWN",
    1: "BINANCE",
    2: "OKX",
    3: "IDX",
}

_INST_TYPE_NAMES: Dict[int, str] = {
    0: "UNKNOWN",
    1: "SPOT",
    2: "PERPETUAL",
    3: "EQUITY",
}


def is_owb1_frame(data: Union[bytes, bytearray, memoryview]) -> bool:
    return len(data) >= FRAME_HEADER_LEN and data[0] == WIRE_VERSION


def append_wire_params(ws_url: str, encoding: str = "binary", batch_ms: int = 0) -> str:
    if encoding == "json":
        return ws_url
    parsed = urlparse(ws_url)
    existing_keys = {k for k, _ in parse_qsl(parsed.query)}
    next_url = ws_url
    if "encoding" not in existing_keys:
        sep = "&" if "?" in next_url else "?"
        next_url = f"{next_url}{sep}encoding=bin"
    clamped = max(0, min(250, int(batch_ms)))
    if clamped > 0 and "batch_ms" not in existing_keys:
        next_url = f"{next_url}&batch_ms={clamped}"
    return next_url


def _finite_or_none(value: float) -> Optional[float]:
    return value if math.isfinite(value) else None


@dataclass
class WireTick:
    symbol_id: int
    symbol: str
    is_trade: bool
    direction: int
    is_live: bool
    provider_source: Optional[str]
    volume_basis: str
    price: float
    timestamp: int
    bid: float
    ask: float
    volume: Optional[float] = None
    volume_24h: Optional[float] = None
    change_24h_pct: Optional[float] = None
    high_24h: Optional[float] = None
    low_24h: Optional[float] = None
    received_at_ms: Optional[int] = None


@dataclass
class WireCandle:
    symbol_id: int
    symbol: str
    resolution: str
    closed: bool
    corrected: bool
    sequence: int
    bucket_start_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    tick_count: int


@dataclass
class WireOrderBookLevel:
    price: float
    size: float


@dataclass
class WireOrderBook:
    symbol_id: int
    symbol: str
    venue: str
    instrument_type: str
    synthetic: bool
    is_live: bool
    source_timestamp_ms: int
    received_at_ms: int
    bids: List[WireOrderBookLevel]
    asks: List[WireOrderBookLevel]


@dataclass
class WireSnapshotEnd:
    total_items: int
    snapshot_ts_ms: int


WireEvent = Union[WireTick, WireCandle, WireOrderBook, WireSnapshotEnd]


class WireDecoder:
    """Stateful per-connection OWB1 binary decoder."""

    def __init__(self) -> None:
        self._symbols: Dict[int, str] = {}

    def reset(self) -> None:
        self._symbols.clear()

    def get_symbol(self, symbol_id: int) -> Optional[str]:
        return self._symbols.get(symbol_id)

    def _require_symbol(self, symbol_id: int) -> str:
        if symbol_id == 0:
            raise ValueError("Invalid OWB1 symbol_id: 0")
        sym = self._symbols.get(symbol_id)
        if sym is None:
            raise ValueError(f"Unknown OWB1 symbol_id: {symbol_id}")
        return sym

    def decode_frame(self, data: Union[bytes, bytearray, memoryview]) -> List[WireEvent]:
        buf = memoryview(data)
        if len(buf) < FRAME_HEADER_LEN:
            raise ValueError(f"OWB1 frame truncated: {len(buf)} bytes")
        version, _frame_flags, record_count = struct.unpack_from("<BBH", buf, 0)
        if version != WIRE_VERSION:
            raise ValueError(f"Unsupported OWB1 wire version: 0x{version:02x}")

        out: List[WireEvent] = []
        offset = FRAME_HEADER_LEN
        for _ in range(record_count):
            if offset + RECORD_HEADER_LEN > len(buf):
                raise ValueError(f"OWB1 record header truncated at {offset}")
            msg_type, payload_len = struct.unpack_from("<BH", buf, offset)
            offset += RECORD_HEADER_LEN
            payload_end = offset + payload_len
            if payload_end > len(buf):
                raise ValueError(f"OWB1 payload truncated at {offset}")
            payload = buf[offset:payload_end]
            offset = payload_end

            if msg_type == MSG_SYMBOL_DEF:
                if payload_len < 4:
                    raise ValueError("Invalid SYMBOL_DEF length")
                symbol_id, _asset_class, sym_len = struct.unpack_from("<HBB", payload, 0)
                if symbol_id == 0 or 4 + sym_len > payload_len:
                    raise ValueError("Invalid SYMBOL_DEF body")
                self._symbols[symbol_id] = bytes(payload[4 : 4 + sym_len]).decode("utf-8")
            elif msg_type == MSG_PRICE_TICK:
                if payload_len < 20:
                    raise ValueError("Invalid PRICE_TICK length")
                symbol_id, flags, meta, price, ts_ms = struct.unpack_from("<HBBdq", payload, 0)
                symbol = self._require_symbol(symbol_id)
                p = 20
                bid, ask = price, price
                if flags & _TICK_FLAG_HAS_BID_ASK:
                    raw_bid, raw_ask = struct.unpack_from("<dd", payload, p)
                    p += 16
                    if math.isfinite(raw_bid):
                        bid = raw_bid
                    if math.isfinite(raw_ask):
                        ask = raw_ask
                volume = None
                if flags & _TICK_FLAG_HAS_VOLUME:
                    (raw_vol,) = struct.unpack_from("<d", payload, p)
                    p += 8
                    volume = _finite_or_none(raw_vol)
                vol24 = chg24 = hi24 = lo24 = None
                if flags & _TICK_FLAG_HAS_24H_STATS:
                    r_v24, r_c24, r_h24, r_l24 = struct.unpack_from("<dddd", payload, p)
                    p += 32
                    vol24 = _finite_or_none(r_v24)
                    chg24 = _finite_or_none(r_c24)
                    hi24 = _finite_or_none(r_h24)
                    lo24 = _finite_or_none(r_l24)
                recv_ts_ms = None
                if flags & _TICK_FLAG_HAS_RECV_TS:
                    (recv_ts_ms,) = struct.unpack_from("<q", payload, p)
                dir_code = (flags & _TICK_FLAG_DIR_MASK) >> _TICK_FLAG_DIR_SHIFT
                direction = 1 if dir_code == 1 else (-1 if dir_code == 2 else 0)
                out.append(
                    WireTick(
                        symbol_id=symbol_id,
                        symbol=symbol,
                        is_trade=bool(flags & _TICK_FLAG_IS_TRADE),
                        direction=direction,
                        is_live=bool(flags & _TICK_FLAG_IS_LIVE),
                        provider_source=_SOURCE_NAMES.get(meta & 0x0F),
                        volume_basis=_VOLUME_BASIS_NAMES.get((meta & 0x30) >> 4, "unknown"),
                        price=price,
                        timestamp=ts_ms,
                        bid=bid,
                        ask=ask,
                        volume=volume,
                        volume_24h=vol24,
                        change_24h_pct=chg24,
                        high_24h=hi24,
                        low_24h=lo24,
                        received_at_ms=recv_ts_ms,
                    )
                )
            elif msg_type == MSG_CANDLE_UPDATE:
                if payload_len != _CANDLE_PAYLOAD_LEN:
                    raise ValueError(f"Invalid CANDLE_UPDATE length: {payload_len}")
                (
                    symbol_id,
                    res_code,
                    flags,
                    sequence,
                    bucket_start_ms,
                    open_p,
                    high_p,
                    low_p,
                    close_p,
                    volume,
                    tick_count,
                ) = struct.unpack_from("<HBBQqdddddI", payload, 0)
                symbol = self._require_symbol(symbol_id)
                resolution = _RESOLUTION_NAMES.get(res_code)
                if resolution is None:
                    raise ValueError(f"Invalid OWB1 resolution code: {res_code}")
                out.append(
                    WireCandle(
                        symbol_id=symbol_id,
                        symbol=symbol,
                        resolution=resolution,
                        closed=bool(flags & _CANDLE_FLAG_CLOSED),
                        corrected=bool(flags & _CANDLE_FLAG_CORRECTED),
                        sequence=sequence,
                        bucket_start_ms=bucket_start_ms,
                        open=open_p,
                        high=high_p,
                        low=low_p,
                        close=close_p,
                        volume=volume,
                        tick_count=tick_count,
                    )
                )
            elif msg_type == MSG_ORDERBOOK_SNAPSHOT:
                if payload_len < 22:
                    raise ValueError(f"Invalid ORDERBOOK_SNAPSHOT length: {payload_len}")
                symbol_id, venue_code, flags, src_ts, recv_ts, bid_n, ask_n = struct.unpack_from(
                    "<HBBqqBB", payload, 0
                )
                symbol = self._require_symbol(symbol_id)
                if payload_len != 22 + (bid_n + ask_n) * 16:
                    raise ValueError(f"Invalid ORDERBOOK_SNAPSHOT body size: {payload_len}")
                p = 22
                bids: List[WireOrderBookLevel] = []
                for _ in range(bid_n):
                    bp, bs = struct.unpack_from("<dd", payload, p)
                    bids.append(WireOrderBookLevel(price=bp, size=bs))
                    p += 16
                asks: List[WireOrderBookLevel] = []
                for _ in range(ask_n):
                    ap, asz = struct.unpack_from("<dd", payload, p)
                    asks.append(WireOrderBookLevel(price=ap, size=asz))
                    p += 16
                out.append(
                    WireOrderBook(
                        symbol_id=symbol_id,
                        symbol=symbol,
                        venue=_VENUE_NAMES.get(venue_code, "UNKNOWN"),
                        instrument_type=_INST_TYPE_NAMES.get(
                            (flags & _BOOK_FLAG_INST_MASK) >> _BOOK_FLAG_INST_SHIFT,
                            "UNKNOWN",
                        ),
                        synthetic=bool(flags & _BOOK_FLAG_SYNTHETIC),
                        is_live=bool(flags & _BOOK_FLAG_IS_LIVE),
                        source_timestamp_ms=src_ts,
                        received_at_ms=recv_ts,
                        bids=bids,
                        asks=asks,
                    )
                )
            elif msg_type == MSG_SNAPSHOT_END:
                if payload_len != _SNAPSHOT_END_PAYLOAD_LEN:
                    raise ValueError(f"Invalid SNAPSHOT_END length: {payload_len}")
                total_items, snapshot_ts_ms = struct.unpack_from("<Iq", payload, 0)
                out.append(WireSnapshotEnd(total_items=total_items, snapshot_ts_ms=snapshot_ts_ms))
            # Unknown msg_type skipped cleanly via offset = payload_end.

        return out


OBC1_MEDIA_TYPE = "application/vnd.orpia.candles.v1+octet-stream"
_OBC1_MAGIC = b"OBC1"
_OBC1_VERSION = 1
_OBC1_HEADER_LEN = 32
_OBC1_RECORD_LEN = 48
_OBC1_MAX_BARS = 50_000
_OBC1_FLAG_HAS_MORE = 0x01
_OBC1_FLAG_LIVE_STITCHED = 0x02
_OBC1_FLAG_VOLUME_TICK_COUNT = 0x04
_OBC1_RESOLUTIONS: Dict[int, str] = {
    1: "1m",
    2: "5m",
    3: "15m",
    4: "30m",
    5: "1h",
    6: "4h",
    7: "1D",
    8: "1W",
}


@dataclass
class Obc1CandleBar:
    """Single OHLCV candle bar decoded from an `OBC1` binary payload."""

    time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass
class Obc1CandlePage:
    """Paginated candlestick history decoded from an `OBC1` binary payload."""

    resolution: str
    has_more: bool
    live_stitched: bool
    volume_is_tick_count: bool
    next_before_ms: Optional[int]
    server_ts_ms: int
    bars: List[Obc1CandleBar]


def decode_candles_obc1(buf: Union[bytes, bytearray, memoryview]) -> Obc1CandlePage:
    """Decodes and validates an `OBC1` little-endian binary candlestick history buffer."""
    view = memoryview(buf)
    if len(view) < _OBC1_HEADER_LEN:
        raise ValueError("OBC1 payload shorter than 32-byte header")
    magic, version, flags, res_code, _res0, count, next_before_raw, server_ts_ms, _res1 = (
        struct.unpack_from("<4sBBBBIqqI", view, 0)
    )
    if magic != _OBC1_MAGIC:
        raise ValueError("Invalid OBC1 magic prefix")
    if version != _OBC1_VERSION:
        raise ValueError(f"Unsupported OBC1 version: {version}")
    resolution = _OBC1_RESOLUTIONS.get(res_code)
    if resolution is None:
        raise ValueError(f"Invalid OBC1 resolution code: {res_code}")
    if count > _OBC1_MAX_BARS:
        raise ValueError(f"OBC1 bar count {count} exceeds maximum {_OBC1_MAX_BARS}")
    expected_len = _OBC1_HEADER_LEN + count * _OBC1_RECORD_LEN
    if len(view) != expected_len:
        raise ValueError(f"OBC1 length mismatch: expected {expected_len} bytes, got {len(view)}")

    bars: List[Obc1CandleBar] = []
    offset = _OBC1_HEADER_LEN
    for _ in range(count):
        time_ms, open_p, high_p, low_p, close_p, volume = struct.unpack_from("<qddddd", view, offset)
        if not (
            math.isfinite(open_p)
            and math.isfinite(high_p)
            and math.isfinite(low_p)
            and math.isfinite(close_p)
            and math.isfinite(volume)
        ):
            raise ValueError("OBC1 bar contains non-finite numeric value")
        bars.append(
            Obc1CandleBar(
                time_ms=time_ms,
                open=open_p,
                high=high_p,
                low=low_p,
                close=close_p,
                volume=volume,
            )
        )
        offset += _OBC1_RECORD_LEN

    return Obc1CandlePage(
        resolution=resolution,
        has_more=bool(flags & _OBC1_FLAG_HAS_MORE),
        live_stitched=bool(flags & _OBC1_FLAG_LIVE_STITCHED),
        volume_is_tick_count=bool(flags & _OBC1_FLAG_VOLUME_TICK_COUNT),
        next_before_ms=next_before_raw if next_before_raw > 0 else None,
        server_ts_ms=server_ts_ms,
        bars=bars,
    )
