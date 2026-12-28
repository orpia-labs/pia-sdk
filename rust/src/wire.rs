//! Zero-dependency decoder for the Orpia Wire Binary v1 (`OWB1`) WebSocket protocol.
//!
//! Matches `orpia-tickflow::wire` (`spec/golden-v1.json`) byte-for-byte.

use serde::{Deserialize, Serialize};
use std::fmt;

pub const WIRE_VERSION: u8 = 0x01;
pub const WS_SUBPROTOCOL: &str = "orpia.v1.bin";
pub const FRAME_HEADER_LEN: usize = 4;
pub const RECORD_HEADER_LEN: usize = 3;

pub const MSG_SYMBOL_DEF: u8 = 0x01;
pub const MSG_PRICE_TICK: u8 = 0x02;
pub const MSG_CANDLE_UPDATE: u8 = 0x03;
pub const MSG_ORDERBOOK_SNAPSHOT: u8 = 0x04;
pub const MSG_SNAPSHOT_END: u8 = 0x05;

const TICK_FLAG_IS_TRADE: u8 = 0x01;
const TICK_FLAG_DIR_MASK: u8 = 0x06;
const TICK_FLAG_DIR_SHIFT: u8 = 1;
const TICK_FLAG_HAS_BID_ASK: u8 = 0x08;
const TICK_FLAG_HAS_VOLUME: u8 = 0x10;
const TICK_FLAG_HAS_24H_STATS: u8 = 0x20;
const TICK_FLAG_IS_LIVE: u8 = 0x40;
const TICK_FLAG_HAS_RECV_TS: u8 = 0x80;

const CANDLE_FLAG_CLOSED: u8 = 0x01;
const CANDLE_FLAG_CORRECTED: u8 = 0x02;

const BOOK_FLAG_SYNTHETIC: u8 = 0x01;
const BOOK_FLAG_IS_LIVE: u8 = 0x02;
const BOOK_FLAG_INST_MASK: u8 = 0x0C;
const BOOK_FLAG_INST_SHIFT: u8 = 2;

const CANDLE_PAYLOAD_LEN: usize = 64;
const SNAPSHOT_END_PAYLOAD_LEN: usize = 12;
const MAX_SYMBOL_LEN: usize = 100;

/// WebSocket encoding mode negotiated with the PIA Realtime Gateway.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum WireEncoding {
    /// Compact `OWB1` binary frames for hot-path market data + JSON text for cold-path events.
    #[default]
    Binary,
    /// Legacy JSON text frames for all events.
    Json,
}

impl WireEncoding {
    pub const fn as_query_value(self) -> &'static str {
        match self {
            Self::Binary => "bin",
            Self::Json => "json",
        }
    }
}

/// Appends `?encoding=...` (and optional `&batch_ms=...`) to a WebSocket URL without overwriting existing params.
pub fn append_ws_encoding_params(
    base_ws_url: &str,
    encoding: WireEncoding,
    batch_ms: u16,
) -> String {
    if encoding == WireEncoding::Json {
        return base_ws_url.to_string();
    }
    let sep = if base_ws_url.contains('?') { '&' } else { '?' };
    let mut url = base_ws_url.to_string();
    let has_encoding = url
        .split('?')
        .nth(1)
        .is_some_and(|q| q.split('&').any(|pair| pair.starts_with("encoding=")));
    if !has_encoding {
        url.push(sep);
        url.push_str("encoding=");
        url.push_str(encoding.as_query_value());
    }
    if batch_ms > 0 {
        let has_batch = url
            .split('?')
            .nth(1)
            .is_some_and(|q| q.split('&').any(|pair| pair.starts_with("batch_ms=")));
        if !has_batch {
            url.push('&');
            url.push_str("batch_ms=");
            url.push_str(&batch_ms.min(250).to_string());
        }
    }
    url
}

#[inline]
pub fn is_owb1_frame(bytes: &[u8]) -> bool {
    bytes.len() >= FRAME_HEADER_LEN && bytes[0] == WIRE_VERSION
}

fn source_from_code(code: u8) -> Option<&'static str> {
    match code {
        1 => Some("market_data"),
        2 => Some("binance_spot"),
        3 => Some("binance_futures"),
        4 => Some("ctrader_fix"),
        5 => Some("okx"),
        6 => Some("finnhub"),
        7 => Some("idx_realtime"),
        8 => Some("global_quotes"),
        9 => Some("options_feed"),
        _ => None,
    }
}

fn volume_basis_from_code(code: u8) -> &'static str {
    match code {
        1 => "trade",
        2 => "unavailable",
        _ => "unknown",
    }
}

fn resolution_from_code(code: u8) -> Result<&'static str, WireError> {
    match code {
        0 => Ok("1s"),
        1 => Ok("1m"),
        2 => Ok("5m"),
        3 => Ok("15m"),
        4 => Ok("1h"),
        5 => Ok("4h"),
        6 => Ok("1d"),
        other => Err(WireError::InvalidResolution(other)),
    }
}

fn venue_from_code(code: u8) -> &'static str {
    match code {
        1 => "BINANCE",
        2 => "OKX",
        3 => "IDX",
        _ => "UNKNOWN",
    }
}

fn instrument_type_from_code(code: u8) -> &'static str {
    match code {
        1 => "SPOT",
        2 => "PERPETUAL",
        3 => "EQUITY",
        _ => "UNKNOWN",
    }
}

/// Decoded live or snapshot market tick.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WirePriceTick {
    pub symbol_id: u16,
    pub symbol: String,
    pub is_trade: bool,
    pub direction: i8,
    pub is_live: bool,
    pub provider_source: Option<String>,
    pub volume_basis: String,
    pub price: f64,
    pub ts_ms: i64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub volume: Option<f64>,
    pub vol24: Option<f64>,
    pub chg24: Option<f64>,
    pub hi24: Option<f64>,
    pub lo24: Option<f64>,
    pub recv_ts_ms: Option<i64>,
}

impl WirePriceTick {
    /// Converts this tick into the legacy JSON tick object used by `next_event()`.
    pub fn to_tick_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        map.insert("symbol".into(), serde_json::json!(self.symbol));
        map.insert("price".into(), serde_json::json!(self.price));
        map.insert("timestamp_ms".into(), serde_json::json!(self.ts_ms));
        map.insert("source".into(), serde_json::json!("market_data"));
        map.insert("volume_basis".into(), serde_json::json!(self.volume_basis));
        if let Some(ref src) = self.provider_source {
            map.insert("provider_source".into(), serde_json::json!(src));
        }
        if let Some(bid) = self.bid {
            map.insert("bid".into(), serde_json::json!(bid));
        }
        if let Some(ask) = self.ask {
            map.insert("ask".into(), serde_json::json!(ask));
        }
        if let Some(vol) = self.volume {
            map.insert("quantity".into(), serde_json::json!(vol));
            map.insert("volume".into(), serde_json::json!(vol));
        }
        if let Some(v24) = self.vol24 {
            map.insert("volume_24h".into(), serde_json::json!(v24));
        }
        if let Some(c24) = self.chg24 {
            map.insert("change_24h_pct".into(), serde_json::json!(c24));
        }
        if let Some(h24) = self.hi24 {
            map.insert("high_24h".into(), serde_json::json!(h24));
        }
        if let Some(l24) = self.lo24 {
            map.insert("low_24h".into(), serde_json::json!(l24));
        }
        if self.direction > 0 {
            map.insert("is_buyer_maker".into(), serde_json::json!(false));
        } else if self.direction < 0 {
            map.insert("is_buyer_maker".into(), serde_json::json!(true));
        }
        if let Some(recv) = self.recv_ts_ms {
            map.insert("received_at_ms".into(), serde_json::json!(recv));
        }
        serde_json::Value::Object(map)
    }

    pub fn to_legacy_event_json(&self) -> serde_json::Value {
        let event = if self.is_trade {
            "market.trade"
        } else {
            "market.price"
        };
        serde_json::json!({
            "event": event,
            "channel": "market_data",
            "stream": format!("market_data:{}", self.symbol),
            "data": { "tick": self.to_tick_json() }
        })
    }
}

/// Decoded OHLCV candle update.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireCandle {
    pub symbol_id: u16,
    pub symbol: String,
    pub resolution: String,
    pub closed: bool,
    pub corrected: bool,
    pub sequence: u64,
    pub bucket_start_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub tick_count: u32,
}

impl WireCandle {
    pub fn to_legacy_event_json(&self) -> serde_json::Value {
        serde_json::json!({
            "event": "market.candle",
            "channel": "market_data",
            "stream": format!("market_data:{}", self.symbol),
            "data": {
                "symbol": self.symbol,
                "resolution": self.resolution,
                "closed": self.closed,
                "corrected": self.corrected,
                "sequence": self.sequence,
                "bucket_start_ms": self.bucket_start_ms,
                "open": self.open,
                "high": self.high,
                "low": self.low,
                "close": self.close,
                "volume": self.volume,
                "tick_count": self.tick_count
            }
        })
    }
}

/// Single orderbook price level.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WireOrderBookLevel {
    pub price: f64,
    pub size: f64,
}

/// Decoded L2 orderbook snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireOrderBook {
    pub symbol_id: u16,
    pub symbol: String,
    pub venue: String,
    pub instrument_type: String,
    pub synthetic: bool,
    pub is_live: bool,
    pub source_ts_ms: i64,
    pub recv_ts_ms: i64,
    pub bids: Vec<WireOrderBookLevel>,
    pub asks: Vec<WireOrderBookLevel>,
}

impl WireOrderBook {
    pub fn to_book_json(&self) -> serde_json::Value {
        let bids: Vec<_> = self
            .bids
            .iter()
            .map(|l| serde_json::json!({"price": l.price, "size": l.size}))
            .collect();
        let asks: Vec<_> = self
            .asks
            .iter()
            .map(|l| serde_json::json!({"price": l.price, "size": l.size}))
            .collect();
        serde_json::json!({
            "symbol": self.symbol,
            "venue": self.venue,
            "instrument_type": self.instrument_type,
            "synthetic": self.synthetic,
            "is_live": self.is_live,
            "source_timestamp_ms": self.source_ts_ms,
            "received_at_ms": self.recv_ts_ms,
            "timestamp": self.source_ts_ms,
            "bids": bids,
            "asks": asks,
        })
    }

    pub fn to_legacy_event_json(&self) -> serde_json::Value {
        serde_json::json!({
            "event": "orderbook.snapshot",
            "channel": "orderbook",
            "stream": format!("orderbook:{}", self.symbol),
            "data": { "book": self.to_book_json() }
        })
    }
}

/// End-of-snapshot record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireSnapshotEnd {
    pub total_items: u32,
    pub snapshot_ts_ms: i64,
}

/// Record emitted by [`WireDecoder::decode_frame`].
#[derive(Debug, Clone, PartialEq)]
pub enum WireEvent {
    Tick(WirePriceTick),
    Candle(WireCandle),
    Orderbook(WireOrderBook),
    SnapshotEnd(WireSnapshotEnd),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    Truncated(usize),
    UnsupportedVersion(u8),
    InvalidSymbolId(u16),
    UnknownSymbolId(u16),
    InvalidSymbolLength(usize),
    InvalidUtf8,
    InvalidPayloadLength { msg_type: u8, len: usize },
    InvalidResolution(u8),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for WireError {}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WireError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(WireError::Truncated(self.pos))?;
        if end > self.bytes.len() {
            return Err(WireError::Truncated(self.pos));
        }
        let s = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, WireError> {
        let s = self.take(2)?;
        Ok(u16::from_le_bytes([s[0], s[1]]))
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        let s = self.take(8)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn i64(&mut self) -> Result<i64, WireError> {
        let s = self.take(8)?;
        Ok(i64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn f64(&mut self) -> Result<f64, WireError> {
        let s = self.take(8)?;
        Ok(f64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn opt_f64(&mut self) -> Result<Option<f64>, WireError> {
        let v = self.f64()?;
        Ok(v.is_finite().then_some(v))
    }
}

/// Stateful per-connection `OWB1` binary frame decoder.
#[derive(Debug, Default, Clone)]
pub struct WireDecoder {
    symbols: Vec<Option<String>>,
}

impl WireDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Resets the symbol dictionary (call on every WebSocket reconnect).
    pub fn reset(&mut self) {
        self.symbols.clear();
    }

    fn resolve_symbol(&self, symbol_id: u16) -> Result<String, WireError> {
        if symbol_id == 0 {
            return Err(WireError::InvalidSymbolId(0));
        }
        self.symbols
            .get(symbol_id as usize)
            .and_then(|s| s.clone())
            .ok_or(WireError::UnknownSymbolId(symbol_id))
    }

    pub fn symbol(&self, symbol_id: u16) -> Option<&str> {
        self.symbols.get(symbol_id as usize)?.as_deref()
    }

    /// Decodes an `OWB1` binary frame into typed [`WireEvent`] records.
    /// Unknown `msg_type` records are skipped cleanly for forward compatibility.
    pub fn decode_frame(&mut self, frame: &[u8]) -> Result<Vec<WireEvent>, WireError> {
        let mut outer = Cursor::new(frame);
        let version = outer.u8()?;
        if version != WIRE_VERSION {
            return Err(WireError::UnsupportedVersion(version));
        }
        let _frame_flags = outer.u8()?;
        let count = outer.u16()? as usize;
        let mut events = Vec::with_capacity(count);

        for _ in 0..count {
            let msg_type = outer.u8()?;
            let payload_len = outer.u16()? as usize;
            let payload = outer.take(payload_len)?;
            let mut cur = Cursor::new(payload);

            match msg_type {
                MSG_SYMBOL_DEF => {
                    let symbol_id = cur.u16()?;
                    if symbol_id == 0 {
                        return Err(WireError::InvalidSymbolId(0));
                    }
                    let _asset_class = cur.u8()?;
                    let sym_len = cur.u8()? as usize;
                    if sym_len == 0 || sym_len > MAX_SYMBOL_LEN {
                        return Err(WireError::InvalidSymbolLength(sym_len));
                    }
                    let sym = std::str::from_utf8(cur.take(sym_len)?)
                        .map_err(|_| WireError::InvalidUtf8)?
                        .to_owned();
                    let idx = symbol_id as usize;
                    if self.symbols.len() <= idx {
                        self.symbols.resize(idx + 1, None);
                    }
                    self.symbols[idx] = Some(sym);
                }
                MSG_PRICE_TICK => {
                    let symbol_id = cur.u16()?;
                    let symbol = self.resolve_symbol(symbol_id)?;
                    let flags = cur.u8()?;
                    let meta = cur.u8()?;
                    let price = cur.f64()?;
                    let ts_ms = cur.i64()?;
                    let dir_code = (flags & TICK_FLAG_DIR_MASK) >> TICK_FLAG_DIR_SHIFT;
                    let direction = match dir_code {
                        1 => 1,
                        2 => -1,
                        _ => 0,
                    };
                    let (bid, ask) = if flags & TICK_FLAG_HAS_BID_ASK != 0 {
                        (cur.opt_f64()?, cur.opt_f64()?)
                    } else {
                        (None, None)
                    };
                    let volume = if flags & TICK_FLAG_HAS_VOLUME != 0 {
                        cur.opt_f64()?
                    } else {
                        None
                    };
                    let (vol24, chg24, hi24, lo24) = if flags & TICK_FLAG_HAS_24H_STATS != 0 {
                        (
                            cur.opt_f64()?,
                            cur.opt_f64()?,
                            cur.opt_f64()?,
                            cur.opt_f64()?,
                        )
                    } else {
                        (None, None, None, None)
                    };
                    let recv_ts_ms = if flags & TICK_FLAG_HAS_RECV_TS != 0 {
                        Some(cur.i64()?)
                    } else {
                        None
                    };
                    events.push(WireEvent::Tick(WirePriceTick {
                        symbol_id,
                        symbol,
                        is_trade: flags & TICK_FLAG_IS_TRADE != 0,
                        direction,
                        is_live: flags & TICK_FLAG_IS_LIVE != 0,
                        provider_source: source_from_code(meta & 0x0F).map(str::to_owned),
                        volume_basis: volume_basis_from_code((meta & 0x30) >> 4).to_owned(),
                        price,
                        ts_ms,
                        bid,
                        ask,
                        volume,
                        vol24,
                        chg24,
                        hi24,
                        lo24,
                        recv_ts_ms,
                    }));
                }
                MSG_CANDLE_UPDATE => {
                    if payload.len() != CANDLE_PAYLOAD_LEN {
                        return Err(WireError::InvalidPayloadLength {
                            msg_type,
                            len: payload.len(),
                        });
                    }
                    let symbol_id = cur.u16()?;
                    let symbol = self.resolve_symbol(symbol_id)?;
                    let resolution = resolution_from_code(cur.u8()?)?.to_owned();
                    let flags = cur.u8()?;
                    events.push(WireEvent::Candle(WireCandle {
                        symbol_id,
                        symbol,
                        resolution,
                        closed: flags & CANDLE_FLAG_CLOSED != 0,
                        corrected: flags & CANDLE_FLAG_CORRECTED != 0,
                        sequence: cur.u64()?,
                        bucket_start_ms: cur.i64()?,
                        open: cur.f64()?,
                        high: cur.f64()?,
                        low: cur.f64()?,
                        close: cur.f64()?,
                        volume: cur.f64()?,
                        tick_count: cur.u32()?,
                    }));
                }
                MSG_ORDERBOOK_SNAPSHOT => {
                    if payload.len() < 22 {
                        return Err(WireError::InvalidPayloadLength {
                            msg_type,
                            len: payload.len(),
                        });
                    }
                    let symbol_id = cur.u16()?;
                    let symbol = self.resolve_symbol(symbol_id)?;
                    let venue = venue_from_code(cur.u8()?).to_owned();
                    let flags = cur.u8()?;
                    let source_ts_ms = cur.i64()?;
                    let recv_ts_ms = cur.i64()?;
                    let bid_count = cur.u8()? as usize;
                    let ask_count = cur.u8()? as usize;
                    let expected = 22 + (bid_count + ask_count) * 16;
                    if payload.len() != expected {
                        return Err(WireError::InvalidPayloadLength {
                            msg_type,
                            len: payload.len(),
                        });
                    }
                    let mut bids = Vec::with_capacity(bid_count);
                    for _ in 0..bid_count {
                        bids.push(WireOrderBookLevel {
                            price: cur.f64()?,
                            size: cur.f64()?,
                        });
                    }
                    let mut asks = Vec::with_capacity(ask_count);
                    for _ in 0..ask_count {
                        asks.push(WireOrderBookLevel {
                            price: cur.f64()?,
                            size: cur.f64()?,
                        });
                    }
                    events.push(WireEvent::Orderbook(WireOrderBook {
                        symbol_id,
                        symbol,
                        venue,
                        instrument_type: instrument_type_from_code(
                            (flags & BOOK_FLAG_INST_MASK) >> BOOK_FLAG_INST_SHIFT,
                        )
                        .to_owned(),
                        synthetic: flags & BOOK_FLAG_SYNTHETIC != 0,
                        is_live: flags & BOOK_FLAG_IS_LIVE != 0,
                        source_ts_ms,
                        recv_ts_ms,
                        bids,
                        asks,
                    }));
                }
                MSG_SNAPSHOT_END => {
                    if payload.len() != SNAPSHOT_END_PAYLOAD_LEN {
                        return Err(WireError::InvalidPayloadLength {
                            msg_type,
                            len: payload.len(),
                        });
                    }
                    events.push(WireEvent::SnapshotEnd(WireSnapshotEnd {
                        total_items: cur.u32()?,
                        snapshot_ts_ms: cur.i64()?,
                    }));
                }
                _ => {
                    // Forward-compatible skip.
                }
            }
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn decodes_golden_v1_batched_frame() {
        const BATCH_HEX: &str = "010105000110000100040c425443555344545f504552500254000100fb1300000000448ff740006572639b01000000000000408ff74000000000488ff740000000000000c03f000000000c24fe4000000000000004400000000080aef7400000000000f3f6402a6572639b010000034000010001010700000000000000006572639b010000000000000089f740000000008095f74000000000e085f74000000000448ff7400000000000404540780000000456000100010a0a6572639b010000196572639b010000020200000000408ff740000000000000f83f00000000388ff740000000000000024000000000488ff740000000000000f03f00000000508ff7400000000000000e40050c00ec040000646572639b010000";
        let mut decoder = WireDecoder::new();
        let events = decoder.decode_frame(&from_hex(BATCH_HEX)).unwrap();
        assert_eq!(events.len(), 4);

        match &events[0] {
            WireEvent::Tick(t) => {
                assert_eq!(t.symbol, "BTCUSDT_PERP");
                assert!(t.is_trade);
                assert_eq!(t.direction, 1);
                assert!(t.is_live);
                assert_eq!(t.provider_source.as_deref(), Some("binance_futures"));
                assert_eq!(t.volume_basis, "trade");
                assert_eq!(t.price, 96500.25);
                assert_eq!(t.bid, Some(96500.0));
                assert_eq!(t.ask, Some(96500.5));
                assert_eq!(t.volume, Some(0.125));
                assert_eq!(t.vol24, Some(123456.75));
                assert_eq!(t.chg24, Some(2.5));
                assert_eq!(t.hi24, Some(97000.0));
                assert_eq!(t.lo24, Some(94000.0));
                assert_eq!(t.recv_ts_ms, Some(1_766_900_000_042));
                assert_eq!(t.to_legacy_event_json()["event"], "market.trade");
            }
            other => panic!("expected tick, got {other:?}"),
        }

        match &events[1] {
            WireEvent::Candle(c) => {
                assert_eq!(c.symbol, "BTCUSDT_PERP");
                assert_eq!(c.resolution, "1m");
                assert!(c.closed);
                assert!(!c.corrected);
                assert_eq!(c.sequence, 7);
                assert_eq!(c.close, 96500.25);
                assert_eq!(c.tick_count, 120);
            }
            other => panic!("expected candle, got {other:?}"),
        }

        match &events[2] {
            WireEvent::Orderbook(ob) => {
                assert_eq!(ob.symbol, "BTCUSDT_PERP");
                assert_eq!(ob.venue, "BINANCE");
                assert_eq!(ob.instrument_type, "PERPETUAL");
                assert!(ob.is_live);
                assert!(!ob.synthetic);
                assert_eq!(ob.bids.len(), 2);
                assert_eq!(ob.asks.len(), 2);
                assert_eq!(ob.bids[0].price, 96500.0);
                assert_eq!(ob.asks[1].size, 3.75);
            }
            other => panic!("expected orderbook, got {other:?}"),
        }

        assert_eq!(
            events[3],
            WireEvent::SnapshotEnd(WireSnapshotEnd {
                total_items: 1260,
                snapshot_ts_ms: 1_766_900_000_100
            })
        );

        decoder.reset();
        assert_eq!(decoder.symbol(1), None);
    }

    #[test]
    fn appends_ws_encoding_params_safely() {
        assert_eq!(
            append_ws_encoding_params("wss://api.example/ws", WireEncoding::Binary, 0),
            "wss://api.example/ws?encoding=bin"
        );
        assert_eq!(
            append_ws_encoding_params("wss://api.example/ws?foo=1", WireEncoding::Binary, 16),
            "wss://api.example/ws?foo=1&encoding=bin&batch_ms=16"
        );
        assert_eq!(
            append_ws_encoding_params("wss://api.example/ws", WireEncoding::Json, 16),
            "wss://api.example/ws"
        );
    }

    #[test]
    fn decodes_obc1_golden_candles_v1_vectors() {
        let empty = from_hex("4f42433101000100000000000000000000000000004668699b01000000000000");
        let empty_page = decode_candles_obc1(&empty).unwrap();
        assert_eq!(empty_page.resolution, "1m");
        assert!(!empty_page.has_more);
        assert_eq!(empty_page.next_before_ms, None);
        assert!(empty_page.bars.is_empty());

        let page15 = from_hex("4f4243310103030002000000004668699b010000d93176699b01000000000000004668699b010000000000008431f740000000002841f74000000000402bf740000000005c39f7400000000000e05e40a00176699b010000000000005c39f74000000000804af74000000000c037f740000000008045f7400000000000105640");
        let decoded = decode_candles_obc1(&page15).unwrap();
        assert_eq!(decoded.resolution, "15m");
        assert!(decoded.has_more);
        assert!(decoded.live_stitched);
        assert!(!decoded.volume_is_tick_count);
        assert_eq!(decoded.next_before_ms, Some(1_767_000_000_000));
        assert_eq!(decoded.server_ts_ms, 1_767_000_912_345);
        assert_eq!(decoded.bars.len(), 2);
        assert_eq!(decoded.bars[0].open, 95_000.25);
        assert_eq!(decoded.bars[1].volume, 88.25);

        let page1d = from_hex("4f4243310104070001000000009467679b01000000f08d6c9b01000000000000009467679b0100000000000000b5a4400000000080e6a4400000000000a0a4400000000080d9a4400000000000407a40");
        let decoded1d = decode_candles_obc1(&page1d).unwrap();
        assert_eq!(decoded1d.resolution, "1D");
        assert!(decoded1d.volume_is_tick_count);
        assert_eq!(decoded1d.bars[0].close, 2_668.75);

        assert!(decode_candles_obc1(&page15[..20]).is_err());
        assert!(decode_candles_obc1(&page15[..page15.len() - 1]).is_err());
        let mut bad = page15.clone();
        bad[0] = b'X';
        assert!(decode_candles_obc1(&bad).is_err());
    }
}

/// Media type negotiated for `OBC1` compact binary candlestick history.
pub const OBC1_MEDIA_TYPE: &str = "application/vnd.orpia.candles.v1+octet-stream";
const OBC1_MAGIC: &[u8; 4] = b"OBC1";
const OBC1_VERSION: u8 = 1;
const OBC1_HEADER_LEN: usize = 32;
const OBC1_RECORD_LEN: usize = 48;
const OBC1_MAX_BARS: usize = 50_000;
const OBC1_FLAG_HAS_MORE: u8 = 0x01;
const OBC1_FLAG_LIVE_STITCHED: u8 = 0x02;
const OBC1_FLAG_VOLUME_TICK_COUNT: u8 = 0x04;

/// Single OHLCV bar decoded from `OBC1` binary or JSON history responses.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WireCandleHistoryBar {
    pub time_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// Paginated candlestick history decoded from `OBC1` binary or JSON fallback.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireCandleHistoryPage {
    pub resolution: String,
    pub has_more: bool,
    pub live_stitched: bool,
    pub volume_is_tick_count: bool,
    pub next_before_ms: Option<i64>,
    pub server_ts_ms: i64,
    pub bars: Vec<WireCandleHistoryBar>,
}

fn obc1_resolution_str(code: u8) -> Result<&'static str, String> {
    match code {
        1 => Ok("1m"),
        2 => Ok("5m"),
        3 => Ok("15m"),
        4 => Ok("30m"),
        5 => Ok("1h"),
        6 => Ok("4h"),
        7 => Ok("1D"),
        8 => Ok("1W"),
        other => Err(format!("invalid OBC1 resolution code: {other}")),
    }
}

fn normalize_history_ts_ms(raw: i64) -> i64 {
    if raw > 0 && raw < 100_000_000_000 {
        raw.saturating_mul(1000)
    } else {
        raw
    }
}

fn val_f64(value: &serde_json::Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_i64().map(|n| n as f64))
        .or_else(|| value.as_u64().map(|n| n as f64))
        .or_else(|| value.as_str()?.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite())
}

fn val_i64(value: &serde_json::Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_f64().filter(|v| v.is_finite()).map(|v| v as i64))
        .or_else(|| value.as_str()?.trim().parse::<i64>().ok())
}

/// Decodes and validates an `OBC1` binary candlestick history buffer.
pub fn decode_candles_obc1(buf: &[u8]) -> Result<WireCandleHistoryPage, String> {
    if buf.len() < OBC1_HEADER_LEN {
        return Err("OBC1 payload shorter than 32-byte header".into());
    }
    if &buf[0..4] != OBC1_MAGIC {
        return Err("invalid OBC1 magic prefix".into());
    }
    let version = buf[4];
    if version != OBC1_VERSION {
        return Err(format!("unsupported OBC1 version: {version}"));
    }
    let flags = buf[5];
    let resolution = obc1_resolution_str(buf[6])?.to_owned();
    let count = u32::from_le_bytes(buf[8..12].try_into().unwrap()) as usize;
    if count > OBC1_MAX_BARS {
        return Err(format!(
            "OBC1 bar count {count} exceeds maximum {OBC1_MAX_BARS}"
        ));
    }
    let expected = count
        .checked_mul(OBC1_RECORD_LEN)
        .and_then(|n| n.checked_add(OBC1_HEADER_LEN))
        .ok_or_else(|| "OBC1 length overflow".to_string())?;
    if buf.len() != expected {
        return Err(format!(
            "OBC1 length mismatch: expected {expected} bytes, got {}",
            buf.len()
        ));
    }

    let raw_next_before = i64::from_le_bytes(buf[12..20].try_into().unwrap());
    let server_ts_ms = i64::from_le_bytes(buf[20..28].try_into().unwrap());
    let mut bars = Vec::with_capacity(count);
    let mut offset = OBC1_HEADER_LEN;
    for _ in 0..count {
        let bar = WireCandleHistoryBar {
            time_ms: i64::from_le_bytes(buf[offset..offset + 8].try_into().unwrap()),
            open: f64::from_le_bytes(buf[offset + 8..offset + 16].try_into().unwrap()),
            high: f64::from_le_bytes(buf[offset + 16..offset + 24].try_into().unwrap()),
            low: f64::from_le_bytes(buf[offset + 24..offset + 32].try_into().unwrap()),
            close: f64::from_le_bytes(buf[offset + 32..offset + 40].try_into().unwrap()),
            volume: f64::from_le_bytes(buf[offset + 40..offset + 48].try_into().unwrap()),
        };
        if !(bar.open.is_finite()
            && bar.high.is_finite()
            && bar.low.is_finite()
            && bar.close.is_finite()
            && bar.volume.is_finite())
        {
            return Err("OBC1 bar contains non-finite value".into());
        }
        bars.push(bar);
        offset += OBC1_RECORD_LEN;
    }

    Ok(WireCandleHistoryPage {
        resolution,
        has_more: flags & OBC1_FLAG_HAS_MORE != 0,
        live_stitched: flags & OBC1_FLAG_LIVE_STITCHED != 0,
        volume_is_tick_count: flags & OBC1_FLAG_VOLUME_TICK_COUNT != 0,
        next_before_ms: (raw_next_before > 0).then_some(raw_next_before),
        server_ts_ms,
        bars,
    })
}

impl WireCandleHistoryPage {
    /// Parses a legacy JSON history payload (`items`/`candles`/`data`/array) into a typed page.
    pub fn from_json_value(
        payload: &serde_json::Value,
        fallback_resolution: &str,
    ) -> Result<Self, String> {
        if let Some(err) = payload.get("error").filter(|v| !v.is_null()) {
            return Err(err
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| err.to_string()));
        }
        let rows = payload
            .as_array()
            .map(Vec::as_slice)
            .or_else(|| {
                ["items", "candles", "data"]
                    .into_iter()
                    .find_map(|k| payload.get(k)?.as_array().map(Vec::as_slice))
            })
            .ok_or_else(|| "expected candle payload array or object".to_string())?;

        let mut bars = Vec::with_capacity(rows.len());
        let mut live_stitched = false;
        let mut volume_is_tick_count = false;
        for row in rows {
            let Some(raw_time) = row
                .get("time")
                .or_else(|| row.get("timestamp"))
                .and_then(val_i64)
            else {
                continue;
            };
            let time_ms = normalize_history_ts_ms(raw_time);
            let (Some(open), Some(high), Some(low), Some(close)) = (
                row.get("open").and_then(val_f64),
                row.get("high").and_then(val_f64),
                row.get("low").and_then(val_f64),
                row.get("close").and_then(val_f64),
            ) else {
                continue;
            };
            if time_ms <= 0 || open <= 0.0 || high <= 0.0 || low <= 0.0 || close <= 0.0 {
                continue;
            }
            let volume = row.get("volume").and_then(val_f64).unwrap_or(0.0).max(0.0);
            if row.get("source").and_then(serde_json::Value::as_str) == Some("live_buffer") {
                live_stitched = true;
            }
            if row.get("volume_basis").and_then(serde_json::Value::as_str) == Some("tick_count") {
                volume_is_tick_count = true;
            }
            bars.push(WireCandleHistoryBar {
                time_ms,
                open,
                high,
                low,
                close,
                volume,
            });
        }

        let resolution = payload
            .get("resolution")
            .or_else(|| payload.get("timeframe"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or(fallback_resolution)
            .to_owned();
        let has_more = payload
            .get("has_more")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let next_before_ms = payload
            .get("next_before")
            .and_then(val_i64)
            .map(normalize_history_ts_ms)
            .filter(|v| *v > 0);

        Ok(Self {
            resolution,
            has_more,
            live_stitched,
            volume_is_tick_count,
            next_before_ms,
            server_ts_ms: 0,
            bars,
        })
    }
}
