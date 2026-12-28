/**
 * Zero-dependency decoder for Orpia Wire Binary v1 (`OWB1`).
 * Matches `orpia-tickflow::wire` (`spec/golden-v1.json`) byte-for-byte.
 */

export type WireEncoding = "binary" | "json";

export const WIRE_VERSION = 0x01;
export const WS_SUBPROTOCOL = "orpia.v1.bin";
export const FRAME_HEADER_LEN = 4;
export const RECORD_HEADER_LEN = 3;

export const MSG_SYMBOL_DEF = 0x01;
export const MSG_PRICE_TICK = 0x02;
export const MSG_CANDLE_UPDATE = 0x03;
export const MSG_ORDERBOOK_SNAPSHOT = 0x04;
export const MSG_SNAPSHOT_END = 0x05;

const TICK_FLAG_IS_TRADE = 0x01;
const TICK_FLAG_DIR_MASK = 0x06;
const TICK_FLAG_DIR_SHIFT = 1;
const TICK_FLAG_HAS_BID_ASK = 0x08;
const TICK_FLAG_HAS_VOLUME = 0x10;
const TICK_FLAG_HAS_24H_STATS = 0x20;
const TICK_FLAG_IS_LIVE = 0x40;
const TICK_FLAG_HAS_RECV_TS = 0x80;

const CANDLE_FLAG_CLOSED = 0x01;
const CANDLE_FLAG_CORRECTED = 0x02;

const BOOK_FLAG_SYNTHETIC = 0x01;
const BOOK_FLAG_IS_LIVE = 0x02;
const BOOK_FLAG_INST_MASK = 0x0c;
const BOOK_FLAG_INST_SHIFT = 2;

const CANDLE_PAYLOAD_LEN = 64;
const SNAPSHOT_END_PAYLOAD_LEN = 12;

const SOURCE_NAMES: Readonly<Record<number, string>> = {
  1: "market_data",
  2: "binance_spot",
  3: "binance_futures",
  4: "ctrader_fix",
  5: "okx",
  6: "finnhub",
  7: "idx_realtime",
  8: "global_quotes",
  9: "options_feed",
};

const VOLUME_BASIS_NAMES: Readonly<Record<number, string>> = {
  0: "unknown",
  1: "trade",
  2: "unavailable",
};

const RESOLUTION_NAMES: Readonly<Record<number, string>> = {
  0: "1s",
  1: "1m",
  2: "5m",
  3: "15m",
  4: "1h",
  5: "4h",
  6: "1d",
};

const VENUE_NAMES: Readonly<Record<number, string>> = {
  0: "UNKNOWN",
  1: "BINANCE",
  2: "OKX",
  3: "IDX",
};

const INST_TYPE_NAMES: Readonly<Record<number, string>> = {
  0: "UNKNOWN",
  1: "SPOT",
  2: "PERPETUAL",
  3: "EQUITY",
};

export interface WireTick {
  symbolId: number;
  symbol: string;
  isTrade: boolean;
  direction: -1 | 0 | 1;
  isLive: boolean;
  provider_source?: string;
  volume_basis: string;
  price: number;
  timestamp: number;
  bid: number;
  ask: number;
  volume?: number;
  volume_24h?: number;
  change_24h_pct?: number;
  high_24h?: number;
  low_24h?: number;
  received_at_ms?: number;
}

export interface WireCandle {
  symbolId: number;
  symbol: string;
  resolution: string;
  closed: boolean;
  corrected: boolean;
  sequence: number;
  bucketStartMs: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  tickCount: number;
}

export interface WireOrderBookLevel {
  price: number;
  size: number;
}

export interface WireOrderBook {
  symbolId: number;
  symbol: string;
  venue: string;
  instrumentType: string;
  synthetic: boolean;
  isLive: boolean;
  sourceTimestampMs: number;
  receivedAtMs: number;
  bids: WireOrderBookLevel[];
  asks: WireOrderBookLevel[];
}

export type WireDecodedEvent =
  | { kind: "tick"; tick: WireTick }
  | { kind: "candle"; candle: WireCandle }
  | { kind: "orderbook"; orderbook: WireOrderBook }
  | { kind: "snapshot_end"; totalItems: number; snapshotTsMs: number };

const textDecoder = new TextDecoder();

export function toUint8Array(raw: unknown): Uint8Array | null {
  if (raw instanceof Uint8Array) return raw;
  if (raw instanceof ArrayBuffer) return new Uint8Array(raw);
  if (ArrayBuffer.isView(raw)) {
    return new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
  }
  return null;
}

export function isOwb1Frame(bytes: Uint8Array): boolean {
  return bytes.byteLength >= FRAME_HEADER_LEN && bytes[0] === WIRE_VERSION;
}

export function appendWireParams(
  wsUrl: string,
  encoding: WireEncoding = "binary",
  batchMs = 0
): string {
  if (encoding === "json") return wsUrl;
  const query = wsUrl.includes("?") ? wsUrl.slice(wsUrl.indexOf("?") + 1) : "";
  const parts = query ? query.split("&").filter(Boolean) : [];
  let next = wsUrl;
  if (!parts.some((p) => p.startsWith("encoding="))) {
    next += (next.includes("?") ? "&" : "?") + "encoding=bin";
  }
  const clamped = Math.max(0, Math.min(250, Math.floor(batchMs)));
  if (clamped > 0 && !parts.some((p) => p.startsWith("batch_ms="))) {
    next += `&batch_ms=${clamped}`;
  }
  return next;
}

function readI64AsNumber(view: DataView, offset: number): number {
  const lo = view.getUint32(offset, true);
  const hi = view.getInt32(offset + 4, true);
  return hi * 4294967296 + lo;
}

function readU64AsNumber(view: DataView, offset: number): number {
  const lo = view.getUint32(offset, true);
  const hi = view.getUint32(offset + 4, true);
  return hi * 4294967296 + lo;
}

function finiteOrUndefined(v: number): number | undefined {
  return Number.isFinite(v) ? v : undefined;
}

export class WireDecoder {
  private readonly symbols: Array<string | undefined> = [];

  public reset(): void {
    this.symbols.length = 0;
  }

  public getSymbol(symbolId: number): string | undefined {
    return this.symbols[symbolId];
  }

  public decodeFrame(bytes: Uint8Array): WireDecodedEvent[] {
    if (bytes.byteLength < FRAME_HEADER_LEN) {
      throw new Error(`OWB1 frame truncated: ${bytes.byteLength} bytes`);
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const version = view.getUint8(0);
    if (version !== WIRE_VERSION) {
      throw new Error(`Unsupported OWB1 wire version: 0x${version.toString(16)}`);
    }
    const recordCount = view.getUint16(2, true);
    const out: WireDecodedEvent[] = [];
    let offset = FRAME_HEADER_LEN;

    for (let i = 0; i < recordCount; i++) {
      if (offset + RECORD_HEADER_LEN > bytes.byteLength) {
        throw new Error(`OWB1 record header truncated at ${offset}`);
      }
      const msgType = view.getUint8(offset);
      const payloadLen = view.getUint16(offset + 1, true);
      offset += RECORD_HEADER_LEN;
      const payloadEnd = offset + payloadLen;
      if (payloadEnd > bytes.byteLength) {
        throw new Error(`OWB1 payload truncated at ${offset}`);
      }

      switch (msgType) {
        case MSG_SYMBOL_DEF: {
          if (payloadLen < 4) throw new Error("Invalid SYMBOL_DEF length");
          const symbolId = view.getUint16(offset, true);
          const symLen = view.getUint8(offset + 3);
          if (symbolId === 0 || 4 + symLen > payloadLen) {
            throw new Error("Invalid SYMBOL_DEF body");
          }
          const sym = textDecoder.decode(bytes.subarray(offset + 4, offset + 4 + symLen));
          this.symbols[symbolId] = sym;
          break;
        }
        case MSG_PRICE_TICK: {
          if (payloadLen < 20) throw new Error("Invalid PRICE_TICK length");
          let p = offset;
          const symbolId = view.getUint16(p, true);
          p += 2;
          const symbol = this.symbols[symbolId];
          if (!symbol) throw new Error(`Unknown OWB1 symbol_id: ${symbolId}`);
          const flags = view.getUint8(p++);
          const meta = view.getUint8(p++);
          const price = view.getFloat64(p, true);
          p += 8;
          const tsMs = readI64AsNumber(view, p);
          p += 8;

          let bid = price;
          let ask = price;
          if (flags & TICK_FLAG_HAS_BID_ASK) {
            const rawBid = view.getFloat64(p, true);
            const rawAsk = view.getFloat64(p + 8, true);
            p += 16;
            if (Number.isFinite(rawBid)) bid = rawBid;
            if (Number.isFinite(rawAsk)) ask = rawAsk;
          }
          let volume: number | undefined;
          if (flags & TICK_FLAG_HAS_VOLUME) {
            volume = finiteOrUndefined(view.getFloat64(p, true));
            p += 8;
          }
          let volume_24h: number | undefined;
          let change_24h_pct: number | undefined;
          let high_24h: number | undefined;
          let low_24h: number | undefined;
          if (flags & TICK_FLAG_HAS_24H_STATS) {
            volume_24h = finiteOrUndefined(view.getFloat64(p, true));
            change_24h_pct = finiteOrUndefined(view.getFloat64(p + 8, true));
            high_24h = finiteOrUndefined(view.getFloat64(p + 16, true));
            low_24h = finiteOrUndefined(view.getFloat64(p + 24, true));
            p += 32;
          }
          let received_at_ms: number | undefined;
          if (flags & TICK_FLAG_HAS_RECV_TS) {
            received_at_ms = readI64AsNumber(view, p);
            p += 8;
          }

          const dirCode = (flags & TICK_FLAG_DIR_MASK) >> TICK_FLAG_DIR_SHIFT;
          const direction: -1 | 0 | 1 = dirCode === 1 ? 1 : dirCode === 2 ? -1 : 0;
          const tick: WireTick = {
            symbolId,
            symbol,
            isTrade: (flags & TICK_FLAG_IS_TRADE) !== 0,
            direction,
            isLive: (flags & TICK_FLAG_IS_LIVE) !== 0,
            provider_source: SOURCE_NAMES[meta & 0x0f],
            volume_basis: VOLUME_BASIS_NAMES[(meta & 0x30) >> 4] ?? "unknown",
            price,
            timestamp: tsMs,
            bid,
            ask,
            volume,
            volume_24h,
            change_24h_pct,
            high_24h,
            low_24h,
            received_at_ms,
          };
          out.push({ kind: "tick", tick });
          break;
        }
        case MSG_CANDLE_UPDATE: {
          if (payloadLen !== CANDLE_PAYLOAD_LEN) {
            throw new Error(`Invalid CANDLE_UPDATE length: ${payloadLen}`);
          }
          let p = offset;
          const symbolId = view.getUint16(p, true);
          p += 2;
          const symbol = this.symbols[symbolId];
          if (!symbol) throw new Error(`Unknown OWB1 symbol_id: ${symbolId}`);
          const resCode = view.getUint8(p++);
          const resolution = RESOLUTION_NAMES[resCode];
          if (!resolution) throw new Error(`Invalid OWB1 resolution code: ${resCode}`);
          const flags = view.getUint8(p++);
          const sequence = readU64AsNumber(view, p);
          p += 8;
          const bucketStartMs = readI64AsNumber(view, p);
          p += 8;
          const open = view.getFloat64(p, true);
          const high = view.getFloat64(p + 8, true);
          const low = view.getFloat64(p + 16, true);
          const close = view.getFloat64(p + 24, true);
          const volume = view.getFloat64(p + 32, true);
          p += 40;
          const tickCount = view.getUint32(p, true);
          out.push({
            kind: "candle",
            candle: {
              symbolId,
              symbol,
              resolution,
              closed: (flags & CANDLE_FLAG_CLOSED) !== 0,
              corrected: (flags & CANDLE_FLAG_CORRECTED) !== 0,
              sequence,
              bucketStartMs,
              open,
              high,
              low,
              close,
              volume,
              tickCount,
            },
          });
          break;
        }
        case MSG_ORDERBOOK_SNAPSHOT: {
          if (payloadLen < 22) {
            throw new Error(`Invalid ORDERBOOK_SNAPSHOT length: ${payloadLen}`);
          }
          let p = offset;
          const symbolId = view.getUint16(p, true);
          p += 2;
          const symbol = this.symbols[symbolId];
          if (!symbol) throw new Error(`Unknown OWB1 symbol_id: ${symbolId}`);
          const venue = VENUE_NAMES[view.getUint8(p++)] ?? "UNKNOWN";
          const flags = view.getUint8(p++);
          const sourceTimestampMs = readI64AsNumber(view, p);
          p += 8;
          const receivedAtMs = readI64AsNumber(view, p);
          p += 8;
          const bidCount = view.getUint8(p++);
          const askCount = view.getUint8(p++);
          if (payloadLen !== 22 + (bidCount + askCount) * 16) {
            throw new Error(`Invalid ORDERBOOK_SNAPSHOT body size: ${payloadLen}`);
          }
          const bids: WireOrderBookLevel[] = [];
          for (let b = 0; b < bidCount; b++) {
            bids.push({ price: view.getFloat64(p, true), size: view.getFloat64(p + 8, true) });
            p += 16;
          }
          const asks: WireOrderBookLevel[] = [];
          for (let a = 0; a < askCount; a++) {
            asks.push({ price: view.getFloat64(p, true), size: view.getFloat64(p + 8, true) });
            p += 16;
          }
          out.push({
            kind: "orderbook",
            orderbook: {
              symbolId,
              symbol,
              venue,
              instrumentType:
                INST_TYPE_NAMES[(flags & BOOK_FLAG_INST_MASK) >> BOOK_FLAG_INST_SHIFT] ?? "UNKNOWN",
              synthetic: (flags & BOOK_FLAG_SYNTHETIC) !== 0,
              isLive: (flags & BOOK_FLAG_IS_LIVE) !== 0,
              sourceTimestampMs,
              receivedAtMs,
              bids,
              asks,
            },
          });
          break;
        }
        case MSG_SNAPSHOT_END: {
          if (payloadLen !== SNAPSHOT_END_PAYLOAD_LEN) {
            throw new Error(`Invalid SNAPSHOT_END length: ${payloadLen}`);
          }
          out.push({
            kind: "snapshot_end",
            totalItems: view.getUint32(offset, true),
            snapshotTsMs: readI64AsNumber(view, offset + 4),
          });
          break;
        }
        default:
          // Forward-compatible skip via payloadEnd.
          break;
      }

      offset = payloadEnd;
    }

    return out;
  }
}

export const OBC1_MEDIA_TYPE = "application/vnd.orpia.candles.v1+octet-stream";
const OBC1_VERSION = 1;
const OBC1_HEADER_LEN = 32;
const OBC1_RECORD_LEN = 48;
const OBC1_MAX_BARS = 50_000;
const OBC1_FLAG_HAS_MORE = 0x01;
const OBC1_FLAG_LIVE_STITCHED = 0x02;
const OBC1_FLAG_VOLUME_TICK_COUNT = 0x04;

const OBC1_RESOLUTIONS: Record<number, string> = {
  1: "1m",
  2: "5m",
  3: "15m",
  4: "30m",
  5: "1h",
  6: "4h",
  7: "1D",
  8: "1W",
};

export interface Obc1CandleBar {
  timeMs: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

export interface Obc1CandlePage {
  resolution: string;
  hasMore: boolean;
  liveStitched: boolean;
  volumeIsTickCount: boolean;
  nextBeforeMs: number | null;
  serverTsMs: number;
  bars: Obc1CandleBar[];
}

/**
 * Decodes an `OBC1` little-endian binary candlestick history payload without `BigInt` overhead
 * (safe for browser and React Native Hermes `DataView`).
 */
export function decodeCandlesObc1(input: ArrayBuffer | Uint8Array): Obc1CandlePage {
  const bytes =
    input instanceof Uint8Array
      ? input
      : new Uint8Array(input);
  if (bytes.byteLength < OBC1_HEADER_LEN) {
    throw new Error("OBC1 payload shorter than 32-byte header");
  }
  if (
    bytes[0] !== 0x4f ||
    bytes[1] !== 0x42 ||
    bytes[2] !== 0x43 ||
    bytes[3] !== 0x31
  ) {
    throw new Error("Invalid OBC1 magic prefix");
  }
  const version = bytes[4];
  if (version !== OBC1_VERSION) {
    throw new Error(`Unsupported OBC1 version: ${version}`);
  }
  const flags = bytes[5];
  const resolution = OBC1_RESOLUTIONS[bytes[6]];
  if (!resolution) {
    throw new Error(`Invalid OBC1 resolution code: ${bytes[6]}`);
  }

  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const count = view.getUint32(8, true);
  if (count > OBC1_MAX_BARS) {
    throw new Error(`OBC1 bar count ${count} exceeds maximum ${OBC1_MAX_BARS}`);
  }
  const expectedLen = OBC1_HEADER_LEN + count * OBC1_RECORD_LEN;
  if (bytes.byteLength !== expectedLen) {
    throw new Error(`OBC1 length mismatch: expected ${expectedLen} bytes, got ${bytes.byteLength}`);
  }

  const rawNextBefore = readI64AsNumber(view, 12);
  const serverTsMs = readI64AsNumber(view, 20);
  const bars: Obc1CandleBar[] = new Array(count);
  let offset = OBC1_HEADER_LEN;
  for (let i = 0; i < count; i++) {
    const timeMs = readI64AsNumber(view, offset);
    const open = view.getFloat64(offset + 8, true);
    const high = view.getFloat64(offset + 16, true);
    const low = view.getFloat64(offset + 24, true);
    const close = view.getFloat64(offset + 32, true);
    const volume = view.getFloat64(offset + 40, true);
    if (
      !Number.isFinite(open) ||
      !Number.isFinite(high) ||
      !Number.isFinite(low) ||
      !Number.isFinite(close) ||
      !Number.isFinite(volume)
    ) {
      throw new Error("OBC1 bar contains non-finite numeric value");
    }
    bars[i] = { timeMs, open, high, low, close, volume };
    offset += OBC1_RECORD_LEN;
  }

  return {
    resolution,
    hasMore: (flags & OBC1_FLAG_HAS_MORE) !== 0,
    liveStitched: (flags & OBC1_FLAG_LIVE_STITCHED) !== 0,
    volumeIsTickCount: (flags & OBC1_FLAG_VOLUME_TICK_COUNT) !== 0,
    nextBeforeMs: rawNextBefore > 0 ? rawNextBefore : null,
    serverTsMs,
    bars,
  };
}
