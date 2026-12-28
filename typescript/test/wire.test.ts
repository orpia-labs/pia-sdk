import { describe, expect, it } from "bun:test";
import { resolveConfig } from "../src/config";
import { RealtimeClient } from "../src/realtime/socket";
import {
  appendWireParams,
  decodeCandlesObc1,
  isOwb1Frame,
  WireDecoder,
} from "../src/realtime/wire";

const BATCH_HEX =
  "010105000110000100040c425443555344545f504552500254000100fb1300000000448ff740006572639b01000000000000408ff74000000000488ff740000000000000c03f000000000c24fe4000000000000004400000000080aef7400000000000f3f6402a6572639b010000034000010001010700000000000000006572639b010000000000000089f740000000008095f74000000000e085f74000000000448ff7400000000000404540780000000456000100010a0a6572639b010000196572639b010000020200000000408ff740000000000000f83f00000000388ff740000000000000024000000000488ff740000000000000f03f00000000508ff7400000000000000e40050c00ec040000646572639b010000";

function fromHex(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

describe("OWB1 binary wire decoder", () => {
  it("decodes golden v1 batched frame identically to Rust", () => {
    const bytes = fromHex(BATCH_HEX);
    expect(isOwb1Frame(bytes)).toBe(true);
    const decoder = new WireDecoder();
    const events = decoder.decodeFrame(bytes);
    expect(events).toHaveLength(4);

    const tick = events[0];
    expect(tick.kind).toBe("tick");
    if (tick.kind === "tick") {
      expect(tick.tick.symbol).toBe("BTCUSDT_PERP");
      expect(tick.tick.isTrade).toBe(true);
      expect(tick.tick.direction).toBe(1);
      expect(tick.tick.isLive).toBe(true);
      expect(tick.tick.provider_source).toBe("binance_futures");
      expect(tick.tick.volume_basis).toBe("trade");
      expect(tick.tick.price).toBe(96500.25);
      expect(tick.tick.bid).toBe(96500.0);
      expect(tick.tick.ask).toBe(96500.5);
      expect(tick.tick.volume).toBe(0.125);
      expect(tick.tick.volume_24h).toBe(123456.75);
      expect(tick.tick.change_24h_pct).toBe(2.5);
      expect(tick.tick.high_24h).toBe(97000.0);
      expect(tick.tick.low_24h).toBe(94000.0);
      expect(tick.tick.received_at_ms).toBe(1766900000042);
    }

    const candle = events[1];
    expect(candle.kind).toBe("candle");
    if (candle.kind === "candle") {
      expect(candle.candle.symbol).toBe("BTCUSDT_PERP");
      expect(candle.candle.resolution).toBe("1m");
      expect(candle.candle.closed).toBe(true);
      expect(candle.candle.sequence).toBe(7);
      expect(candle.candle.close).toBe(96500.25);
      expect(candle.candle.tickCount).toBe(120);
    }

    const ob = events[2];
    expect(ob.kind).toBe("orderbook");
    if (ob.kind === "orderbook") {
      expect(ob.orderbook.symbol).toBe("BTCUSDT_PERP");
      expect(ob.orderbook.venue).toBe("BINANCE");
      expect(ob.orderbook.instrumentType).toBe("PERPETUAL");
      expect(ob.orderbook.bids).toHaveLength(2);
      expect(ob.orderbook.asks[1].size).toBe(3.75);
    }

    expect(events[3]).toEqual({
      kind: "snapshot_end",
      totalItems: 1260,
      snapshotTsMs: 1766900000100,
    });

    decoder.reset();
    expect(decoder.getSymbol(1)).toBeUndefined();
  });

  it("appends encoding params safely without overriding existing query", () => {
    expect(appendWireParams("wss://api.example/ws", "binary", 0)).toBe(
      "wss://api.example/ws?encoding=bin"
    );
    expect(appendWireParams("wss://api.example/ws?foo=1", "binary", 16)).toBe(
      "wss://api.example/ws?foo=1&encoding=bin&batch_ms=16"
    );
    expect(appendWireParams("wss://api.example/ws", "json", 16)).toBe(
      "wss://api.example/ws"
    );
  });

  it("dispatches binary ticks, candles, and orderbooks via RealtimeClient", async () => {
    const sockets: any[] = [];
    class FakeWs {
      readyState = 1;
      binaryType = "blob";
      onopen: (() => void) | null = null;
      onmessage: ((e: { data: any }) => void) | null = null;
      onclose: ((e: any) => void) | null = null;
      onerror: ((e: any) => void) | null = null;
      constructor(public url: string) {
        sockets.push(this);
        setTimeout(() => this.onopen?.(), 5);
      }
      send(_data: string) {}
      close() {
        this.readyState = 3;
      }
    }

    const config = resolveConfig({
      apiKey: "test_key",
      wsEncoding: "binary",
      wsBatchMs: 16,
      WebSocket: FakeWs as any,
    });
    const client = new RealtimeClient(config);
    const ticks: any[] = [];
    const candles: any[] = [];
    const books: any[] = [];
    client.on("tick", (t) => ticks.push(t));
    client.on("candle", (c) => candles.push(c));
    client.on("orderbook", (b) => books.push(b));

    client.connect();
    await new Promise((r) => setTimeout(r, 20));
    const ws = sockets[0];
    expect(ws.url).toContain("encoding=bin");
    expect(ws.url).toContain("batch_ms=16");
    expect(ws.binaryType).toBe("arraybuffer");

    ws.onmessage({ data: JSON.stringify({ event: "authenticated", data: { encoding: "bin" } }) });
    ws.onmessage({ data: fromHex(BATCH_HEX).buffer });

    expect(ticks).toHaveLength(1);
    expect(ticks[0].symbol).toBe("BTCUSDT_PERP");
    expect(candles).toHaveLength(1);
    expect(books).toHaveLength(1);
    client.disconnect();
  });

  it("decodes OBC1 golden candles v1 vectors", () => {
    const empty = decodeCandlesObc1(
      fromHex("4f42433101000100000000000000000000000000004668699b01000000000000")
    );
    expect(empty.resolution).toBe("1m");
    expect(empty.hasMore).toBe(false);
    expect(empty.nextBeforeMs).toBeNull();
    expect(empty.bars).toHaveLength(0);

    const page15 = decodeCandlesObc1(
      fromHex(
        "4f4243310103030002000000004668699b010000d93176699b01000000000000004668699b010000000000008431f740000000002841f74000000000402bf740000000005c39f7400000000000e05e40a00176699b010000000000005c39f74000000000804af74000000000c037f740000000008045f7400000000000105640"
      )
    );
    expect(page15.resolution).toBe("15m");
    expect(page15.hasMore).toBe(true);
    expect(page15.liveStitched).toBe(true);
    expect(page15.volumeIsTickCount).toBe(false);
    expect(page15.nextBeforeMs).toBe(1767000000000);
    expect(page15.serverTsMs).toBe(1767000912345);
    expect(page15.bars).toHaveLength(2);
    expect(page15.bars[0].open).toBe(95000.25);
    expect(page15.bars[1].volume).toBe(88.25);

    const page1d = decodeCandlesObc1(
      fromHex(
        "4f4243310104070001000000009467679b01000000f08d6c9b01000000000000009467679b0100000000000000b5a4400000000080e6a4400000000000a0a4400000000080d9a4400000000000407a40"
      )
    );
    expect(page1d.resolution).toBe("1D");
    expect(page1d.volumeIsTickCount).toBe(true);
    expect(page1d.bars[0].close).toBe(2668.75);

    expect(() => decodeCandlesObc1(new Uint8Array(10))).toThrow();
  });
});
