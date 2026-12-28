"""Unit tests for OWB1 compact binary decoder matching Rust golden vectors."""

import json
import unittest

from pia import PiaConfig
from pia.realtime import AsyncRealtimeClient
from pia.wire import (
    OBC1_MEDIA_TYPE,
    WireCandle,
    WireDecoder,
    WireOrderBook,
    WireSnapshotEnd,
    WireTick,
    append_wire_params,
    decode_candles_obc1,
    is_owb1_frame,
)

BATCH_HEX = (
    "010105000110000100040c425443555344545f504552500254000100fb1300000000448ff740006572639b010000"
    "00000000408ff74000000000488ff740000000000000c03f000000000c24fe4000000000000004400000000080ae"
    "f7400000000000f3f6402a6572639b010000034000010001010700000000000000006572639b0100000000000000"
    "89f740000000008095f74000000000e085f74000000000448ff7400000000000404540780000000456000100010a"
    "0a6572639b010000196572639b010000020200000000408ff740000000000000f83f00000000388ff74000000000"
    "0000024000000000488ff740000000000000f03f00000000508ff7400000000000000e40050c00ec040000646572"
    "639b010000"
)


class TestOwb1WireDecoder(unittest.IsolatedAsyncioTestCase):
    def test_decodes_golden_v1_batched_frame(self):
        raw = bytes.fromhex(BATCH_HEX)
        self.assertTrue(is_owb1_frame(raw))
        decoder = WireDecoder()
        events = decoder.decode_frame(raw)
        self.assertEqual(len(events), 4)

        tick = events[0]
        self.assertIsInstance(tick, WireTick)
        self.assertEqual(tick.symbol, "BTCUSDT_PERP")
        self.assertTrue(tick.is_trade)
        self.assertEqual(tick.direction, 1)
        self.assertEqual(tick.provider_source, "binance_futures")
        self.assertEqual(tick.price, 96500.25)
        self.assertEqual(tick.received_at_ms, 1766900000042)

        candle = events[1]
        self.assertIsInstance(candle, WireCandle)
        self.assertEqual(candle.resolution, "1m")
        self.assertTrue(candle.closed)
        self.assertEqual(candle.sequence, 7)

        book = events[2]
        self.assertIsInstance(book, WireOrderBook)
        self.assertEqual(book.venue, "BINANCE")
        self.assertEqual(book.instrument_type, "PERPETUAL")
        self.assertEqual(len(book.bids), 2)
        self.assertEqual(book.asks[1].size, 3.75)

        end = events[3]
        self.assertIsInstance(end, WireSnapshotEnd)
        self.assertEqual(end.total_items, 1260)

        decoder.reset()
        self.assertIsNone(decoder.get_symbol(1))

    def test_append_wire_params(self):
        self.assertEqual(
            append_wire_params("wss://api.example/ws", "binary", 0),
            "wss://api.example/ws?encoding=bin",
        )
        self.assertEqual(
            append_wire_params("wss://api.example/ws?foo=1", "binary", 16),
            "wss://api.example/ws?foo=1&encoding=bin&batch_ms=16",
        )
        self.assertEqual(
            append_wire_params("wss://api.example/ws", "json", 16),
            "wss://api.example/ws",
        )

    async def test_async_realtime_client_dispatches_binary_frames(self):
        client = AsyncRealtimeClient(PiaConfig.resolve(api_key="synthetic_test_key"))
        ticks, candles, books = [], [], []
        client.on("tick", ticks.append)
        client.on("candle", candles.append)
        client.on("orderbook", books.append)
        await client._handle_raw_message(json.dumps({"event": "authenticated"}))
        await client._handle_raw_message(bytes.fromhex(BATCH_HEX))
        self.assertEqual(len(ticks), 1)
        self.assertEqual(ticks[0].symbol, "BTCUSDT_PERP")
        self.assertEqual(len(candles), 1)
        self.assertEqual(len(books), 1)

    def test_decodes_obc1_golden_candles_v1_vectors(self):
        empty = decode_candles_obc1(
            bytes.fromhex("4f42433101000100000000000000000000000000004668699b01000000000000")
        )
        self.assertEqual(empty.resolution, "1m")
        self.assertFalse(empty.has_more)
        self.assertIsNone(empty.next_before_ms)
        self.assertEqual(len(empty.bars), 0)

        page15_raw = bytes.fromhex(
            "4f4243310103030002000000004668699b010000d93176699b01000000000000004668699b0100000000"
            "00008431f740000000002841f74000000000402bf740000000005c39f7400000000000e05e40a0017669"
            "9b010000000000005c39f74000000000804af74000000000c037f740000000008045f740000000000010"
            "5640"
        )
        page15 = decode_candles_obc1(page15_raw)
        self.assertEqual(page15.resolution, "15m")
        self.assertTrue(page15.has_more)
        self.assertTrue(page15.live_stitched)
        self.assertFalse(page15.volume_is_tick_count)
        self.assertEqual(page15.next_before_ms, 1767000000000)
        self.assertEqual(page15.server_ts_ms, 1767000912345)
        self.assertEqual(len(page15.bars), 2)
        self.assertEqual(page15.bars[0].open, 95000.25)
        self.assertEqual(page15.bars[1].volume, 88.25)

        page1d = decode_candles_obc1(
            bytes.fromhex(
                "4f4243310104070001000000009467679b01000000f08d6c9b01000000000000009467679b01000000"
                "00000000b5a4400000000080e6a4400000000000a0a4400000000080d9a4400000000000407a40"
            )
        )
        self.assertEqual(page1d.resolution, "1D")
        self.assertTrue(page1d.volume_is_tick_count)
        self.assertEqual(page1d.bars[0].close, 2668.75)
        self.assertEqual(OBC1_MEDIA_TYPE, "application/vnd.orpia.candles.v1+octet-stream")

        with self.assertRaises(ValueError):
            decode_candles_obc1(page15_raw[:12])
        with self.assertRaises(ValueError):
            decode_candles_obc1(page15_raw[:-1])
