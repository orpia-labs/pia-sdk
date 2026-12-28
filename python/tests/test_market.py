"""Unit tests for MarketResource."""

import unittest
import httpx

from pia import PiaClient, ValidationError


class TestMarketResource(unittest.TestCase):
    def test_get_prices_parses_items(self):
        def mock_handler(request: httpx.Request) -> httpx.Response:
            self.assertIn("/api/v1/market/prices", str(request.url))
            return httpx.Response(
                200,
                json={
                    "total": 2,
                    "timestamp": 1726000000,
                    "items": [
                        {"symbol": "XAUUSD", "price": 2505.5, "bid": 2505.4, "ask": 2505.6},
                        {"symbol": "BTCUSDT", "price": 60500.0, "bid": 60499.0, "ask": 60501.0},
                    ],
                },
            )

        client = PiaClient(
            api_key="test",
            http_client=httpx.Client(transport=httpx.MockTransport(mock_handler)),
        )

        res = client.market.get_prices()
        self.assertEqual(res.total, 2)
        self.assertEqual(len(res.items), 2)
        self.assertEqual(res.items[0].symbol, "XAUUSD")
        self.assertEqual(res.items[1].price, 60500.0)

    def test_get_symbols_catalog(self):
        def mock_handler(request: httpx.Request) -> httpx.Response:
            self.assertIn("/api/v1/market/symbols", str(request.url))
            self.assertIn("asset_type=forex", str(request.url))
            return httpx.Response(
                200,
                json={
                    "total": 1,
                    "items": [
                        {
                            "symbol": "EURUSD",
                            "asset_type": "forex",
                            "exchange": "OANDA",
                            "source": "oanda",
                            "price_precision": 5,
                            "tick_size": 0.00001,
                            "is_active": True,
                        }
                    ],
                },
            )

        client = PiaClient(
            api_key="test",
            http_client=httpx.Client(transport=httpx.MockTransport(mock_handler)),
        )

        res = client.market.get_symbols(asset_type="forex")
        self.assertEqual(res.total, 1)
        self.assertEqual(res.items[0].symbol, "EURUSD")
        self.assertEqual(res.items[0].price_precision, 5)

    def test_get_candles_validates_symbol(self):
        client = PiaClient(
            api_key="test",
            http_client=httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200))),
        )

        with self.assertRaises(ValidationError):
            client.market.get_candles("")

        with self.assertRaises(ValidationError):
            client.market.get_candles("   ")

    def test_get_candles_builds_query_parameters(self):
        requested_url = ""

        def mock_handler(request: httpx.Request) -> httpx.Response:
            nonlocal requested_url
            requested_url = str(request.url)
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "resolution": "1h",
                    "items": [
                        {"time": 1000, "open": 60000, "high": 61000, "low": 59500, "close": 60500, "volume": 120}
                    ],
                },
            )

        client = PiaClient(
            api_key="test",
            http_client=httpx.Client(transport=httpx.MockTransport(mock_handler)),
        )

        res = client.market.get_candles("btcusdt", timeframe="1h", limit=50, since=1720000000)
        self.assertIn("/api/v1/market/history/BTCUSDT", requested_url)
        self.assertIn("resolution=1h", requested_url)
        self.assertIn("limit=50", requested_url)
        self.assertIn("since=1720000000", requested_url)
        self.assertEqual(res.symbol, "BTCUSDT")
        self.assertEqual(len(res.candles), 1)

    def test_get_candles_decodes_obc1_binary_response(self):
        obc1_bytes = bytes.fromhex(
            "4f4243310103030002000000004668699b010000d93176699b01000000000000004668699b0100000000"
            "00008431f740000000002841f74000000000402bf740000000005c39f7400000000000e05e40a0017669"
            "9b010000000000005c39f74000000000804af74000000000c037f740000000008045f740000000000010"
            "5640"
        )
        accept_header = ""

        def mock_handler(request: httpx.Request) -> httpx.Response:
            nonlocal accept_header
            accept_header = request.headers.get("accept", "")
            return httpx.Response(
                200,
                content=obc1_bytes,
                headers={"Content-Type": "application/vnd.orpia.candles.v1+octet-stream"},
            )

        client = PiaClient(
            api_key="test",
            http_client=httpx.Client(transport=httpx.MockTransport(mock_handler)),
        )
        res = client.market.get_candles("BTCUSDT", timeframe="15m", limit=2)
        self.assertIn("application/vnd.orpia.candles.v1+octet-stream", accept_header)
        self.assertEqual(res.count, 2)
        self.assertTrue(res.has_more)
        self.assertEqual(res.next_before, 1767000000)
        self.assertEqual(res.candles[0].close, 95125.75)


if __name__ == "__main__":
    unittest.main()
