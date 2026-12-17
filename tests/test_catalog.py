import asyncio
import copy
import unittest
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx

from wcloud.catalog import CatalogClient, FetchError, UNKNOWN_PERIOD, parse_catalog


def fixture(product="white"):
    row = {"id": 17, "name": "white-1", "cost": "1199.00", "available": True,
           "locations": ["de", "FR"], "location_availability": {"DE": True, "FR": False}}
    if product == "rwnode":
        row.update(type="rwnode", purchase_available=True)
    return {"visible": True, "can_purchase": True, "tariffs": [row]}


class CatalogTests(unittest.TestCase):
    def test_white_without_white_flag_and_country_specific_stock(self):
        rows = parse_catalog("white", fixture())
        self.assertEqual([r["state"] for r in rows], ["AVAILABLE", "UNAVAILABLE"])
        self.assertEqual(rows[0]["country"], "DE")
        self.assertEqual(rows[0]["tariff_id"], "17")
        self.assertEqual(rows[0]["period"], UNKNOWN_PERIOD)

    def test_purchase_gates_and_known_negatives(self):
        for value in (False, 0, "0", "false"):
            data = fixture()
            data["tariffs"][0]["available"] = value
            self.assertTrue(all(r["state"] == "UNAVAILABLE" for r in parse_catalog("white", data)))
        for key in ("visible", "can_purchase"):
            data = fixture()
            data[key] = False
            self.assertEqual(parse_catalog("white", data)[0]["state"], "UNAVAILABLE")
        data = fixture("rwnode")
        data["tariffs"][0]["purchase_available"] = False
        self.assertEqual(parse_catalog("rwnode", data)[0]["state"], "UNAVAILABLE")

    def test_visibility_renewals_and_filtering(self):
        data = fixture("rwnode")
        row = data["tariffs"][0]
        row.update(location_visibility={"de": False}, renewal_availability={"FR": True}, period="30 days")
        data["tariffs"].extend([{"type": "rwnode-premium"}, {"type": "vps"}])
        rows = parse_catalog("rwnode", data)
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r["state"] == "UNAVAILABLE" for r in rows))
        self.assertEqual(rows[0]["period"], "30 days")

    def test_missing_and_invalid_fields_reject_entire_snapshot(self):
        for key in ("id", "name", "cost", "available", "locations", "location_availability", "purchase_available"):
            data = fixture("rwnode")
            del data["tariffs"][0][key]
            with self.subTest(key=key), self.assertRaises(FetchError):
                parse_catalog("rwnode", data)
        for key, value in (("available", 1), ("available", "true"), ("purchase_available", 1),
                           ("location_availability", {"DE": True}), ("location_visibility", None),
                           ("location_availability", {"DE": 1, "FR": False}), ("cost", "NaN"),
                           ("locations", ["DE", "de"]), ("period", None)):
            data = fixture("rwnode")
            data["tariffs"][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(FetchError):
                parse_catalog("rwnode", data)
        for data in ({}, {"tariffs": []}, [], {"tariffs": [{"type": "vps"}]}):
            with self.assertRaises(FetchError):
                parse_catalog("rwnode", data)
        data = fixture()
        data["tariffs"].append(copy.deepcopy(data["tariffs"][0]))
        with self.assertRaises(FetchError):
            parse_catalog("white", data)


class ClientTests(unittest.IsolatedAsyncioTestCase):
    async def fetch_response(self, response, **kwargs):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: response)) as http:
            return await CatalogClient(http, **kwargs).fetch("white")

    async def test_success_and_limit(self):
        rows = await self.fetch_response(httpx.Response(200, json=fixture()))
        self.assertEqual(rows[0]["state"], "AVAILABLE")
        with self.assertRaisesRegex(FetchError, "size limit"):
            await self.fetch_response(httpx.Response(200, json=fixture()), max_bytes=10)

    async def test_errors_are_classified_and_safe(self):
        for response, blocked in ((httpx.Response(401), True), (httpx.Response(403), True),
                                  (httpx.Response(200, text="<html>secret", headers={"Content-Type": "text/html"}), True),
                                  (httpx.Response(200, text="<!doctype html>secret"), True),
                                  (httpx.Response(503, text="secret"), False),
                                  (httpx.Response(200, text="secret"), False)):
            with self.assertRaises(FetchError) as caught:
                await self.fetch_response(response)
            self.assertEqual(caught.exception.blocked, blocked)
            self.assertNotIn("secret", str(caught.exception))

    async def test_retry_after_seconds_and_http_date(self):
        date = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=120))
        for header in ("120", date, "invalid", "NaN"):
            with self.assertRaises(FetchError) as caught:
                await self.fetch_response(httpx.Response(429, headers={"Retry-After": header}))
            if header in ("invalid", "NaN"):
                self.assertIsNone(caught.exception.retry_after)
            else:
                self.assertGreater(caught.exception.retry_after, 118)
                self.assertLessEqual(caught.exception.retry_after, 120)

    async def test_network_failure_and_shared_lock(self):
        active = 0
        peak = 0

        async def handler(request):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0)
            active -= 1
            return httpx.Response(200, json=fixture("rwnode"))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = CatalogClient(http)
            await asyncio.gather(client.fetch("white"), client.fetch("rwnode"))
        self.assertEqual(peak, 1)

        def broken(request):
            raise httpx.ConnectError("secret", request=request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(broken)) as http:
            with self.assertRaisesRegex(FetchError, "network request failed") as caught:
                await CatalogClient(http).fetch("white")
            self.assertNotIn("secret", str(caught.exception))
