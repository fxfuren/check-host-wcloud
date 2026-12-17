"""Read-only WCloud purchase catalogs and strict snapshot validation."""

import asyncio
import json
import math
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime

import httpx

PRODUCTS = ("white", "rwnode")
URLS = {
    "white": "https://billing.wcloud.host/api/billing/tariffs/white/catalog",
    "rwnode": "https://billing.wcloud.host/api/billing/tariffs",
}
UNKNOWN_PERIOD = "период не указан API"


class FetchError(Exception):
    """Safe diagnostic: never includes response bodies or request credentials."""

    def __init__(self, message, *, blocked=False, retry_after=None):
        super().__init__(message)
        self.blocked = blocked
        self.retry_after = retry_after


def _invalid():
    raise FetchError("Invalid catalog schema")


def _boolean(value):
    if type(value) is not bool:
        _invalid()
    return value


def _country(value):
    if not isinstance(value, str):
        _invalid()
    value = value.strip().upper()
    if len(value) != 2 or not value.isascii() or not value.isalpha():
        _invalid()
    return value


def _country_map(value):
    if not isinstance(value, dict):
        _invalid()
    result = {}
    for key, flag in value.items():
        key = _country(key)
        if key in result:
            _invalid()
        result[key] = _boolean(flag)
    return result


def parse_catalog(product, payload):
    """Return one validated row per tariff/location; never a partial snapshot."""
    if product not in PRODUCTS:
        raise ValueError("Unknown product")
    if not isinstance(payload, dict):
        _invalid()
    tariffs = payload.get("tariffs")
    if not isinstance(tariffs, list) or not tariffs:
        _invalid()
    purchase = True
    if product == "white":
        visible = _boolean(payload.get("visible"))
        purchase = _boolean(payload.get("can_purchase")) and visible
    result = []
    seen = set()
    for tariff in tariffs:
        if not isinstance(tariff, dict):
            _invalid()
        if product == "rwnode":
            if not isinstance(tariff.get("type"), str):
                _invalid()
            if tariff["type"] != "rwnode":
                continue
            purchase = _boolean(tariff.get("purchase_available"))
        tariff_id = tariff.get("id")
        if type(tariff_id) not in (str, int) or not str(tariff_id).strip() or len(str(tariff_id)) > 64:
            _invalid()
        tariff_id = str(tariff_id)
        if tariff_id in seen:
            _invalid()
        seen.add(tariff_id)
        name = tariff.get("name")
        if not isinstance(name, str) or not name.strip() or len(name) > 256:
            _invalid()
        cost = tariff.get("cost")
        if type(cost) not in (str, int, float) or len(str(cost)) > 64:
            _invalid()
        try:
            price = Decimal(str(cost))
        except InvalidOperation:
            _invalid()
        if not price.is_finite() or price < 0:
            _invalid()
        enabled = tariff.get("available")
        if type(enabled) is bool:
            pass
        elif (type(enabled) is int and enabled == 0) or (
            type(enabled) is str and enabled in ("0", "false")
        ):
            enabled = False
        else:
            _invalid()
        period = tariff.get("period", UNKNOWN_PERIOD)
        if type(period) not in (str, int, float) or not str(period).strip() or len(str(period)) > 128:
            _invalid()
        if type(period) in (int, float) and (not math.isfinite(period) or period <= 0):
            _invalid()
        locations = tariff.get("locations")
        if not isinstance(locations, list):
            _invalid()
        countries = [_country(country) for country in locations]
        if len(set(countries)) != len(countries):
            _invalid()
        availability = _country_map(tariff.get("location_availability"))
        visibility = _country_map(tariff.get("location_visibility", {}))
        for country in countries:
            if country not in availability:
                _invalid()
            available = purchase and enabled and visibility.get(country, True) and availability[country]
            result.append({
                "product": product, "tariff_id": tariff_id, "country": country,
                "name": name, "cost": cost, "period": str(period),
                "state": "AVAILABLE" if available else "UNAVAILABLE",
            })
    if not result:
        _invalid()
    return result


def _retry_after(value):
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            seconds = (date - datetime.now(timezone.utc)).total_seconds()
        except (ValueError, TypeError, OverflowError):
            return None
    return max(0.0, seconds) if math.isfinite(seconds) else None


class CatalogClient:
    def __init__(self, http=None, *, timeout=20.0, max_bytes=2_000_000):
        self.http = http if http is not None else httpx.AsyncClient(
            timeout=timeout, verify=True, follow_redirects=False,
            headers={"User-Agent": "WCloudPersonalAvailabilityMonitor/1.0"},
        )
        self._owns_http = http is None
        self.max_bytes = max_bytes
        self.timeout = timeout
        self._lock = asyncio.Lock()

    async def aclose(self):
        if self._owns_http:
            await self.http.aclose()

    async def fetch(self, product):
        if product not in PRODUCTS:
            raise ValueError("Unknown product")
        async with self._lock, asyncio.timeout(self.timeout):
            try:
                async with self.http.stream("GET", URLS[product]) as response:
                    status = response.status_code
                    if status in (401, 403):
                        raise FetchError("Source access blocked; manual resume required", blocked=True)
                    if status == 429:
                        raise FetchError("Source rate limited", retry_after=_retry_after(response.headers.get("Retry-After")))
                    if "text/html" in response.headers.get("Content-Type", "").lower():
                        raise FetchError("HTML protection response; manual resume required", blocked=True)
                    if status != 200:
                        raise FetchError(f"Source HTTP status {status}")
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        body.extend(chunk)
                        if len(body) > self.max_bytes:
                            raise FetchError("Catalog response exceeds size limit")
                    if bytes(body).lstrip().lower().startswith((b"<!doctype html", b"<html")):
                        raise FetchError("HTML protection response; manual resume required", blocked=True)
                    try:
                        payload = json.loads(body)
                    except (ValueError, UnicodeError):
                        raise FetchError("Invalid catalog JSON") from None
                    return parse_catalog(product, payload)
            except httpx.HTTPError:
                raise FetchError("Catalog network request failed") from None
