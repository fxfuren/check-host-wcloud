"""Independent, restart-safe source loops without overlapping or catch-up polls."""

import asyncio
import math
import logging
import random
import time

from .catalog import FetchError, PRODUCTS

LOG = logging.getLogger(__name__)


async def _wait(stop, delay):
    try:
        await asyncio.wait_for(stop.wait(), timeout=max(0.0, delay))
    except asyncio.TimeoutError:
        pass


async def run_source(product, client, store, interval, stop):
    """Poll a source; blocked/next_at/failures are authoritative persisted state.

    The caller may set initial next_at offsets via store.schedule before starting.
    Clearing blocked and setting next_at in the store resumes within one second.
    """
    if product not in PRODUCTS or not math.isfinite(interval) or interval <= 0:
        raise ValueError("Invalid source or interval")
    while not stop.is_set():
        source = store.source(product)
        if source.get("blocked"):
            await _wait(stop, 1.0)
            continue
        delay = (source.get("next_at") or 0) - time.time()
        if delay > 0:
            await _wait(stop, min(delay, 1.0))
            continue
        try:
            items = await client.fetch(product)
        except TimeoutError:
            now = time.time()
            failures = max(0, int(source.get('failures', 0)))
            delay = min(1800.0, interval * 2 ** min(failures + 1, 16) * random.uniform(0.9, 1.1))
            store.failure(product, 'Catalog request exceeded total timeout', now, now + delay, False)
            LOG.warning('Catalog timeout: product=%s retry_in=%.1fs', product, delay)
        except FetchError as error:
            now = time.time()
            failures = max(0, int(source.get("failures", 0)))
            backoff = min(1800.0, interval * 2 ** min(failures + 1, 16))
            delay = min(1800.0, backoff * random.uniform(0.9, 1.1))
            if error.retry_after is not None:
                delay = max(delay, error.retry_after)
            next_at = None if error.blocked else now + delay
            store.failure(product, str(error), now, next_at, error.blocked)
            LOG.warning('Catalog failure: product=%s blocked=%s failures=%s retry_in=%s',
                        product, error.blocked, failures + 1, None if error.blocked else round(delay, 1))
        else:
            now = time.time()
            store.success(product, items, now)
            jitter = min(10.0, interval / 6)
            delay = interval + random.uniform(-jitter, jitter)
            store.schedule(product, now + delay)
            LOG.info('Catalog checked: product=%s positions=%s available=%s next_in=%.1fs',
                     product, len(items), sum(item['state'] == 'AVAILABLE' for item in items), delay)
