import asyncio
import os
import signal
import tempfile
import time
import unittest
from unittest.mock import patch

import httpx

from wcloud.__main__ import run
from wcloud.catalog import CatalogClient, FetchError, parse_catalog
from wcloud.health import main as health
from wcloud.storage import Store


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_total_http_timeout(self):
        async def handler(request):
            await asyncio.sleep(1)
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = CatalogClient(http, timeout=0.01)
            with self.assertRaises(TimeoutError):
                await client.fetch('white')

    async def test_oversized_display_fields_rejected(self):
        tariff = dict(id=1, name='x' * 257, cost='1', available=True,
                      locations=['DE'], location_availability={'DE': True})
        with self.assertRaises(FetchError):
            parse_catalog('white', dict(visible=True, can_purchase=True, tariffs=[tariff]))

    async def test_sigterm_closes_clients_and_preserves_database(self):
        closed = []

        class Client:
            def __init__(self, **kwargs):
                pass

            async def fetch(self, product):
                return [dict(product=product, tariff_id='1', country='DE', name='Test', cost='1',
                             period='test', state='AVAILABLE')]

            async def aclose(self):
                closed.append('http')

        class Session:
            async def close(self):
                closed.append('telegram')

        class Bot:
            def __init__(self, token):
                self.session = Session()

        class Dispatcher:
            async def start_polling(self, *args, **kwargs):
                await asyncio.sleep(0.05)
                os.kill(os.getpid(), signal.SIGTERM)
                await asyncio.Event().wait()

        with tempfile.TemporaryDirectory() as directory:
            path = directory + '/runtime.db'
            with patch.dict(os.environ, TELEGRAM_TOKEN='mock', TELEGRAM_USER_ID='123', DB_PATH=path), \
                    patch('wcloud.__main__.CatalogClient', Client), \
                    patch('wcloud.__main__.Bot', Bot), \
                    patch('wcloud.__main__.create_dispatcher', return_value=Dispatcher()):
                await run()
                health()
            store = Store(path)
            self.assertEqual(len(store.catalog('white')), 1)
            store.close()
            self.assertCountEqual(closed, ['http', 'telegram'])

    async def test_health_rejects_stale_heartbeat(self):
        with tempfile.TemporaryDirectory() as directory:
            path = directory + '/health.db'
            store = Store(path)
            store.heartbeat(time.time() - 100)
            with patch.dict(os.environ, DB_PATH=path), self.assertRaises(SystemExit):
                health()
            store.close()
