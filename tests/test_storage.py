import tempfile
import unittest
from pathlib import Path

from wcloud.storage import Store


def item(state='AVAILABLE', tariff='1'):
    return dict(product='white', tariff_id=tariff, country='DE', name='white-1', cost='1199.00',
                period='период не указан API', state=state)


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = str(Path(self.directory.name) / 'test.db')
        self.store = Store(self.path)

    def tearDown(self):
        self.store.close()
        self.directory.cleanup()

    def subscribe(self, state='AVAILABLE'):
        self.store.success('white', [item(state)], 100)
        self.store.subscribe([('white', '1', 'DE')], 101, 90)

    def test_initial_and_duplicate(self):
        self.subscribe()
        self.store.subscribe([('white', '1', 'DE')], 102, 90)
        self.store.success('white', [item()], 103)
        self.assertEqual(self.store.queue_count(), 1)

    def test_transitions_and_error(self):
        self.subscribe()
        self.store.failure('white', 'network', 102, 200, False)
        self.assertEqual(self.store.subscriptions()[0]['state'], 'UNKNOWN')
        self.store.success('white', [item()], 200)
        self.assertEqual(self.store.queue_count(), 1)
        self.store.success('white', [item('UNAVAILABLE')], 300)
        self.store.success('white', [item()], 400)
        self.assertEqual(self.store.queue_count(), 2)

    def test_missing_return_no_duplicate(self):
        self.subscribe()
        self.store.success('white', [item(tariff='2')], 200)
        self.store.success('white', [item(tariff='2')], 201)
        self.assertEqual(self.store.queue_count(), 2)
        self.store.success('white', [item()], 300)
        self.assertEqual(self.store.queue_count(), 2)

    def test_stale_subscription_waits(self):
        self.store.success('white', [item()], 100)
        self.store.subscribe([('white', '1', 'DE')], 500, 90)
        self.assertEqual(self.store.queue_count(), 0)
        self.store.success('white', [item()], 501)
        self.assertEqual(self.store.queue_count(), 1)

    def test_restart_retry_and_historical(self):
        self.subscribe()
        event = self.store.pending(101)
        self.store.retry(event['id'], 500)
        self.store.close()
        self.store = Store(self.path)
        self.assertIsNone(self.store.pending(400))
        event = self.store.pending(500)
        self.assertEqual(event['attempts'], 1)
        self.assertIn('Историческое', self.store.event_text(event, 500, 90))
        self.store.sent(event['id'])
        self.assertEqual(self.store.queue_count(), 0)

    def test_empty_snapshot_rejected(self):
        self.subscribe()
        with self.assertRaises(ValueError):
            self.store.success('white', [], 200)
        self.assertEqual(self.store.subscriptions()[0]['state'], 'AVAILABLE')

    def test_alert_suppression_recovery(self):
        for t in range(1, 5):
            self.store.failure('white', 'network', t, 100, False)
        self.assertEqual(self.store.queue_count(), 1)
        self.store.success('white', [item()], 100)
        self.store.success('white', [item()], 101)
        self.assertEqual(self.store.queue_count(), 2)


if __name__ == '__main__':
    unittest.main()
