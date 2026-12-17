import os
import subprocess
import sys
import unittest


class LoggingTests(unittest.TestCase):
    def test_activity_visible_and_credentials_hidden(self):
        script = '''
import logging
from wcloud.__main__ import configure_logging
configure_logging()
log = logging.getLogger('wcloud.telegram')
log.info('Owner command received: /watch')
log.info('Token: fake-secret-token')
try:
    raise ValueError('fake-secret-token and private payload')
except ValueError:
    logging.getLogger('aiogram').exception('https://api.telegram.org/botfake-secret-token/getUpdates')
'''
        result = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True,
                                env=dict(os.environ, TELEGRAM_TOKEN='fake-secret-token'), check=True)
        output = result.stdout + result.stderr
        self.assertIn('Owner command received: /watch', output)
        self.assertIn('UTC INFO', output)
        self.assertIn('[REDACTED]', output)
        self.assertIn('Library warning/error', output)
        self.assertNotIn('fake-secret-token', output)
        self.assertNotIn('private payload', output)
        self.assertNotIn('api.telegram.org', output)
