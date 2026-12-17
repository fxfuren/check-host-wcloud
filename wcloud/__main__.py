import asyncio
import fcntl
import logging
import math
import os
import signal
import time

from aiogram import Bot

from .catalog import CatalogClient
from .monitor import run_source
from .storage import Store
from .telegram import create_dispatcher, deliver


async def run():
    token = os.environ.get('TELEGRAM_TOKEN', '')
    try:
        owner = int(os.environ.get('TELEGRAM_USER_ID', ''))
        interval = float(os.environ.get('POLL_INTERVAL', '60'))
        timeout = float(os.environ.get('HTTP_TIMEOUT', '20'))
        if owner <= 0 or not math.isfinite(interval) or interval < 60 or not 1 <= timeout <= 120:
            raise ValueError
    except ValueError:
        raise RuntimeError('Invalid user ID, interval (minimum 60) or timeout (1..120)') from None
    if not token:
        raise RuntimeError('TELEGRAM_TOKEN is required')
    path = os.environ.get('DB_PATH', '/data/monitor.sqlite3')
    with open(path + '.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('Only one process per database is allowed') from None
        store = Store(path)
        client = CatalogClient(timeout=timeout)
        bot = Bot(token)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        dispatcher = create_dispatcher(store, owner, interval)

        async def heartbeat():
            while not stop.is_set():
                store.heartbeat(time.time())
                try:
                    await asyncio.wait_for(stop.wait(), 10)
                except TimeoutError:
                    pass

        now = time.time()
        for product, offset in (('white', 0), ('rwnode', interval / 2)):
            source = store.source(product)
            store.schedule(product, max(source['next_at'] or 0, now + offset))
        tasks = [asyncio.create_task(run_source(product, client, store, interval, stop))
                 for product in ('white', 'rwnode')]
        tasks += [asyncio.create_task(deliver(bot, store, interval, stop)),
                  asyncio.create_task(heartbeat()),
                  asyncio.create_task(dispatcher.start_polling(bot, handle_signals=False, close_bot_session=False))]
        stopped = asyncio.create_task(stop.wait())
        try:
            done, _ = await asyncio.wait([*tasks, stopped], return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task is not stopped:
                    task.result()
                    if not stop.is_set():
                        raise RuntimeError('Critical background task stopped')
        finally:
            stop.set()
            for task in [*tasks, stopped]:
                task.cancel()
            await asyncio.gather(*tasks, stopped, return_exceptions=True)
            await client.aclose()
            await bot.session.close()
            store.close()


if __name__ == '__main__':
    # Third-party exception strings can contain Telegram URLs with credentials.
    logging.disable(logging.CRITICAL)
    try:
        asyncio.run(run())
    except Exception as exc:
        print(f'Fatal application error ({type(exc).__name__}); check configuration and /status.', flush=True)
        raise SystemExit(1) from None
