import asyncio
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock

from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import SendMessage
from aiogram.types import Update

from wcloud.telegram import create_dispatcher, deliver
from wcloud.storage import Store


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = Mock()
        self.rows = [dict(product="white", tariff_id=1, country=country, name="Small",
                          cost=100, period="month", state="AVAILABLE", observed=time.time())
                     for country in ("DE", "FR")]
        self.store.catalog.side_effect = lambda product: self.rows if product == "white" else []
        self.store.subscriptions.return_value = []
        self.store.chat_id.return_value = None
        self.store.queue_count.return_value = 2
        self.store.source.return_value = dict(checked=None, next_at=None, error="secret-token", blocked=True, failures=3)
        self.dp = create_dispatcher(self.store, 42, 60)
        self.bot = Bot("123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghi")
        self.bot.session = AsyncMock()
        self.sent = self.bot.session
        self.uid = 0

    async def update(self, text=None, data=None, user=42, chat=42, kind="private"):
        self.uid += 1
        message = dict(message_id=self.uid, date=1, chat=dict(id=chat, type=kind),
                       from_user=dict(id=user, is_bot=False, first_name="Owner"), text=text or "menu")
        payload = dict(update_id=self.uid)
        if data is not None:
            payload["callback_query"] = dict(id=str(self.uid), from_user=message["from_user"],
                                              chat_instance="test", data=data, message=message)
        else:
            payload["message"] = message
        await self.dp.feed_update(self.bot, Update.model_validate(payload))

    def messages(self):
        return [call.args[1] for call in self.sent.call_args_list if isinstance(call.args[1], SendMessage)]

    def button(self, label):
        for message in reversed(self.messages()):
            if message.reply_markup:
                for row in message.reply_markup.inline_keyboard:
                    for button in row:
                        if label in button.text:
                            return button.callback_data
        self.fail("Button not found: " + label)

    async def choose(self):
        await self.update(data="product:white")
        await self.update(data=self.button("Все текущие"))
        await self.update(data=self.button("Далее"))
        await self.update(data=self.button("Все текущие"))
        await self.update(data=self.button("Далее"))
        return self.button("Подтвердить")

    async def test_owner_private_gate_all_commands_and_callbacks(self):
        for command in ("start", "watch", "subscriptions", "unwatch", "status", "help"):
            await self.update("/" + command, user=7)
            await self.update("/" + command, chat=-100, kind="group")
        for data in ("delete:1", "resume:white", "product:white", "pick:bad:confirm:0"):
            await self.update(data=data, user=7)
            await self.update(data=data, chat=-100, kind="supergroup")
        self.assertEqual(self.store.mock_calls, [])
        self.assertEqual(self.messages(), [])

    async def test_start_binds_only_owner(self):
        await self.update("/start")
        self.store.bind_chat.assert_called_once_with(42)

    async def test_status_before_start_sanitizes_errors(self):
        await self.update("/status")
        text = self.messages()[-1].text
        self.assertIn("до /start", text)
        self.assertIn("Очередь: 2", text)
        self.assertNotIn("secret-token", text)

    async def test_selection_snapshot_idempotent_and_not_future(self):
        confirm = await self.choose()
        self.rows.append(dict(self.rows[0], country="NL"))
        await self.update(data=confirm)
        await self.update(data=confirm)
        self.store.subscribe.assert_called_once()
        keys, now, freshness = self.store.subscribe.call_args.args
        self.assertEqual(keys, [("white", 1, "DE"), ("white", 1, "FR")])
        self.assertEqual(freshness, 180)
        self.assertGreater(now, 0)

    async def test_changed_catalog_rejects_confirmation(self):
        confirm = await self.choose()
        self.rows[0]["cost"] = 200
        await self.update(data=confirm)
        self.store.subscribe.assert_not_called()

    async def test_missing_country_rejects_confirmation(self):
        confirm = await self.choose()
        self.rows.pop()
        await self.update(data=confirm)
        self.store.subscribe.assert_not_called()

    async def test_old_buttons_do_not_toggle_twice(self):
        await self.update(data="product:white")
        button = self.button("Small")
        await self.update(data=button)
        await self.update(data=button)
        await self.update(data=self.button("Далее"))
        self.assertIn("страны", self.messages()[-1].text)

    async def test_delete_and_resume(self):
        await self.update(data="delete:3")
        await self.update(data="resume:white")
        self.store.unsubscribe.assert_called_once_with(3)
        self.assertEqual(self.store.resume.call_args.args[0], "white")

    async def test_resume_replay_does_not_reschedule_active_source(self):
        await self.update(data="resume:white")
        self.store.source.return_value["blocked"] = False
        await self.update(data="resume:white")
        self.store.resume.assert_called_once()

    async def test_source_error_means_stale_even_recent_snapshot(self):
        self.store.source.return_value["checked"] = time.time()
        await self.update("/status")
        self.assertIn("устарели/отсутствуют", self.messages()[-1].text)
        self.assertNotIn("данные свежие", self.messages()[-1].text)

    async def test_selection_persists_in_real_store(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            store = Store(path)
            self.addCleanup(store.close)
            store.success("white", self.rows, time.time())
            self.dp = create_dispatcher(store, 42, 60)
            await self.update("/start")
            await self.update(data=await self.choose())
            reopened = Store(path)
            try:
                self.assertEqual(reopened.chat_id(), 42)
                self.assertEqual(len(reopened.subscriptions()), 2)
                self.assertEqual(reopened.queue_count(), 2)
            finally:
                reopened.close()


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = Mock()
        self.bot = Mock(send_message=AsyncMock())
        self.stop = asyncio.Event()
        self.store.chat_id.return_value = 42
        self.event = dict(id=1, attempts=2, text="not used")
        self.store.pending.return_value = self.event
        self.store.event_text.return_value = "Историческое событие, последнее состояние UNKNOWN"

    async def test_success_uses_store_event_text_and_acknowledges(self):
        self.store.sent.side_effect = lambda ident: self.stop.set()
        await deliver(self.bot, self.store, 60, self.stop)
        self.bot.send_message.assert_awaited_once_with(42, self.store.event_text.return_value, parse_mode=None)
        self.store.sent.assert_called_once_with(1)

    async def test_no_chat_retains_queue(self):
        self.store.chat_id.return_value = None
        task = asyncio.create_task(deliver(self.bot, self.store, 60, self.stop))
        await asyncio.sleep(0)
        self.stop.set()
        await task
        self.store.pending.assert_not_called()
        self.store.sent.assert_not_called()
        self.bot.send_message.assert_not_called()

    async def test_retry_after_persisted_without_secrets(self):
        self.bot.send_message.side_effect = TelegramRetryAfter(
            method=SendMessage(chat_id=42, text="test"), message="secret-token", retry_after=73)
        self.store.retry.side_effect = lambda *args: self.stop.set()
        before = time.time()
        with self.assertLogs("wcloud.telegram", level="WARNING") as logs:
            await deliver(self.bot, self.store, 60, self.stop)
        self.assertNotIn("secret-token", str(logs.output))
        self.assertGreaterEqual(self.store.retry.call_args.args[1], before + 73)
        self.store.sent.assert_not_called()

    async def test_network_failure_retry_durable(self):
        self.bot.send_message.side_effect = TelegramNetworkError(
            method=SendMessage(chat_id=42, text="test"), message="secret-token")
        self.store.retry.side_effect = lambda *args: self.stop.set()
        before = time.time()
        with self.assertLogs("wcloud.telegram", level="WARNING") as logs:
            await deliver(self.bot, self.store, 60, self.stop)
        self.assertNotIn("secret-token", str(logs.output))
        self.assertGreaterEqual(self.store.retry.call_args.args[1], before + 8)
        self.store.sent.assert_not_called()

    async def test_retry_survives_database_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            store = Store(path)
            now = time.time()
            store.success("white", [dict(product="white", tariff_id=1, country="DE", name="Small",
                                         cost=100, period="month", state="AVAILABLE")], now)
            store.subscribe([("white", 1, "DE")], now, 180)
            store.bind_chat(42)
            retry = store.retry

            def persist(ident, next_at):
                retry(ident, next_at)
                self.stop.set()

            store.retry = persist
            self.bot.send_message.side_effect = TelegramRetryAfter(
                method=SendMessage(chat_id=42, text="test"), message="rate limit", retry_after=60)
            with self.assertLogs("wcloud.telegram", level="WARNING"):
                await deliver(self.bot, store, 60, self.stop)
            store.close()
            reopened = Store(path)
            try:
                self.assertEqual(reopened.queue_count(), 1)
                self.assertIsNone(reopened.pending(now + 59))
                self.assertEqual(reopened.pending(now + 120)["attempts"], 1)
            finally:
                reopened.close()
