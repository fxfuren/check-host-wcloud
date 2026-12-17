"""Private Telegram UI and persistent outgoing-queue delivery (aiogram 3)."""

import asyncio
import logging
import secrets
import time
from datetime import datetime, timezone

from aiogram import BaseMiddleware, Dispatcher, Router
from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

PRODUCTS = {"white": "WHITe", "rwnode": "RemnaNode"}
LOG = logging.getLogger(__name__)


def _keyboard(rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=text, callback_data=data) for text, data in row]
        for row in rows
    ])


def _utc(value):
    return datetime.fromtimestamp(value, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if value else "нет"


def _key(row):
    return row["product"], row["tariff_id"], row["country"]


class _OwnerOnly(BaseMiddleware):
    def __init__(self, owner_id):
        self.owner_id = owner_id

    async def __call__(self, handler, event, data):
        message = getattr(event, "message", event)
        if (not event.from_user or event.from_user.id != self.owner_id
                or not isinstance(message, Message) or message.chat.type != "private"
                 or message.chat.id != self.owner_id):
            LOG.warning('Telegram update rejected: owner/private-chat check failed')
            if hasattr(event, "data"):
                await event.answer("Доступ запрещён", show_alert=True)
            return None
        if isinstance(event, Message):
            command = (event.text or '').split(maxsplit=1)[0].split('@')[0] if event.text else ''
            command = command if command in ('/start', '/watch', '/help', '/status', '/subscriptions', '/unwatch') else 'other'
            LOG.info('Owner command received: %s', command)
        else:
            LOG.info('Owner button received')
        try:
            return await handler(event, data)
        except Exception as error:
            LOG.error('Telegram handler failed (%s)', type(error).__name__)
            raise


def create_dispatcher(store, owner_id, interval) -> Dispatcher:
    dispatcher = Dispatcher()
    router = Router()
    router.message.outer_middleware(_OwnerOnly(owner_id))
    router.callback_query.outer_middleware(_OwnerOnly(owner_id))
    dispatcher.include_router(router)
    selection = {}

    async def products(message):
        selection.clear()
        await message.answer("Выберите продукт. Новые тарифы и страны автоматически не добавляются.",
                             reply_markup=_keyboard([[(name, "product:" + product)]
                                                     for product, name in PRODUCTS.items()]))

    @router.message(Command("start"))
    async def start(message):
        store.bind_chat(message.chat.id)
        LOG.info('Owner private chat bound')
        await message.answer("Личный чат привязан. /watch — подписаться; /status — диагностика; /help — справка.")

    @router.message(Command("watch"))
    async def watch(message):
        await products(message)

    @router.message(Command("help"))
    async def help_command(message):
        await message.answer(
            "/start — привязать чат\n/watch — выбрать подписки\n/subscriptions — список\n"
            "/unwatch — удалить подписки\n/status — диагностика\n/help — справка\n\n"
            "Кнопки читают сохранённый каталог, без дополнительных запросов WCloud. "
            "Выбор «все» относится только к текущим позициям. Локация означает геолокацию IP, "
            "не обязательно физическое размещение. Проверки обычно раз в " + str(interval) +
            " с, при ошибках реже. Наличие к моменту покупки не гарантируется. "
            "При потере ответа Telegram возможны редкие дубли уведомлений.")

    @router.message(Command("subscriptions", "unwatch"))
    async def subscriptions(message):
        rows = store.subscriptions()
        if not rows:
            await message.answer("Подписок нет. /watch — выбрать.")
        for row in rows:
            await message.answer(
                f"{PRODUCTS.get(row['product'], row['product'])}: {row['name']} / {row['country']}\n"
                f"Состояние: {row['state']}; подтверждено: {row['confirmed']}\n"
                f"Наблюдение: {_utc(row['observed'])}",
                reply_markup=_keyboard([[("Удалить", f"delete:{row['id']}")]]))

    @router.message(Command("status"))
    async def status(message):
        now = time.time()
        subscriptions = store.subscriptions()
        text = ["Telegram: чат привязан" if store.chat_id() else
                "Telegram: доставка невозможна до /start; события сохранены",
                f"Очередь: {store.queue_count()}; подписок: {len(subscriptions)}",
                "Состояния: " + ", ".join(f"{state}: {sum(row['state'] == state for row in subscriptions)}"
                                         for state in ("AVAILABLE", "UNAVAILABLE", "UNKNOWN"))]
        for product, name in PRODUCTS.items():
            source = store.source(product)
            checked = source.get("checked")
            fresh = bool(checked and not source.get("error") and now - checked <= interval * 3)
            text.append(f"{name}: {'ОСТАНОВЛЕН' if source.get('blocked') else 'активен'}; "
                        f"данные {'свежие' if fresh else 'устарели/отсутствуют'}\n"
                        f"Проверка: {_utc(checked)}; следующая: {_utc(source.get('next_at'))}\n"
                        f"Ошибок подряд: {source.get('failures', 0)}; "
                        f"ошибка: {'есть (детали скрыты)' if source.get('error') else 'нет'}")
        await message.answer("\n\n".join(text), reply_markup=_keyboard([
            [("Возобновить " + name, "resume:" + product)] for product, name in PRODUCTS.items()
            if store.source(product).get("blocked")]))

    async def render(message):
        selection["token"] = secrets.token_hex(4)
        token = selection["token"]
        stage = selection["stage"]
        rows = []
        if stage == "tariffs":
            for index, tariff in enumerate(selection["tariffs"]):
                selected = tariff in selection["chosen_tariffs"]
                item = next(row for row in selection["catalog"] if row["tariff_id"] == tariff)
                rows.append([(("[x] " if selected else "[ ] ") + str(item["name"]), f"pick:{token}:t:{index}")])
            title = "Выберите тарифы"
        else:
            for index, country in enumerate(selection["countries"]):
                selected = country in selection["chosen_countries"]
                rows.append([(("[x] " if selected else "[ ] ") + country, f"pick:{token}:c:{index}")])
            title = "Выберите страны (для выбранных тарифов)"
        rows += [[("Все текущие", f"pick:{token}:all:0")], [("Далее", f"pick:{token}:next:0")]]
        await message.answer(title + ". Новые автоматически не добавляются.", reply_markup=_keyboard(rows))

    @router.callback_query()
    async def callback(query):
        data = query.data or ""
        if data.startswith("delete:"):
            try:
                ident = int(data.split(":")[1])
            except ValueError:
                await query.answer("Неверная кнопка")
                return
            store.unsubscribe(ident)
            LOG.info('Unsubscribe processed: subscription_id=%s', ident)
            await query.answer("Подписка удалена")
            return
        if data.startswith("resume:"):
            product = data.split(":")[1]
            if product in PRODUCTS:
                if store.source(product).get("blocked"):
                    store.resume(product, time.time())
                    LOG.info('Source manually resumed: product=%s', product)
                    await query.answer("Опрос возобновлён")
                else:
                    await query.answer("Опрос уже активен")
            else:
                await query.answer("Неверный продукт")
            return
        if data.startswith("product:"):
            product = data.split(":")[1]
            if product not in PRODUCTS:
                await query.answer("Неверный продукт")
                return
            catalog = [dict(row) for row in store.catalog(product)]
            LOG.info('Product selected: product=%s catalog_positions=%s', product, len(catalog))
            if not catalog:
                await query.answer("Каталог пока недоступен. Проверьте /status", show_alert=True)
                return
            selection.clear()
            selection.update(token=secrets.token_hex(4), stage="tariffs", catalog=catalog,
                             product=product, tariffs=list(dict.fromkeys(row["tariff_id"] for row in catalog)),
                             chosen_tariffs=set(), chosen_countries=set())
            await query.answer()
            await render(query.message)
            return
        parts = data.split(":")
        if len(parts) != 4 or parts[0] != "pick" or parts[1] != selection.get("token"):
            LOG.info('Stale or invalid selection button rejected')
            await query.answer("Кнопка устарела. Начните /watch", show_alert=True)
            return
        action, value = parts[2:]
        stage = selection["stage"]
        if action == "confirm" and stage == "confirm":
            current = {_key(row): row for row in store.catalog(selection["product"])}
            fields = ("name", "cost", "period")
            if any(_key(row) not in current or any(row.get(f) != current[_key(row)].get(f) for f in fields)
                   for row in selection["snapshot"]):
                selection.clear()
                await query.answer("Каталог изменился. Повторите /watch", show_alert=True)
                return
            keys = [_key(row) for row in selection["snapshot"]]
            added = store.subscribe(keys, time.time(), interval * 3)
            LOG.info('Subscriptions confirmed: product=%s selected=%s added=%s', selection['product'], len(keys), added)
            selection.clear()
            await query.answer("Подписки сохранены")
            await query.message.answer(f"Выбрано позиций: {len(keys)}. Новые автоматически не добавляются.")
            return
        if stage not in ("tariffs", "countries"):
            await query.answer("Кнопка устарела")
            return
        options = selection["tariffs" if stage == "tariffs" else "countries"]
        chosen = selection["chosen_tariffs" if stage == "tariffs" else "chosen_countries"]
        if action == "all":
            chosen.update(options)
            LOG.info('Selected all current options: stage=%s count=%s', stage, len(chosen))
        elif action == ("t" if stage == "tariffs" else "c"):
            try:
                index = int(value)
                if index < 0:
                    raise ValueError
                item = options[index]
            except (ValueError, IndexError):
                await query.answer("Неверная кнопка")
                return
            chosen.symmetric_difference_update({item})
            LOG.info('Selection toggled: stage=%s option_index=%s selected_count=%s', stage, index, len(chosen))
        elif action == "next":
            LOG.info('Selection next step: stage=%s selected_count=%s', stage, len(chosen))
            if not chosen:
                await query.answer("Выберите хотя бы одну позицию")
                return
            if stage == "tariffs":
                selection["stage"] = "countries"
                selection["countries"] = sorted({row["country"] for row in selection["catalog"]
                                                  if row["tariff_id"] in chosen})
            else:
                snapshot = [row for row in selection["catalog"] if row["tariff_id"] in selection["chosen_tariffs"]
                            and row["country"] in chosen]
                selection["snapshot"] = snapshot
                selection["stage"] = "confirm"
                await query.answer()
                for row in snapshot:
                    await query.message.answer(f"{PRODUCTS[row['product']]} / {row['name']} / {row['country']}\n"
                                               f"{row['cost']} / {row['period']}\nНаблюдение: {_utc(row['observed'])}")
                await query.message.answer("Подтвердите текущий список. Новые позиции не добавляются.",
                                           reply_markup=_keyboard([[("Подтвердить", f"pick:{selection['token']}:confirm:0")]]))
                return
        else:
            await query.answer("Кнопка устарела")
            return
        await query.answer()
        await render(query.message)

    return dispatcher


async def deliver(bot, store, interval, stop: asyncio.Event):
    """At-least-once delivery; pending rows and retry deadlines belong to the store."""
    while not stop.is_set():
        chat = store.chat_id()
        event = store.pending(time.time()) if chat is not None else None
        if event is not None:
            try:
                await bot.send_message(chat, store.event_text(event, time.time(), interval * 3), parse_mode=None)
            except TelegramRetryAfter as error:
                store.retry(event["id"], time.time() + max(1, error.retry_after))
                LOG.warning("Telegram delivery rate limited; retry persisted")
            except (TelegramAPIError, OSError, TimeoutError):
                delay = min(1800, 2 ** min(event.get("attempts", 0) + 1, 11))
                store.retry(event["id"], time.time() + delay)
                LOG.warning("Telegram delivery failed; retry persisted (details suppressed)")
            else:
                store.sent(event["id"])
                LOG.info('Telegram notification delivered: event_id=%s', event['id'])
            continue
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.5)
        except TimeoutError:
            pass
