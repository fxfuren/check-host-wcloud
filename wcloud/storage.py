import json
import sqlite3
from datetime import datetime, timezone


def utc(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC') if timestamp else 'нет данных'


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sources(
                product TEXT PRIMARY KEY, checked REAL, next_at REAL DEFAULT 0,
                error TEXT, blocked INTEGER DEFAULT 0, failures INTEGER DEFAULT 0,
                incident INTEGER DEFAULT 0, notified INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS catalog(
                product TEXT, tariff_id TEXT, country TEXT, payload TEXT NOT NULL,
                PRIMARY KEY(product,tariff_id,country));
            CREATE TABLE IF NOT EXISTS subscriptions(
                id INTEGER PRIMARY KEY AUTOINCREMENT, product TEXT, tariff_id TEXT, country TEXT,
                payload TEXT NOT NULL, state TEXT DEFAULT 'UNKNOWN', confirmed TEXT DEFAULT 'UNKNOWN',
                observed REAL, transition INTEGER DEFAULT 0, missing INTEGER DEFAULT 0,
                UNIQUE(product,tariff_id,country));
            CREATE TABLE IF NOT EXISTS outbox(
                id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT UNIQUE NOT NULL,
                kind TEXT NOT NULL, product TEXT, tariff_id TEXT, country TEXT, text TEXT NOT NULL,
                created REAL NOT NULL, next_at REAL DEFAULT 0, attempts INTEGER DEFAULT 0,
                delivered INTEGER DEFAULT 0);
        ''')
        with self.db:
            for product in ('white', 'rwnode'):
                self.db.execute('INSERT OR IGNORE INTO sources(product) VALUES (?)', (product,))

    def close(self):
        self.db.close()

    def source(self, product):
        return dict(self.db.execute('SELECT * FROM sources WHERE product=?', (product,)).fetchone())

    def schedule(self, product, next_at):
        with self.db:
            self.db.execute('UPDATE sources SET next_at=? WHERE product=?', (next_at, product))

    def resume(self, product, now):
        with self.db:
            self.db.execute('UPDATE sources SET blocked=0,next_at=?,failures=0 WHERE product=?', (now, product))

    def _enqueue(self, key, kind, product, tariff_id, country, text, now):
        self.db.execute('''INSERT OR IGNORE INTO outbox
            (event_key,kind,product,tariff_id,country,text,created) VALUES (?,?,?,?,?,?,?)''',
            (key, kind, product, tariff_id, country, text, now))

    def failure(self, product, error, now, next_at, blocked):
        with self.db:
            source = self.source(product)
            failures = source['failures'] + 1
            incident = source['incident'] + (not source['error'])
            notified = source['notified']
            if (blocked or failures >= 3) and not notified:
                self._enqueue(f'source:{product}:{incident}:failure', 'service', product, None, None,
                              f'{product}: {error}. ' + ('Опрос остановлен; возобновление через /status.' if blocked else 'Повтор с увеличенной паузой.'), now)
                notified = 1
            self.db.execute('''UPDATE sources SET error=?,next_at=?,blocked=?,failures=?,incident=?,notified=?
                WHERE product=?''', (error, next_at, blocked, failures, incident, notified, product))
            self.db.execute("UPDATE subscriptions SET state='UNKNOWN' WHERE product=?", (product,))

    def success(self, product, items, now):
        if not items:
            raise ValueError('Empty catalog cannot replace a valid snapshot')
        with self.db:
            source = self.source(product)
            if source['notified']:
                self._enqueue(f"source:{product}:{source['incident']}:recovery", 'service', product, None, None,
                              f'{product}: источник восстановлен.', now)
            self.db.execute('UPDATE sources SET checked=?,error=NULL,blocked=0,failures=0,notified=0 WHERE product=?', (now, product))
            self.db.execute('DELETE FROM catalog WHERE product=?', (product,))
            indexed = {}
            for item in items:
                item = dict(item, observed=now)
                key = (str(item['tariff_id']), item['country'])
                indexed[key] = item
                self.db.execute('INSERT INTO catalog VALUES (?,?,?,?)', (product, *key, json.dumps(item)))
            for row in self.db.execute('SELECT * FROM subscriptions WHERE product=?', (product,)).fetchall():
                item = indexed.get((row['tariff_id'], row['country']))
                if item is None:
                    if not row['missing']:
                        self._enqueue(f"sub:{row['id']}:missing:{row['transition']}", 'catalog', product,
                                      row['tariff_id'], row['country'],
                                      f"Изменение каталога: {product} / {row['tariff_id']} / {row['country']} отсутствует. Подписка сохранена, состояние UNKNOWN.", now)
                    self.db.execute("UPDATE subscriptions SET state='UNKNOWN',missing=1 WHERE id=?", (row['id'],))
                    continue
                self._observe(row, item, now)

    def _observe(self, row, item, now):
        state = item['state']
        transition = row['transition'] + (state != row['confirmed'])
        if state == 'AVAILABLE' and row['confirmed'] != 'AVAILABLE':
            label = 'WHITe' if item['product'] == 'white' else 'RemnaNode'
            text = (f"Доступна новая покупка: {label}\n{item['name']} / {item['country']}\n"
                    f"Цена: {item['cost']} RUB / {item['period']}\n"
                    f"Наблюдение: {utc(now)}\nhttps://billing.wcloud.host/services")
            self._enqueue(f"sub:{row['id']}:available:{transition}", 'available', item['product'],
                          item['tariff_id'], item['country'], text, now)
        self.db.execute('''UPDATE subscriptions SET payload=?,state=?,confirmed=?,observed=?,transition=?,missing=0
            WHERE id=?''', (json.dumps(item), state, state, now, transition, row['id']))

    def catalog(self, product):
        return [json.loads(row[0]) for row in self.db.execute('SELECT payload FROM catalog WHERE product=? ORDER BY tariff_id,country', (product,))]

    def subscriptions(self):
        return [dict(json.loads(row['payload']), **dict(row)) for row in self.db.execute('SELECT * FROM subscriptions ORDER BY id')]

    def subscribe(self, keys, now, freshness):
        added = 0
        with self.db:
            for product, tariff_id, country in keys:
                stored = self.db.execute('SELECT payload FROM catalog WHERE product=? AND tariff_id=? AND country=?',
                                         (product, str(tariff_id), country)).fetchone()
                if stored is None:
                    continue
                item = json.loads(stored[0])
                cursor = self.db.execute('INSERT OR IGNORE INTO subscriptions(product,tariff_id,country,payload) VALUES (?,?,?,?)',
                                         (product, str(tariff_id), country, stored[0]))
                if not cursor.rowcount:
                    continue
                added += 1
                source = self.source(product)
                if not source['error'] and now - item['observed'] <= freshness:
                    row = self.db.execute('SELECT * FROM subscriptions WHERE id=?', (cursor.lastrowid,)).fetchone()
                    self._observe(row, item, item['observed'])
        return added

    def unsubscribe(self, subscription_id):
        with self.db:
            row = self.db.execute('SELECT * FROM subscriptions WHERE id=?', (subscription_id,)).fetchone()
            if row:
                self.db.execute('DELETE FROM outbox WHERE delivered=0 AND product=? AND tariff_id=? AND country=?',
                                (row['product'], row['tariff_id'], row['country']))
                self.db.execute('DELETE FROM subscriptions WHERE id=?', (subscription_id,))

    def bind_chat(self, chat_id):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO meta VALUES ('chat_id',?)", (str(chat_id),))

    def chat_id(self):
        row = self.db.execute("SELECT value FROM meta WHERE key='chat_id'").fetchone()
        return int(row[0]) if row else None

    def pending(self, now):
        row = self.db.execute('SELECT * FROM outbox WHERE delivered=0 AND next_at<=? ORDER BY id LIMIT 1', (now,)).fetchone()
        return dict(row) if row else None

    def event_text(self, event, now, freshness):
        text = event['text']
        if event['kind'] == 'available':
            row = self.db.execute('SELECT state,observed FROM subscriptions WHERE product=? AND tariff_id=? AND country=?',
                                  (event['product'], event['tariff_id'], event['country'])).fetchone()
            source = self.source(event['product'])
            if now - event['created'] > freshness or source['error'] or not row or row['state'] != 'AVAILABLE':
                state = row['state'] if row else 'подписка удалена'
                text = f"Историческое событие, не подтверждение текущего наличия.\n{text}\nПоследнее состояние: {state}; наблюдение: {utc(row['observed']) if row else 'нет данных'}."
        return text

    def sent(self, event_id):
        with self.db:
            self.db.execute('UPDATE outbox SET delivered=1 WHERE id=?', (event_id,))

    def retry(self, event_id, next_at):
        with self.db:
            self.db.execute('UPDATE outbox SET attempts=attempts+1,next_at=? WHERE id=?', (next_at, event_id))

    def queue_count(self):
        return self.db.execute('SELECT count(*) FROM outbox WHERE delivered=0').fetchone()[0]

    def heartbeat(self, now):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO meta VALUES ('heartbeat',?)", (str(now),))
