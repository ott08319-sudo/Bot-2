import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import random
import re
import secrets
import time
import uuid
from decimal import Decimal, InvalidOperation
from urllib.parse import parse_qs

import aiohttp
import asyncpg
from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import InlineKeyboardButton, KeyboardButton, ReplyKeyboardMarkup
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiohttp import web

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

try:
    from flyerapi import Flyer
except Exception:
    Flyer = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

# ========== КОНФИГУРАЦИЯ ==========
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or 0)
PORT = int(os.getenv("PORT", "8080") or 8080)
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").rstrip("/")

PIARFLOW_API_KEY = os.getenv("PIARFLOW_API_KEY", "").strip()
FLOWLY_API_KEY = os.getenv("FLOWLY_API_KEY", "").strip()
FLYER_API_KEY = os.getenv("FLYER_API_KEY", "").strip()
BRIZAHUB_API_KEY = os.getenv("BRIZAHUB_API_KEY", "").strip()
TRAFSLY_API_KEY = os.getenv("TRAFSLY_API_KEY", "").strip()
DARKBOOST_API_KEY = os.getenv("DARKBOOST_API_KEY", "").strip()

BYTECOIN_API_KEY = (
    os.getenv("BYTECOIN_API_KEY")
    or os.getenv("BC_API_KEY")
    or os.getenv("BYTE_API_KEY")
    or ""
).strip()
BYTECOIN_BASE = os.getenv("BYTECOIN_BASE", "https://bytecoin.space/api/public/v1").rstrip("/")

BRIZAHUB_BASE = os.getenv("BRIZAHUB_BASE", "https://api.brizahub.com").rstrip("/")
DARKBOOST_BASE = os.getenv("DARKBOOST_BASE", "https://darkboosts.com").rstrip("/")

FLOWLY_TIMEOUT = float(os.getenv("FLOWLY_TIMEOUT", "10"))
SPONSOR_AUTO_INTERVAL = max(0, int(os.getenv("SPONSOR_AUTO_INTERVAL", "12")))
SPONSOR_PANEL_WINDOW = 20 * 60
AUTOCHECK_INTERVAL = int(os.getenv("AUTOCHECK_INTERVAL", "1800"))
LAZY_THRESHOLD = int(os.getenv("LAZY_THRESHOLD", "5"))
LAZY_INTERVAL = int(os.getenv("LAZY_INTERVAL", "3600"))
CHECK_COOLDOWN = float(os.getenv("CHECK_COOLDOWN", "5"))
MAX_MAX_SPONSORS = int(os.getenv("MAX_MAX_SPONSORS", "25"))

# Ответы биржи, означающие «это задание больше не будет оплачено» — держать его бессмысленно.
TERMINAL_CHECK_REASONS = {
    "offer_unavailable", "order_unavailable", "order_inactive", "not_counted",
    "delivery_expired", "not_found", "removed", "expired",
}
TERMINAL_CHECK_TEXT = (
    "order not found", "order limit reached", "sponsor not found",
    "offer_unavailable", "not_counted", "no longer", "уже недоступно",
)

SERVICES_ALL = [
    "piarflow",
    "flowly",
    "flyer",
    "brizahub",
    "trafsly",
    "darkboost",
]

INCOMPLETE_STATUSES = {
    "incomplete",
    "pending",
    "waiting",
    "not_completed",
    "active",
}

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
flyer = Flyer(FLYER_API_KEY) if (Flyer and FLYER_API_KEY) else None

_pool: asyncpg.Pool | None = None
_http: aiohttp.ClientSession | None = None
_states: dict[int, str] = {}
_last: dict[int, float] = {}
_user_locks: dict[int, asyncio.Lock] = {}

def get_user_lock(user_id: int) -> asyncio.Lock:
    lock = _user_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _user_locks[user_id] = lock
    return lock

async def http() -> aiohttp.ClientSession:
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
    return _http

async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        _pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=15)
    return _pool

# ========== БАЗА ДАННЫХ ==========
async def init_db():
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                username TEXT DEFAULT '',
                language_code TEXT DEFAULT 'ru',
                balance DOUBLE PRECISION DEFAULT 0,
                referrer_id BIGINT,
                ref_rewarded BOOLEAN DEFAULT FALSE,
                referred_earned DOUBLE PRECISION DEFAULT 0,
                blocked BOOLEAN DEFAULT FALSE,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS sponsor_tasks (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                service TEXT NOT NULL,
                assignment_id TEXT NOT NULL,
                link TEXT NOT NULL,
                reward DOUBLE PRECISION DEFAULT 0,
                signature TEXT,
                task_type TEXT,
                provider_pool TEXT,
                status TEXT DEFAULT 'pending',
                created_at DOUBLE PRECISION DEFAULT 0,
                UNIQUE(user_id, service, assignment_id)
            )
        """)
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS confirmed_at DOUBLE PRECISION")
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS provider_price DOUBLE PRECISION")
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS normalized_price DOUBLE PRECISION")
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS provider_reason TEXT")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS sponsor_panels (
                user_id BIGINT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
                chat_id BIGINT NOT NULL,
                message_id BIGINT NOT NULL,
                links TEXT[] NOT NULL,
                opened_at DOUBLE PRECISION NOT NULL,
                expires_at DOUBLE PRECISION NOT NULL,
                next_check DOUBLE PRECISION NOT NULL,
                rendered TEXT NOT NULL DEFAULT ''
            )
        """)
        await db.execute("CREATE INDEX IF NOT EXISTS sponsor_panels_next_check_idx ON sponsor_panels (next_check)")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS error_log (
                id SERIAL PRIMARY KEY,
                service TEXT,
                error_type TEXT,
                message TEXT,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS lazy_watch (
                user_id BIGINT PRIMARY KEY,
                referrer_id BIGINT,
                created_at DOUBLE PRECISION DEFAULT 0,
                last_notified DOUBLE PRECISION DEFAULT 0,
                admin_notified BOOLEAN DEFAULT FALSE
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS custom_tasks (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                description TEXT DEFAULT '',
                link TEXT DEFAULT '',
                reward DOUBLE PRECISION DEFAULT 0,
                active BOOLEAN DEFAULT TRUE,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS custom_submissions (
                id SERIAL PRIMARY KEY,
                task_id INTEGER NOT NULL,
                user_id BIGINT NOT NULL,
                photo_file_id TEXT NOT NULL,
                status TEXT DEFAULT 'pending',
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS promo_codes (
                code TEXT PRIMARY KEY,
                amount DOUBLE PRECISION NOT NULL,
                max_uses INTEGER NOT NULL,
                used_count INTEGER DEFAULT 0,
                active BOOLEAN DEFAULT TRUE,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS promo_uses (
                user_id BIGINT NOT NULL,
                code TEXT NOT NULL,
                used_at DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, code)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS withdrawals (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                amount DOUBLE PRECISION NOT NULL,
                status TEXT DEFAULT 'pending',
                tx_id TEXT,
                error TEXT,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS daily_bonus (
                user_id BIGINT PRIMARY KEY,
                last_claim DOUBLE PRECISION DEFAULT 0,
                streak INTEGER DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS achievements (
                code TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                descr TEXT DEFAULT '',
                reward DOUBLE PRECISION DEFAULT 0,
                emoji TEXT DEFAULT '🏅',
                sort INTEGER DEFAULT 100
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS user_achievements (
                user_id BIGINT NOT NULL,
                code TEXT NOT NULL,
                unlocked_at DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, code)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS quest_claims (
                user_id BIGINT NOT NULL,
                quest TEXT NOT NULL,
                day TEXT NOT NULL,
                claimed_at DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, quest, day)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS webhook_events (
                event_id TEXT PRIMARY KEY,
                service TEXT,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
    # сеем достижения после освобождения соединения (избегаем вложенного acquire)
    await seed_achievements()

# ========== ХЕЛПЕРЫ И НАСТРОЙКИ ==========
def escape_html(text) -> str:
    return html.escape(str(text or ""), quote=False)

def fmt_money(val) -> str:
    try:
        v = float(val or 0)
    except Exception:
        return "0"
    if v.is_integer():
        return str(int(v))
    return f"{v:.4f}".rstrip("0").rstrip(".")

def user_display(user_id: int, username: str | None = None) -> str:
    un = (username or "").lstrip("@").strip()
    if un:
        return f'<a href="tg://user?id={user_id}">@{escape_html(un)}</a> (<code>{user_id}</code>)'
    return f'<a href="tg://user?id={user_id}">{user_id}</a>'

async def get_user_display(user_id: int) -> str:
    u = await get_user(user_id)
    return user_display(user_id, u["username"] if u else None)

async def get_setting(key: str, default=None):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT value FROM settings WHERE key=$1", key)
    return row["value"] if row and row["value"] is not None else default

async def set_setting(key: str, value):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            """
            INSERT INTO settings (key, value) VALUES ($1, $2)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
            """,
            key,
            str(value),
        )

async def get_reward() -> float:
    return float(await get_setting("reward", os.getenv("DEFAULT_REWARD", "100")))

async def get_max_sponsors() -> int:
    return int(await get_setting("max_sponsors", os.getenv("DEFAULT_MAX_SPONSORS", "10")))

async def get_min_withdraw() -> float:
    return float(await get_setting("min_withdraw", os.getenv("DEFAULT_MIN_WITHDRAW", "1000")))

async def get_ref_bonus() -> float:
    return float(await get_setting("ref_bonus", os.getenv("DEFAULT_REF_BONUS", "500")))

async def get_ref_subs() -> int:
    return int(await get_setting("ref_subs", os.getenv("DEFAULT_REF_SUBS", "5")))

async def get_webhook_secret() -> str:
    sec = (await get_setting("webhook_secret", "") or os.getenv("WEBHOOK_SECRET", "")).strip()
    if not sec:
        sec = secrets.token_urlsafe(24)
        await set_setting("webhook_secret", sec)
    return sec

async def is_service_enabled(service: str) -> bool:
    return (await get_setting(f"svc_{service}", "true")).lower() == "true"

async def set_service_enabled(service: str, enabled: bool):
    await set_setting(f"svc_{service}", "true" if enabled else "false")

async def get_service_priority() -> list[str]:
    """Порядок выдачи спонсоров: сервисы сверху вниз. Новые сервисы дописываются в конец."""
    raw = await get_setting("service_priority", "")
    order: list[str] = []
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                order = [str(x) for x in parsed if str(x) in SERVICES_ALL]
        except Exception:
            order = []
    for s in SERVICES_ALL:
        if s not in order:
            order.append(s)
    return order

async def set_service_priority(order: list[str]):
    clean = [s for s in order if s in SERVICES_ALL]
    for s in SERVICES_ALL:
        if s not in clean:
            clean.append(s)
    await set_setting("service_priority", json.dumps(clean))

async def get_priority_mode() -> str:
    """priority — по порядку сервисов, price — по цене задания (больше платят — выше), time — кто первым ответил."""
    mode = (await get_setting("priority_mode", "priority") or "priority").strip().lower()
    return mode if mode in ("priority", "price", "time") else "priority"

PRICE_SCALE_DEFAULTS = {"brizahub": 90.0}

async def get_price_scale(service: str) -> float:
    """Коэффициент приведения цены задания к рублям. Briza Hub платит в USDT, по умолчанию 90."""
    raw = await get_setting(f"price_scale_{service}", None)
    if raw not in (None, ""):
        try:
            return float(raw)
        except Exception:
            pass
    return float(PRICE_SCALE_DEFAULTS.get(service, 1.0))

async def scale_price(service: str, price):
    """None — цена неизвестна; иначе цена в рублях."""
    if price is None:
        return None
    try:
        p = float(str(price).replace(",", "."))
    except Exception:
        return None
    if p < 0:
        return None
    return round(p * await get_price_scale(service), 4)

async def normalize_price(service: str, price):
    """Приводит цену задания от сервиса к рублям. Понимает "3", 3, "3 ₽", "0.01955 USDT"."""
    s = await scale_price(service, price)
    if s is not None or price is None:
        return s
    # Строка с валютой: "3.00 RUB", "0.01955 USDT", "5 $"
    raw = str(price).strip().lower()
    if "usdt" in raw or "$" in raw:
        num = re.findall(r"[-+]?\d+(?:[.,]\d+)?", raw.replace(",", "."))
        if not num:
            return None
        try:
            return round(float(num[0]) * await get_price_scale(service), 4)
        except Exception:
            return None
    num = re.findall(r"\d+(?:[.,]\d+)?", raw)
    if not num:
        return None
    try:
        return round(float(num[0].replace(",", ".")) * await get_price_scale(service), 4)
    except Exception:
        return None

async def _price_coverage_text() -> str:
    pool = await get_pool()
    async with pool.acquire() as db:
        known = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE status='pending' AND normalized_price IS NOT NULL"
        )
        total = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE status='pending'"
        )
    return f"{int(known or 0)} из {int(total or 0)}"

async def rebase_prices():
    """Пересчитывает normalized_price в базе: при смене курса цены сортируются правильно без пересбора."""
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT DISTINCT service, provider_price FROM sponsor_tasks "
            "WHERE provider_price IS NOT NULL AND status='pending'"
        )
        for r in rows:
            norm = await normalize_price(r["service"], r["provider_price"])
            if norm is None:
                continue
            await db.execute(
                "UPDATE sponsor_tasks SET normalized_price=$3 "
                "WHERE service=$1 AND provider_price=$2 AND status='pending'",
                r["service"], r["provider_price"], norm,
            )
        known = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks "
            "WHERE status='pending' AND normalized_price IS NOT NULL"
        )
        total = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE status='pending'"
        )
    await set_setting("price_coverage", f"{int(known or 0)} из {int(total or 0)}")
    return int(known or 0), int(total or 0)

async def log_error(service: str, error_type: str, message: str):
    logging.error(f"[{service}:{error_type}] {message}")
    try:
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute(
                "INSERT INTO error_log (service, error_type, message, created_at) VALUES ($1,$2,$3,$4)",
                service,
                error_type,
                str(message)[:1000],
                time.time(),
            )
    except Exception:
        pass

# ========== ПОЛЬЗОВАТЕЛИ И ЗАДАНИЯ В БД ==========
async def register_user(user_id: int, referrer_id: int | None = None, username: str = "", language_code: str | None = "ru") -> bool:
    pool = await get_pool()
    un = (username or "").lstrip("@").strip()
    lang = language_code or "ru"
    async with pool.acquire() as db:
        valid_ref = None
        if referrer_id and referrer_id != user_id:
            ref_exists = await db.fetchval("SELECT 1 FROM users WHERE user_id=$1", referrer_id)
            if ref_exists:
                valid_ref = referrer_id
        inserted = await db.fetchval(
            """
            INSERT INTO users (user_id, username, language_code, referrer_id, created_at)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (user_id) DO NOTHING
            RETURNING user_id
            """,
            user_id,
            un,
            lang,
            valid_ref,
            time.time(),
        )
        if inserted is None:
            await db.execute(
                "UPDATE users SET username=COALESCE(NULLIF($2, ''), username), language_code=COALESCE($3, language_code) WHERE user_id=$1",
                user_id,
                un,
                lang,
            )
            return False
        return True

async def get_user(user_id: int):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetchrow("SELECT * FROM users WHERE user_id=$1", user_id)

async def get_user_lang(user_id: int) -> str:
    u = await get_user(user_id)
    return (u["language_code"] if u and u["language_code"] else "ru")

async def update_username(user_id: int, username: str | None = None, language_code: str | None = None):
    pool = await get_pool()
    un = (username or "").lstrip("@").strip()
    async with pool.acquire() as db:
        if language_code:
            await db.execute(
                "UPDATE users SET username=$2, language_code=$3 WHERE user_id=$1",
                user_id,
                un,
                language_code,
            )
        else:
            await db.execute("UPDATE users SET username=$2 WHERE user_id=$1", user_id, un)

async def add_balance(user_id: int, amount: float):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", float(amount), user_id)

async def find_user(query: str) -> int | None:
    q = query.strip()
    if q.lstrip("-").isdigit():
        u = await get_user(int(q))
        return int(q) if u else None
    un = q.lstrip("@").lower()
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT user_id FROM users WHERE LOWER(username)=$1", un)
    return int(row["user_id"]) if row else None

async def save_sponsor(
    user_id: int,
    service: str,
    assignment_id: str,
    link: str,
    reward: float,
    signature: str | None = None,
    task_type: str | None = None,
    provider_pool: str | None = None,
    provider_price: float | None = None,
    normalized_price: float | None = None,
):
    lnk = str(link).strip()
    aid = str(assignment_id).strip()
    if not lnk or not aid:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        already_sub = await db.fetchval(
            "SELECT 1 FROM sponsor_tasks WHERE user_id=$1 AND link=$2 AND status IN ('subscribed','unsubscribed','expired')",
            user_id,
            lnk,
        )
        if already_sub:
            return
        await db.execute(
            """
            INSERT INTO sponsor_tasks (
                user_id, service, assignment_id, link, reward, signature, task_type, provider_pool, status, created_at,
                provider_price, normalized_price
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', $9, $10, $11)
            ON CONFLICT (user_id, service, assignment_id) DO UPDATE SET
                link = EXCLUDED.link,
                created_at = EXCLUDED.created_at,
                reward = EXCLUDED.reward,
                signature = COALESCE(EXCLUDED.signature, sponsor_tasks.signature),
                task_type = COALESCE(EXCLUDED.task_type, sponsor_tasks.task_type),
                provider_pool = COALESCE(EXCLUDED.provider_pool, sponsor_tasks.provider_pool),
                provider_price = COALESCE(EXCLUDED.provider_price, sponsor_tasks.provider_price),
                normalized_price = COALESCE(EXCLUDED.normalized_price, sponsor_tasks.normalized_price)
            WHERE sponsor_tasks.status = 'pending'
            """,
            user_id,
            service,
            aid,
            lnk,
            float(reward),
            signature,
            task_type,
            provider_pool,
            time.time(),
            float(provider_price) if provider_price is not None else None,
            float(normalized_price) if normalized_price is not None else None,
        )

async def pending_tasks(user_id: int):
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """
            SELECT service, assignment_id, link, reward, signature, task_type, provider_pool
            FROM sponsor_tasks
            WHERE user_id=$1 AND status='pending'
            ORDER BY id ASC
            """,
            user_id,
        )
    return [
        (
            r["service"],
            r["assignment_id"],
            r["link"],
            r["reward"],
            r["signature"],
            r["task_type"],
            r["provider_pool"],
        )
        for r in rows
    ]

async def pending_links(user_id: int, limit: int = 10, since: float = 0) -> list[str]:
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """
            SELECT DISTINCT ON (link) link, id, service, normalized_price, provider_price
            FROM sponsor_tasks
            WHERE user_id=$1
              AND status='pending' AND created_at >= $2
              AND link NOT IN (
                  SELECT link FROM sponsor_tasks WHERE user_id=$1 AND status IN ('subscribed','unsubscribed','expired')
              )
            ORDER BY link, id ASC
            """,
            user_id, since,
        )
    mode = await get_priority_mode()
    order = await get_service_priority()
    rank = {s: i for i, s in enumerate(order)}
    if mode == "time":
        ordered = sorted(rows, key=lambda r: r["id"])
    elif mode == "price":
        # Сначала те, за кого платят больше (нормализовано в ₽). Задания без известной цены — в конце.
        # При равной цене решает порядок сервисов из этого же экрана.
        ordered = sorted(rows, key=lambda r: (
            -(float(r["normalized_price"]) if r["normalized_price"] is not None else -1.0),
            rank.get(r["service"], len(rank)),
            r["id"],
        ))
    else:
        ordered = sorted(rows, key=lambda r: (rank.get(r["service"], len(rank)), r["id"]))
    return [r["link"] for r in ordered[:limit]]

async def pending_count(user_id: int) -> int:
    pool = await get_pool()
    async with pool.acquire() as db:
        val = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='pending'",
            user_id,
        )
    return int(val or 0)

async def pending_by_service(user_id: int) -> dict[str, int]:
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT service, COUNT(*) AS c FROM sponsor_tasks WHERE user_id=$1 AND status='pending' GROUP BY service",
            user_id,
        )
    return {r["service"]: int(r["c"]) for r in rows}

async def expire_task(user_id: int, service: str, assignment_id: str, reason: str = "") -> bool:
    """Закрывает задание как истекшее: биржа сообщила, что оно больше не будет оплачено/недоступно.
    Такое задание больше не показывается и не проверяется."""
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("""
            UPDATE sponsor_tasks SET status='expired', confirmed_at=$4
            WHERE user_id=$1 AND service=$2 AND assignment_id=$3 AND status='pending'
            RETURNING id
        """, user_id, service, str(assignment_id), time.time())
    if row:
        logging.info("task expired: user=%s service=%s id=%s reason=%s",
                     user_id, service, assignment_id, reason)
        return True
    return False

async def credit_sponsor(user_id: int, service: str, assignment_id: str, link: str):
    """Успех: сумма (включая 0); None: нет нового начисления. Баланс и статус неразделимы."""
    pool = await get_pool()
    async with pool.acquire() as db, db.transaction():
        # Блокировка строки пользователя работает и между разными процессами.
        allowed = await db.fetchval(
            "SELECT NOT blocked FROM users WHERE user_id=$1 FOR UPDATE", user_id
        )
        if allowed is not True:
            return None
        row = await db.fetchrow("""
            UPDATE sponsor_tasks AS t SET status='subscribed', confirmed_at=$5
            WHERE t.user_id=$1 AND t.service=$2 AND t.assignment_id=$3
              AND t.link=$4 AND t.status='pending'
              AND NOT EXISTS (
                  SELECT 1 FROM sponsor_tasks AS old
                  WHERE old.user_id=t.user_id AND old.link=t.link
                    AND old.status IN ('subscribed','unsubscribed','expired')
              )
            RETURNING COALESCE(t.reward, 0) AS reward
        """, user_id, service, str(assignment_id), link, time.time())
        if row is None:
            return None
        reward = float(row["reward"])
        await db.execute("UPDATE users SET balance=COALESCE(balance, 0)+$2 WHERE user_id=$1", user_id, reward)
        return reward

async def set_task_reason(user_id: int, service: str, assignment_id: str, reason: str) -> None:
    """Сохраняет причину, по которой задание не оплачено (для панели и админки)."""
    if reason is None:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            """UPDATE sponsor_tasks SET provider_reason=$4
               WHERE user_id=$1 AND service=$2 AND assignment_id=$3 AND status='pending'""",
            user_id, service, str(assignment_id), (str(reason).strip()[:300] or None),
        )


async def save_provider_price(user_id: int, service: str, assignment_id: str, price) -> None:
    """Цена, которую биржа реально заплатила (в рублях) — для панели и аналитики."""
    try:
        value = float(price)
    except (TypeError, ValueError):
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            """UPDATE sponsor_tasks SET provider_price=$4, normalized_price=$4
               WHERE user_id=$1 AND service=$2 AND assignment_id=$3""",
            user_id, service, str(assignment_id), value,
        )


async def pending_reasons(user_id: int, links: list[str]) -> dict[str, str]:
    """link -> причина, почему ещё нет начисления (только незакрытые задания)."""
    if not links:
        return {}
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """SELECT DISTINCT ON (link) link, service, provider_reason, provider_price
               FROM sponsor_tasks
               WHERE user_id=$1 AND link=ANY($2::text[]) AND status IN ('pending','subscribed')
                 AND provider_reason IS NOT NULL AND provider_reason <> ''
               ORDER BY link, id DESC""",
            user_id, links,
        )
    out = {}
    for r in rows:
        svc = r["service"]
        label = {"darkboost": "DarkBoost"}.get(svc, svc)
        price = r["provider_price"]
        tail = f" · биржа платит {float(price):.2f} ₽" if price is not None else ""
        out[str(r["link"])] = f"{label}: {r['provider_reason']}{tail}"
    return out


async def count_total_subs(user_id: int) -> int:
    pool = await get_pool()
    async with pool.acquire() as db:
        val = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'",
            user_id,
        )
    return int(val or 0)

# ========== ЕЖЕДНЕВНЫЙ БОНУС ==========
async def get_daily_bonus_amount(streak: int) -> float:
    """Базовая награда растёт со стриком: base, base*1.5, base*2… (макс base*5)."""
    base = float(await get_setting("daily_bonus", os.getenv("DEFAULT_DAILY_BONUS", "25")))
    mult = min(1 + 0.5 * max(0, streak - 1), 5.0)
    return round(base * mult, 2)

async def get_daily_state(user_id: int):
    """Возвращает (можно_забрать, streak_сейчас, секунд_до_следующего)."""
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT last_claim, streak FROM daily_bonus WHERE user_id=$1", user_id)
    if not row:
        return True, 0, 0
    now = time.time()
    last = row["last_claim"] or 0
    elapsed = now - last
    # сутки по МСК не важны — берём скользящие 24 часа
    if elapsed >= 86400:
        # стрик жив, если не пропущено больше 48ч
        streak = int(row["streak"] or 0)
        return True, streak, 0
    return False, int(row["streak"] or 0), int(86400 - elapsed)

async def claim_daily_bonus(user_id: int):
    """Начисляет бонус с учётом стрика. Возвращает (amount, new_streak) или (None, 0) если рано."""
    pool = await get_pool()
    async with pool.acquire() as db:
        async with db.transaction():
            row = await db.fetchrow(
                "SELECT last_claim, streak FROM daily_bonus WHERE user_id=$1 FOR UPDATE", user_id
            )
            now = time.time()
            if row:
                last = row["last_claim"] or 0
                elapsed = now - last
                if elapsed < 86400:
                    return None, 0
                prev_streak = int(row["streak"] or 0)
                # пропуск больше 48ч — стрик сгорает
                new_streak = prev_streak + 1 if elapsed < 172800 else 1
            else:
                new_streak = 1
            amount = await get_daily_bonus_amount(new_streak)
            await db.execute(
                """INSERT INTO daily_bonus (user_id, last_claim, streak) VALUES ($1,$2,$3)
                   ON CONFLICT (user_id) DO UPDATE SET last_claim=$2, streak=$3""",
                user_id, now, new_streak
            )
            await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", amount, user_id)
            return amount, new_streak

# ========== ДОСТИЖЕНИЯ ==========
ACHIEVEMENTS = [
    # code, title, descr, reward, emoji, sort
    ("first_sub", "Первый шаг", "Выполни первое задание", 50, "👶", 10),
    ("subs_5", "Новичок", "5 подтверждённых подписок", 100, "🌱", 20),
    ("subs_10", "Уверенный старт", "10 подписок", 150, "🌿", 30),
    ("subs_25", "Опытный", "25 подписок", 300, "🌳", 40),
    ("subs_50", "Ветеран", "50 подписок", 600, "🏆", 50),
    ("subs_100", "Легенда", "100 подписок", 1500, "👑", 60),
    ("first_ref", "Агитатор", "Пригласи первого реферала", 100, "📣", 70),
    ("refs_5", "Лидер мнений", "5 рефералов", 400, "🗣", 80),
    ("streak_3", "Завсегдатай", "3 дня подряд бонуса", 75, "🔥", 90),
    ("streak_7", "Верный друг", "7 дней подряд", 200, "💎", 100),
    ("streak_30", "Железная воля", "30 дней подряд", 1000, "🧲", 110),
    ("first_withdraw", "Первая выплата", "Выведи первый раз", 100, "💸", 120),
    ("rich_1000", "Тысячник", "Баланс достиг 1000 монет", 200, "🤑", 130),
    ("rich_5000", "Богач", "Баланс достиг 5000 монет", 500, "💎", 140),
    ("screeenshot_3", "Скрин-мастер", "3 одобренных скрин-задания", 150, "📸", 150),
    ("all_services", "Полный комплект", "Подписки с 5+ разных сервисов", 250, "🧩", 160),
]

async def seed_achievements():
    pool = await get_pool()
    async with pool.acquire() as db:
        for code, title, descr, reward, emoji, sort in ACHIEVEMENTS:
            await db.execute(
                """INSERT INTO achievements (code, title, descr, reward, emoji, sort)
                   VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (code) DO NOTHING""",
                code, title, descr, reward, emoji, sort
            )

async def get_achievement(code: str):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetchrow("SELECT * FROM achievements WHERE code=$1", code)

async def list_achievements():
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch("SELECT * FROM achievements ORDER BY sort ASC")

async def user_has_achievement(user_id: int, code: str) -> bool:
    pool = await get_pool()
    async with pool.acquire() as db:
        return bool(await db.fetchval("SELECT 1 FROM user_achievements WHERE user_id=$1 AND code=$2", user_id, code))

async def grant_achievement(user_id: int, code: str) -> bool:
    """Выдаёт достижение с наградой. True — выдано впервые."""
    ach = await get_achievement(code)
    if not ach:
        return False
    pool = await get_pool()
    async with pool.acquire() as db:
        async with db.transaction():
            ins = await db.fetchval(
                """INSERT INTO user_achievements (user_id, code, unlocked_at) VALUES ($1,$2,$3)
                   ON CONFLICT (user_id, code) DO NOTHING RETURNING code""",
                user_id, code, time.time()
            )
            if ins is None:
                return False
            rw = float(ach["reward"] or 0)
            if rw > 0:
                await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", rw, user_id)
    # уведомление пользователю вне транзакции
    try:
        await bot.send_message(
            user_id,
            f"{ach['emoji']} <b>Новое достижение!</b>\n\n"
            f"<b>{escape_html(ach['title'])}</b>\n<i>{escape_html(ach['descr'])}</i>"
            + (f"\n\n💰 +<b>{fmt_money(ach['reward'])} монет</b>" if float(ach['reward'] or 0) > 0 else "")
        )
    except Exception:
        pass
    return True

async def check_achievements(user_id: int):
    """Пересчитывает и выдаёт все выполнимые достижения. Возвращает список новых кодов."""
    pool = await get_pool()
    async with pool.acquire() as db:
        subs = int(await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", user_id
        ) or 0)
        services_count = int(await db.fetchval(
            "SELECT COUNT(DISTINCT service) FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", user_id
        ) or 0)
        refs = int(await db.fetchval(
            "SELECT COUNT(*) FROM users WHERE referrer_id=$1", user_id
        ) or 0)
        u = await db.fetchrow("SELECT balance FROM users WHERE user_id=$1", user_id)
        balance = float(u["balance"] if u else 0)
        wd = int(await db.fetchval(
            "SELECT COUNT(*) FROM withdrawals WHERE user_id=$1 AND status='done'", user_id
        ) or 0)
        approved_shots = int(await db.fetchval(
            "SELECT COUNT(*) FROM custom_submissions WHERE user_id=$1 AND status='approved'", user_id
        ) or 0)
        streak = int(await db.fetchval(
            "SELECT streak FROM daily_bonus WHERE user_id=$1", user_id
        ) or 0)

    conditions = {
        "first_sub": subs >= 1,
        "subs_5": subs >= 5,
        "subs_10": subs >= 10,
        "subs_25": subs >= 25,
        "subs_50": subs >= 50,
        "subs_100": subs >= 100,
        "first_ref": refs >= 1,
        "refs_5": refs >= 5,
        "streak_3": streak >= 3,
        "streak_7": streak >= 7,
        "streak_30": streak >= 30,
        "first_withdraw": wd >= 1,
        "rich_1000": balance >= 1000,
        "rich_5000": balance >= 5000,
        "screeenshot_3": approved_shots >= 3,
        "all_services": services_count >= 5,
    }
    new = []
    for code, ok in conditions.items():
        if ok:
            if await grant_achievement(user_id, code):
                new.append(code)
    return new

# ========== ЕЖЕДНЕВНЫЕ КВЕСТЫ ==========
def _today_msk() -> str:
    """Дата по МСК в формате YYYY-MM-DD (для сброса квестов в полночь)."""
    msk = time.gmtime(time.time() + 3 * 3600)
    return time.strftime("%Y-%m-%d", msk)

QUESTS = [
    # key, title, target, reward
    ("subs", "Выполни 3 подписки сегодня", 3, 150),
    ("bonus", "Забери бонус дня", 1, 40),
    ("ref", "Пригласи друга по ссылке", 1, 200),
]

async def quest_progress(user_id: int):
    """Возвращает прогресс по сегодняшним квестам: [{key,title,target,done,reward,claimed}]."""
    day = _today_msk()
    pool = await get_pool()
    async with pool.acquire() as db:
        start_msk_today = time.time() - ((time.time() + 3 * 3600) % 86400)
        subs_today = int(await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed' AND COALESCE(confirmed_at, created_at) >= $2",
            user_id, start_msk_today
        ) or 0)
        bonus_today = int(await db.fetchval(
            "SELECT COUNT(*) FROM daily_bonus WHERE user_id=$1 AND last_claim >= $2",
            user_id, start_msk_today
        ) or 0)
        refs_today = int(await db.fetchval(
            "SELECT COUNT(*) FROM users WHERE referrer_id=$1 AND created_at >= $2",
            user_id, start_msk_today
        ) or 0)
        claimed_rows = await db.fetch(
            "SELECT quest FROM quest_claims WHERE user_id=$1 AND day=$2", user_id, day
        )
    claimed = {r["quest"] for r in claimed_rows}
    prog_values = {"subs": subs_today, "bonus": bonus_today, "ref": refs_today}
    out = []
    for key, title, target, reward in QUESTS:
        done = min(prog_values.get(key, 0), target)
        out.append({
            "key": key, "title": title, "target": target,
            "done": done, "reward": reward, "claimed": key in claimed,
        })
    return out

async def claim_quest(user_id: int, key: str):
    """Забирает награду за выполненный квест. Возвращает (ok, reward)."""
    day = _today_msk()
    quests = await quest_progress(user_id)
    q = next((x for x in quests if x["key"] == key), None)
    if not q or q["done"] < q["target"] or q["claimed"]:
        return False, 0
    pool = await get_pool()
    async with pool.acquire() as db:
        async with db.transaction():
            ins = await db.fetchval(
                """INSERT INTO quest_claims (user_id, quest, day, claimed_at) VALUES ($1,$2,$3,$4)
                   ON CONFLICT (user_id, quest, day) DO NOTHING RETURNING quest""",
                user_id, key, day, time.time()
            )
            if ins is None:
                return False, 0
            await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", float(q["reward"]), user_id)
    return True, float(q["reward"])

# ========== ПРОЧАЯ АНАЛИТИКА ==========
async def get_user_count() -> int:
    pool = await get_pool()
    async with pool.acquire() as db:
        return int(await db.fetchval("SELECT COUNT(*) FROM users") or 0)

async def get_daily_leaderboard(limit: int = 10):
    """Топ пользователей за сегодня по количеству новых подписок."""
    start = time.time() - ((time.time() + 3 * 3600) % 86400)
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            """SELECT user_id, COUNT(DISTINCT link) AS c
               FROM sponsor_tasks
               WHERE status='subscribed' AND COALESCE(confirmed_at, created_at) >= $1
               GROUP BY user_id ORDER BY c DESC LIMIT $2""",
            start, limit
        )

# ========== СЕГМЕНТЫ РАССЫЛКИ ==========
def _segment_where(seg: str):
    """Возвращает (SQL-условие, аргументы) для сегмента рассылки."""
    if seg == "nosubs":
        return ("NOT EXISTS (SELECT 1 FROM sponsor_tasks t WHERE t.user_id=u.user_id AND t.status='subscribed')", [])
    if seg == "active":
        return ("EXISTS (SELECT 1 FROM sponsor_tasks t WHERE t.user_id=u.user_id AND t.status='subscribed' AND t.created_at > $1)", [time.time() - 7 * 86400])
    if seg == "rich":
        return ("u.balance >= 1000", [])
    return ("TRUE", [])

# ========== УВЕДОМЛЕНИЯ И LAZY WATCH ==========
async def add_lazy_watch(user_id: int, referrer_id: int):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            """
            INSERT INTO lazy_watch (user_id, referrer_id, created_at, last_notified, admin_notified)
            VALUES ($1, $2, $3, 0, FALSE)
            ON CONFLICT (user_id) DO NOTHING
            """,
            user_id,
            referrer_id,
            time.time(),
        )

async def remove_lazy_watch(user_id: int):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("DELETE FROM lazy_watch WHERE user_id=$1", user_id)

async def notify_lazy_user(user_id: int) -> bool:
    try:
        await bot.send_message(
            user_id,
            random.choice(LAZY_USER_MSGS),
            reply_markup=get_menu(user_id),
        )
        return True
    except Exception:
        return False

async def notify_admin(text: str):
    if not ADMIN_ID:
        return
    try:
        await bot.send_message(ADMIN_ID, text, disable_web_page_preview=True)
    except Exception:
        pass

async def notify_admin_lazy(user_id: int, total_subs: int, mins: int):
    await notify_admin(
        f"😴 <b>Неактивный реферал</b>\n"
        f"👤 {await get_user_display(user_id)}\n"
        f"📊 Подписок: <b>{total_subs}/{LAZY_THRESHOLD}</b>\n"
        f"⏱ В боте: <b>{mins} мин.</b>"
    )

async def notify_admin_new_user(
    user_id: int,
    username_str: str,
    full_name: str,
    total_tasks: int,
    services_map: dict,
    ref_id: int | None,
):
    svc_str = ", ".join(f"{k}: {v}" for k, v in services_map.items()) if services_map else "нет"
    ref_str = f"\n🤝 Пригласил: {await get_user_display(ref_id)}" if ref_id else ""
    name_part = f" ({escape_html(full_name)})" if full_name else ""
    un_part = f" {escape_html(username_str)}" if username_str else ""
    await notify_admin(
        f"🆕 <b>Новый пользователь</b>\n"
        f"👤 <code>{user_id}</code>{un_part}{name_part}{ref_str}\n"
        f"🎯 Доступно заданий: <b>{total_tasks}</b> ({escape_html(svc_str)})"
    )

async def notify_admin_new_subs(user_id: int, new_subs: list, source_label: str = ""):
    total_rw = sum(float(x[2] or 0) for x in new_subs)
    lines = [
        f"✅ <b>Новые подписки ({escape_html(source_label)})</b>",
        f"👤 {await get_user_display(user_id)}",
        f"📦 Кол-во: <b>{len(new_subs)}</b> (+<b>{fmt_money(total_rw)} монет</b>)\n",
    ]
    for svc, aid, rw, lnk, tt in new_subs[:15]:
        target = lnk or aid
        lines.append(f"• <b>{escape_html(svc)}</b>: {escape_html(target)} (+{fmt_money(rw)})")
    await notify_admin("\n".join(lines))

async def notify_referrer(referrer_id: int, ref_username: str, ref_subs: int, ref_bonus: float):
    un_txt = f" (@{escape_html(ref_username)})" if ref_username else ""
    try:
        await bot.send_message(
            referrer_id,
            f"🎉 <b>Реферальный бонус!</b>\n\n"
            f"Ваш партнёр{un_txt} выполнил <b>{ref_subs}</b> подписок.\n"
            f"💰 Начислено: <b>+{fmt_money(ref_bonus)} монет</b>",
            reply_markup=get_menu(referrer_id),
        )
    except Exception:
        pass

# ========== ВЫВОД BYTECOIN ==========
async def bc_transfer(user_id: int, amount: float) -> dict:
    if not BYTECOIN_API_KEY:
        return {"status": "error", "error": "BYTECOIN_API_KEY не задан"}

    try:
        amount_str = format(Decimal(str(amount)), '.9f')
    except InvalidOperation:
        return {"status": "error", "error": "Недопустимая сумма"}

    s = await http()
    idem_key = uuid.uuid4().hex
    headers = {
        "X-API-Key": BYTECOIN_API_KEY,
        "Idempotency-Key": idem_key,
        "Content-Type": "application/json",
    }
    payload = {
        "user_id": int(user_id),
        "sum": amount_str,
    }
    try:
        async with s.post(f"{BYTECOIN_BASE}/service/transfer", json=payload, headers=headers) as r:
            body = await r.text()
            try:
                d = json.loads(body)
            except Exception:
                return {"status": "error", "error": f"HTTP {r.status}: {body[:120]}"}
            if r.status == 200 and (d.get("status") == "ok" or d.get("ok") is True or d.get("success") is True):
                tx_id = d.get("transaction_id") or d.get("tx_id") or d.get("id") or ""
                return {"status": "ok", "transaction_id": str(tx_id)}
            err = d.get("error") or d.get("message") or f"HTTP {r.status}"
            return {"status": "error", "error": str(err)}
    except Exception as e:
        await log_error("bytecoin", "transfer", str(e))
        return {"status": "error", "error": str(e)}

# ========== API: PIARFLOW ==========
async def get_piarflow(user_id: int):
    if not PIARFLOW_API_KEY:
        return []
    s = await http()
    limit = max(1, min(await get_max_sponsors(), 20))
    try:
        async with s.post(
            "https://piarflow.com/v1/sponsors",
            json={"user_id": int(user_id), "chat_id": int(user_id), "max_sponsors": limit},
            headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}"},
        ) as r:
            if r.status == 404:
                return []
            body = await r.text()
            if r.status != 200:
                await log_error("piarflow", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            if d.get("status") != "ok":
                return []
            out = []
            for x in d.get("sponsors") or []:
                lnk = str(x.get("link") or "").strip()
                if lnk:
                    out.append({"link": lnk, "price": x.get("price")})
            return out
    except Exception as e:
        await log_error("piarflow", "fetch", str(e))
        return []

async def check_piarflow(user_id: int, links: list[str]):
    if not PIARFLOW_API_KEY or not links:
        return []
    s = await http()
    try:
        async with s.post(
            "https://piarflow.com/v1/sponsors/check",
            json={"user_id": int(user_id), "links": links},
            headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}"},
        ) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("piarflow", "check_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            return d.get("results") or d.get("sponsors") or []
    except Exception as e:
        await log_error("piarflow", "check", str(e))
        return []

# ========== API: FLOWLY ==========
async def get_flowly(user_id: int, lang: str = "ru"):
    if not FLOWLY_API_KEY:
        return []
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/offers",
            headers={"Auth": FLOWLY_API_KEY},
            json={"tg_user_id": int(user_id), "lang": lang or "ru", "is_premium": False},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT),
        ) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("flowly", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            if d.get("status") == "ok":
                return []
            out = []
            for o in d.get("offers") or []:
                lnk = str(o.get("link") or "").strip()
                if lnk and not o.get("subscribed"):
                    out.append({"link": lnk, "name": o.get("name") or o.get("title"), "id": o.get("offer_id"), "price": o.get("price")})
            return out
    except Exception as e:
        await log_error("flowly", "fetch", str(e))
        return []

async def check_flowly(user_id: int, lang: str = "ru"):
    if not FLOWLY_API_KEY:
        return None, []
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/offers",
            headers={"Auth": FLOWLY_API_KEY},
            json={"tg_user_id": int(user_id), "lang": lang or "ru", "is_premium": False},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT),
        ) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("flowly", "check_http", f"HTTP {r.status}: {body[:200]}")
                return None, []
            d = json.loads(body)
            return d.get("status"), d.get("offers") or []
    except Exception as e:
        await log_error("flowly", "check", str(e))
        return None, []

async def check_flowly_offer(user_id: int, offer_id) -> tuple[bool, bool]:
    """Проверка одного оффера Flowly через POST /api/v1/check. Возвращает (подписан, закрыто)."""
    if not FLOWLY_API_KEY or offer_id is None:
        return False, False
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/check",
            headers={"Auth": FLOWLY_API_KEY},
            json={"tg_user_id": int(user_id),
                  "offer_id": int(offer_id) if str(offer_id).isdigit() else offer_id},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT),
        ) as r:
            if r.status == 404:
                # offer_unavailable / задание не выдавалось этому пользователю
                return False, True
            if r.status != 200:
                await log_error("flowly", "check_offer_http", f"HTTP {r.status}")
                return False, False
            d = await r.json()
            st = str(d.get("status") or "").lower()
            if st in ("subscribed", "ok", "completed"):
                return True, False
            if st == "offer_unavailable":
                return False, True
            return False, False
    except Exception as e:
        await log_error("flowly", "check_offer", str(e))
        return False, False

# ========== API: FLYER ==========
async def fetch_flyer(user_id: int, lang: str = "ru"):
    if not FLYER_API_KEY or not flyer:
        return []
    limit = max(1, min(await get_max_sponsors(), 20))
    try:
        tasks = await flyer.get_tasks(user_id=int(user_id), language_code=lang or "ru", limit=limit)
        if not tasks:
            return []
        out = []
        for t in tasks:
            if t.get("status") in INCOMPLETE_STATUSES:
                lnk = str(t.get("link") or t.get("url") or "").strip()
                sig = t.get("signature")
                tid = t.get("id") or sig
                if lnk and tid is not None:
                    out.append({
                        "id": str(tid),
                        "link": lnk,
                        "signature": sig,
                        "task": t.get("task") or t.get("type"),
                        "price": t.get("price") or t.get("reward"),
                    })
        return out
    except Exception as e:
        await log_error("flyer", "fetch", str(e))
        return []

async def check_flyer(signature: str) -> str:
    if not FLYER_API_KEY or not signature:
        return "incomplete"
    try:
        if flyer and hasattr(flyer, "check_task"):
            res = await flyer.check_task(signature=signature)
            if isinstance(res, str):
                return res
            if isinstance(res, dict):
                return str(res.get("status") or ("complete" if res.get("result") else "incomplete"))
        s = await http()
        async with s.post(
            "https://api.flyerservice.io/check_task",
            json={"key": FLYER_API_KEY, "signature": signature},
        ) as r:
            if r.status != 200:
                return "incomplete"
            d = await r.json()
            return str(d.get("status") or ("complete" if d.get("result") else "incomplete"))
    except Exception as e:
        await log_error("flyer", "check", str(e))
        return "incomplete"

# ========== API: BRIZAHUB ==========
async def get_brizahub(user):
    if not BRIZAHUB_API_KEY:
        return []
    s = await http()
    uid = int(user.id) if hasattr(user, "id") else int(user)
    lang = getattr(user, "language_code", None) or "ru"
    is_prem = bool(getattr(user, "is_premium", False))
    first_name = getattr(user, "first_name", None) or None
    limit = max(1, min(await get_max_sponsors(), 20))
    headers = {"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
    payload = {
        "user_id": uid,
        "limit": limit,
        "language_code": lang,
        "is_premium": is_prem,
        "smart_links": True,
        "mini_apps": True,
    }
    if first_name:
        payload["first_name"] = first_name
    try:
        async with s.post(
            f"{BRIZAHUB_BASE}/v1/tasks",
            json=payload,
            headers=headers,
        ) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("brizahub", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            out = []
            for t in d.get("tasks") or []:
                tid = t.get("task_id") if t.get("task_id") is not None else t.get("id")
                lnk = str(t.get("link") or t.get("url") or "").strip()
                if tid is not None and lnk:
                    out.append({
                        "id": str(tid),
                        "link": lnk,
                        "type": t.get("type") or t.get("kind"),
                        "price": t.get("price"),
                    })
            return out
    except Exception as e:
        await log_error("brizahub", "fetch", str(e))
        return []

async def check_brizahub(user_id: int, task_ids: list) -> set[str]:
    if not BRIZAHUB_API_KEY or not task_ids:
        return set()
    s = await http()
    headers = {"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
    completed = set()
    try:
        payload = {
            "user_id": int(user_id),
            "task_ids": [int(x) if str(x).isdigit() else str(x) for x in task_ids],
        }
        async with s.post(f"{BRIZAHUB_BASE}/v1/tasks/check", json=payload, headers=headers) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("brizahub", "check_http", f"HTTP {r.status}: {body[:200]}")
                return set()
            d = json.loads(body)
            for item in d.get("completed") or d.get("completed_ids") or []:
                if isinstance(item, dict):
                    val = item.get("task_id") if item.get("task_id") is not None else item.get("id")
                    if val is not None:
                        completed.add(str(val))
                elif item is not None:
                    completed.add(str(item))
            for item in d.get("results") or d.get("tasks") or []:
                if isinstance(item, dict):
                    st = str(item.get("status") or "").lower()
                    # BRIZA: pending = подписался, оплата через 24 ч — пользователя НУЖНО пропустить
                    if st in ("completed", "subscribed", "done", "ok", "pending") or _flag(item.get("completed")) or _flag(item.get("subscribed")):
                        val = item.get("task_id") if item.get("task_id") is not None else item.get("id")
                        if val is not None:
                            completed.add(str(val))
    except Exception as e:
        await log_error("brizahub", "check", str(e))
    return completed

# ========== API: TRAFSLY ==========
async def get_trafsly(user):
    if not TRAFSLY_API_KEY:
        return []
    s = await http()
    uid = int(user.id) if hasattr(user, "id") else int(user)
    lang = (getattr(user, "language_code", None) if hasattr(user, "language_code") else None) or "ru"
    is_prem = bool(getattr(user, "is_premium", False)) if hasattr(user, "is_premium") else False
    headers = {"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
    try:
        async with s.post(
            "https://api.trafsly.com/api/v1/get-sponsors",
            json={"user_id": uid, "language_code": lang, "is_premium": is_prem},
            headers=headers,
        ) as r:
            body = await r.text()
            if r.status != 200:
                await log_error("trafsly", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            out = []
            for x in d.get("sponsors") or []:
                lnk = str(x.get("link") or "").strip()
                if not lnk or "api.trafsly.com/go" in lnk or "/go?token=" in lnk:
                    continue
                aid = x.get("ads_id") if x.get("ads_id") is not None else x.get("id")
                if aid is not None:
                    out.append({
                        "id": str(aid),
                        "link": lnk,
                        "source": x.get("source"),
                        "provider_pool": x.get("provider_pool"),
                        "price": x.get("price"),
                    })
            return out
    except Exception as e:
        await log_error("trafsly", "fetch", str(e))
        return []

async def check_trafsly(user_id: int, ads_id: str, source=None, provider_pool=None) -> tuple[bool, bool]:
    """Возвращает (подписан, закрыто). Закрыто = задание больше не будет оплачено."""
    if not TRAFSLY_API_KEY:
        return False, False
    s = await http()
    headers = {"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
    payload = {
        "user_id": int(user_id),
        "ads_id": int(ads_id) if str(ads_id).isdigit() else str(ads_id),
    }
    if source:
        payload["source"] = source
    if provider_pool:
        payload["provider_pool"] = provider_pool
    try:
        async with s.post("https://api.trafsly.com/api/v1/confirm-subscription", json=payload, headers=headers) as r:
            if r.status != 200:
                return False, False
            d = await r.json()
            if not isinstance(d, dict):
                return False, False
            if _flag(d.get("subscribed")) or str(d.get("status") or "").lower() in ("subscribed", "ok", "completed"):
                return True, False
            if d.get("subscribed") is None and not d.get("status") and not d.get("credit_status"):
                return False, False
            # HTTP 200 + subscribed=false: отказ. Часть причин — окончательные.
            credit = str(d.get("credit_status") or "").lower()
            reason = str(d.get("message") or "").lower()
            closed = credit in TERMINAL_CHECK_REASONS or any(x in reason for x in TERMINAL_CHECK_TEXT)
            if closed:
                await log_error("trafsly", "closed_offer", f"ads_id={ads_id} {credit} {reason[:80]}")
            return False, closed
    except Exception as e:
        await log_error("trafsly", "check", str(e))
        return False, False

# ========== API: DARKBOOST ==========
# Причина, по которой рубли не начислены — человеческим языком, для админки и пользователя.
DARKBOOST_REASON_TEXT = {
    "not_subscribed": "не подписан (или подписка не подтверждена)",
    "subscribed_unpaid": "подписка есть, но биржа ещё не заплатила (ожидание провайдера)",
    "not_counted": "биржа не засчитала: подписка есть, выплаты по офферу нет",
    "antifraud": "антифрод: аккаунт помечен (твинк/фейк)",
    "retention": "действует гарантия удержания — выплата после проверки срока",
    "revoked": "начисление отозвано (отписка или нарушение)",
    "expired": "оффер/сессия истекли, нужен новый список",
    "no_offers": "по этому пользователю нет подходящих офферов",
    "busy": "биржа занята (параллельная проверка), надо повторить позже",
    "already": "уже оплачено раньше (повторная проверка ничего не добавляет)",
    "unknown": "биржа не дала внятного ответа",
}


def _db_payment_reason(payment_status: str) -> str:
    """status=ok пришёл, но rewarded=0 — объясняем по payment_status из /api/v1/check."""
    ps = str(payment_status or "").lower().strip()
    if ps in ("pending", "waiting", "processing", "provider_pending"):
        return DARKBOOST_REASON_TEXT["subscribed_unpaid"]
    if ps in ("not_counted", "no_payment", "unpaid", "provider_not_counted"):
        return DARKBOOST_REASON_TEXT["not_counted"]
    if ps in ("retention", "pending_retention"):
        return DARKBOOST_REASON_TEXT["retention"]
    if ps in ("revoked", "refunded", "chargeback"):
        return DARKBOOST_REASON_TEXT["revoked"]
    if ps in ("expired", "session_expired"):
        return DARKBOOST_REASON_TEXT["expired"]
    if not ps:
        return DARKBOOST_REASON_TEXT["subscribed_unpaid"]
    return f"{DARKBOOST_REASON_TEXT['subscribed_unpaid']} ({ps})"


def _db_reason_from_payload(d) -> tuple[str, str]:
    """Из ответа confirm-subscription/check-offer достаём код причины и текст."""
    if not isinstance(d, dict):
        return "unknown", ""
    credit = str(d.get("credit_status") or "").lower().strip()
    rstatus = str(d.get("reward_status") or "").lower().strip()
    message = str(d.get("message") or d.get("error") or "").strip()
    # Док (Цена и начисление): paid — запись в журнале наград есть; credited_rub_total —
    # итог уже проведённого начисления; rewarded_new=0 при повторе не отменяет выплату.
    if d.get("paid") is True or d.get("reward_id") is not None:
        if d.get("already_credited") is True:
            return "already", message
        return "paid", message
    try:
        total = float(d.get("credited_rub_total") or 0)
    except (TypeError, ValueError):
        total = 0.0
    if total > 0:
        return "already", message
    if d.get("already_credited") is True or credit == "already_credited":
        return "already", message
    if credit in ("paid", "credited"):
        return ("paid", message) if d.get("credited") else ("already", message)
    if credit in ("provider_not_counted", "not_counted", "not_credited", "provider_antifraud", "provider_no_credit"):
        return "not_counted", message
    if credit in ("revoked", "refunded"):
        return "revoked", message
    if rstatus == "pending_retention":
        return "retention", message
    if rstatus in ("pending", "waiting") or credit in ("pending", "waiting"):
        return "subscribed_unpaid", message
    if rstatus == "revoked":
        return "revoked", message
    return "subscribed_unpaid", message


def _darkboost_user_payload(user, uid: int, limit: int) -> dict:
    """Тело запроса спонсоров. Чем точнее профиль, тем больше и дороже офферов
    (док: username / first_name / language_code / is_premium — только реальные значения)."""
    payload = {"user_id": uid, "chat_id": uid, "max_sponsors": limit}
    username = getattr(user, "username", None)
    if username:
        payload["username"] = str(username).lstrip("@")
    first_name = getattr(user, "first_name", None)
    if first_name:
        payload["first_name"] = str(first_name)
    lang = getattr(user, "language_code", None)
    if lang:
        payload["language_code"] = str(lang)
    premium = getattr(user, "is_premium", None)
    if isinstance(premium, bool):
        payload["is_premium"] = premium
    return payload


# Почему биржа не дала офферов — показываем пользователю вместо «заданий нет».
DARKBOOST_FETCH_NOTE: dict[int, str] = {}


async def get_darkboost(user):
    if not DARKBOOST_API_KEY:
        return []
    s = await http()
    uid = int(user.id) if hasattr(user, "id") else int(user)
    limit = max(1, min(await get_max_sponsors(), 10))
    headers = {"Auth": DARKBOOST_API_KEY, "Content-Type": "application/json"}
    DARKBOOST_FETCH_NOTE.pop(uid, None)
    try:
        async with s.post(
            f"{DARKBOOST_BASE}/api/v1/sponsors?include_price=true",
            json=_darkboost_user_payload(user, uid, limit),
            headers=headers,
        ) as r:
            body = await r.text()
            if r.status in (401, 403):
                note = ("ключ DarkBoost не принят" if r.status == 401
                        else "бот в DarkBoost выключен или заблокирован")
                DARKBOOST_FETCH_NOTE[uid] = f"DarkBoost: {note} (HTTP {r.status})"
                await log_error("darkboost", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            if r.status != 200:
                DARKBOOST_FETCH_NOTE[uid] = f"DarkBoost: ошибка сервиса (HTTP {r.status})"
                await log_error("darkboost", "fetch_http", f"HTTP {r.status}: {body[:200]}")
                return []
            d = json.loads(body)
            st = str(d.get("status") or "").lower().strip()
            if st and st != "ok":
                if st in ("cooldown", "reset"):
                    secs = d.get("reset_seconds")
                    DARKBOOST_FETCH_NOTE[uid] = (
                        f"DarkBoost: новый список будет доступен через {int(secs)} с"
                        if secs else "DarkBoost: новый список пока недоступен, подождите")
                elif st == "no_offers":
                    DARKBOOST_FETCH_NOTE[uid] = "DarkBoost: подходящих офферов сейчас нет"
                elif st == "busy":
                    DARKBOOST_FETCH_NOTE[uid] = "DarkBoost: биржа занята, попробуйте через минуту"
                elif st == "expired":
                    DARKBOOST_FETCH_NOTE[uid] = DARKBOOST_REASON_TEXT["expired"]
                else:
                    DARKBOOST_FETCH_NOTE[uid] = f"DarkBoost: статус «{st}»"
                return []
            top_sid = d.get("session_id")
            out = []
            for t in d.get("sponsors") or []:
                aid = t.get("id") if t.get("id") is not None else t.get("ads_id")
                lnk = str(t.get("link") or "").strip()
                if aid is not None and lnk:
                    sid = t.get("session_id") if t.get("session_id") is not None else top_sid
                    out.append({
                        "id": str(aid),
                        "link": lnk,
                        "type": t.get("title") or t.get("type") or t.get("kind"),
                        "session_id": str(sid) if sid is not None else None,
                        "price": t.get("price_rub"),
                    })
            return out
    except Exception as e:
        await log_error("darkboost", "fetch", str(e))
    return []


def _flag(v) -> bool:
    """Булев флаг из ответа сервиса: true / "true" / 1 / "ok" / "yes" — всё это да."""
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v == 1
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1", "yes", "ok", "subscribed", "completed", "done")
    return False


def _db_truthy(v) -> bool:
    """DarkBoost в разных ответах отдаёт true / "true" / 1. Принимаем всё это."""
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v == 1
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1", "yes", "ok", "subscribed")
    return False


async def _check_darkboost_single(user_id: int, offer_id: str, session_id=None) -> dict:
    """Проверка одного оффера. Основной путь — confirm-subscription, запасной — legacy check-offer.
    Возвращает dict: {"ok": bool, "reason": код, "message": текст, "credited": float}."""
    if not DARKBOOST_API_KEY:
        return {"ok": False, "reason": "no_key", "message": "ключ DarkBoost не задан", "credited": 0.0}
    s = await http()
    headers = {"Auth": DARKBOOST_API_KEY, "Content-Type": "application/json"}
    base = {"user_id": int(user_id), "ads_id": str(offer_id)}
    if session_id is not None and str(session_id) != "":
        base["session_id"] = int(session_id) if str(session_id).isdigit() else str(session_id)

    last = {"ok": False, "reason": "unknown", "message": "", "credited": 0.0}
    for path, payload in (
        ("/api/v1/confirm-subscription", dict(base)),
        ("/api/v1/check-offer", {**base, "offer_id": str(offer_id)}),
    ):
        try:
            async with s.post(f"{DARKBOOST_BASE}{path}", json=payload, headers=headers) as r:
                body = await r.text()
                if r.status in (401, 403):
                    return {"ok": False, "reason": "auth", "message": f"HTTP {r.status}: ключ/бот", "credited": 0.0}
                if r.status == 404:
                    last = {"ok": False, "reason": "expired", "message": "оффер не найден в сессии (404)", "credited": 0.0}
                    continue
                if r.status != 200:
                    last = {"ok": False, "reason": "unknown", "message": f"HTTP {r.status}: {body[:120]}", "credited": 0.0}
                    continue
                try:
                    d = json.loads(body)
                except ValueError:
                    last = {"ok": False, "reason": "unknown", "message": body[:120], "credited": 0.0}
                    continue
                if not isinstance(d, dict):
                    continue
                credited = 0.0
                for money_key in ("credited", "credited_rub_total", "reward_rub", "reward_rub_total"):
                    try:
                        value = float(d.get(money_key) or 0)
                    except (TypeError, ValueError):
                        value = 0.0
                    if value > 0:
                        credited = value
                        break
                sub = None
                for key in ("subscribed", "is_subscribed"):
                    if key in d:
                        sub = _db_truthy(d.get(key))
                        break
                status = str(d.get("status") or "").lower().strip()
                if sub is False:
                    reason, message = _db_reason_from_payload(d)
                    last = {"ok": False, "reason": "not_subscribed", "message": message or "подписка не подтверждена", "credited": 0.0}
                    continue
                if sub is None and not (status in ("ok", "subscribed") or _flag(d.get("ok"))):
                    last = {"ok": False, "reason": "unknown", "message": status or "нет поля subscribed", "credited": 0.0}
                    continue
                reason, message = _db_reason_from_payload(d)
                return {"ok": True, "reason": reason, "message": message, "credited": credited}
        except Exception as e:
            await log_error("darkboost", "check_offer", f"{path}: {e}")
            last = {"ok": False, "reason": "unknown", "message": str(e)[:120], "credited": 0.0}
    return last


def _db_missing_tokens(missing) -> set:
    """Достаём из missing[] любые идентификаторы, по которым можно сопоставить задание."""
    tokens = set()
    keys = ("id", "ads_id", "offer_id", "sponsor_id", "link", "offer_link", "url", "channel_id")
    for m in missing or []:
        if isinstance(m, (str, int)):
            tokens.add(str(m))
        elif isinstance(m, dict):
            for k in keys:
                if m.get(k) is not None:
                    tokens.add(str(m[k]))
    return tokens


async def check_darkboost(user_id, db_tasks, link_map=None, reasons=None, credited_map=None):
    """Проверяет задания DarkBoost по сессиям.

    статус "ok" — подтверждены все, "not_ok" — в missing[] те, кто не подписан.
    Любой другой статус и нераспознанный missing[] — проверяем поштучно.
    В reasons (dict aid -> текст) складываем человеческую причину, почему нет начисления.
    """
    if not DARKBOOST_API_KEY or not db_tasks:
        return set()
    s = await http()
    headers = {"Auth": DARKBOOST_API_KEY, "Content-Type": "application/json"}
    completed = set()
    link_map = link_map or {}
    reasons = reasons if reasons is not None else {}
    credited_map = credited_map if credited_map is not None else {}

    by_session: dict[str, list[str]] = {}
    no_session: list[str] = []
    for aid, sid in db_tasks:
        if sid:
            by_session.setdefault(str(sid), []).append(str(aid))
        else:
            no_session.append(str(aid))

    async def confirm_all(aids, sid=None, why_default=None):
        for aid in aids:
            res = await _check_darkboost_single(user_id, aid, sid)
            if res.get("ok"):
                completed.add(aid)
                reasons.pop(aid, None)  # прежняя причина (например «биржа занята») больше не верна
                if res.get("credited"):
                    credited_map[aid] = res["credited"]
                if res.get("reason") in ("subscribed_unpaid", "not_counted", "retention", "already", "revoked"):
                    reasons[aid] = DARKBOOST_REASON_TEXT.get(res["reason"], res["reason"])
            else:
                code = res.get("reason") or "unknown"
                reasons[aid] = DARKBOOST_REASON_TEXT.get(code, code) + (
                    f" — {res['message']}" if res.get("message") else "")

    for sid, aids in by_session.items():
        try:
            payload = {
                "user_id": int(user_id),
                "chat_id": int(user_id),
                "session_id": int(sid) if sid.isdigit() else sid,
            }
            async with s.post(f"{DARKBOOST_BASE}/api/v1/check", json=payload, headers=headers) as r:
                body = await r.text()
                if r.status != 200:
                    await log_error("darkboost", "check_http", f"HTTP {r.status}: {body[:200]}")
                    await confirm_all(aids, sid)
                    continue

                try:
                    d = json.loads(body)
                except ValueError:
                    await log_error("darkboost", "check_json", body[:200])
                    await confirm_all(aids, sid)
                    continue
                if not isinstance(d, dict):
                    await confirm_all(aids, sid)
                    continue

                st = str(d.get("status") or "").lower()

                if st == "ok":
                    completed.update(aids)
                    # Док: status=ok значит «обязательная часть выполнена», но деньги могли не прийти.
                    # completed:1 + rewarded:0 → оплаты нет, причина в payment_status.
                    try:
                        rewarded = int(d.get("rewarded") or 0)
                    except (TypeError, ValueError):
                        rewarded = 0
                    pay = str(d.get("payment_status") or "").lower().strip()
                    try:
                        rub = float(d.get("reward_rub_total") or 0)
                    except (TypeError, ValueError):
                        rub = 0.0
                    if rewarded <= 0:
                        for aid in aids:
                            reasons[aid] = _db_payment_reason(pay)
                    else:
                        for aid in aids:
                            reasons.pop(aid, None)
                    continue

                if st == "not_ok":
                    missing_tokens = _db_missing_tokens(d.get("missing"))
                    unknown = []
                    for aid in aids:
                        lnk = str(link_map.get(aid) or "")
                        if missing_tokens and (aid in missing_tokens or (lnk and lnk in missing_tokens)):
                            reasons[aid] = DARKBOOST_REASON_TEXT["not_subscribed"]
                            continue
                        if missing_tokens:
                            completed.add(aid)
                        else:
                            unknown.append(aid)
                    if unknown:
                        await confirm_all(unknown, sid)
                    continue

                if st == "expired":
                    # Док: assignment провайдера истёк — задание закрываем, иначе висит вечно.
                    for aid in aids:
                        await expire_task(user_id, "darkboost", aid, "provider says expired")
                        reasons[aid] = DARKBOOST_REASON_TEXT["expired"]
                    continue

                if st in ("cooldown", "reset"):
                    # Док: cooldown → ждать reset_seconds; expired → нужна новая сессия.
                    text = DARKBOOST_REASON_TEXT["expired"] if st == "expired" else (
                        f"новая сессия пока не разрешена — подождите "
                        f"{int(d.get('reset_seconds') or 0)} с" if d.get("reset_seconds")
                        else "новая сессия пока не разрешена, подождите")
                    for aid in aids:
                        reasons[aid] = text
                    continue

                if st in ("no_offers", "busy") or d.get("retry_after_ms") or not st:
                    await log_error("darkboost", "check_status", f"status={st or '—'} session={sid}")
                    for aid in aids:
                        reasons[aid] = DARKBOOST_REASON_TEXT.get(
                            "busy" if st == "busy" or d.get("retry_after_ms") else "no_offers",
                            "нет ответа")
                await confirm_all(aids, sid)
        except Exception as e:
            await log_error("darkboost", "check", str(e))
            try:
                await confirm_all(aids, sid)
            except Exception:
                pass

    for aid in no_session:
        res = await _check_darkboost_single(user_id, aid)
        if res.get("ok"):
            completed.add(aid)
            if res.get("credited"):
                credited_map[aid] = res["credited"]
        else:
            code = res.get("reason") or "unknown"
            reasons[aid] = DARKBOOST_REASON_TEXT.get(code, code)

    return completed


# ========== СБОР (с учётом выключенных) ==========
async def collect_sponsors(user):
    uid = user.id
    lang = getattr(user, "language_code", None) or await get_user_lang(uid) or "ru"
    reward = await get_reward()

    async def _call(name, coro):
        if await is_service_enabled(name):
            return await coro
        return []

    results = await asyncio.gather(
        _call("piarflow", get_piarflow(uid)),
        _call("flowly", get_flowly(uid, lang)),
        _call("flyer", fetch_flyer(uid, lang)),
        _call("brizahub", get_brizahub(user)),
        _call("trafsly", get_trafsly(user)),
        _call("darkboost", get_darkboost(user)),
        return_exceptions=True,
    )
    piarflow, flowly, flyer_, brizahub, trafsly, darkboost = results

    def price_of(service, item):
        return item.get("price")

    if isinstance(piarflow, list):
        for x in piarflow:
            if x.get("link"):
                await save_sponsor(uid, "piarflow", x["link"], x["link"], reward,
                                   provider_price=price_of("piarflow", x),
                                   normalized_price=await normalize_price("piarflow", price_of("piarflow", x)))
    if isinstance(flowly, list):
        for x in flowly:
            if x.get("link"):
                await save_sponsor(uid, "flowly", x["link"], x["link"], reward,
                                   signature=str(x["id"]) if x.get("id") is not None else None,
                                   task_type=x.get("name"),
                                   provider_price=price_of("flowly", x),
                                   normalized_price=await normalize_price("flowly", price_of("flowly", x)))
    if isinstance(flyer_, list):
        for x in flyer_:
            if x.get("link") and x.get("id"):
                await save_sponsor(uid, "flyer", str(x["id"]), x["link"], reward,
                                   signature=x.get("signature"), task_type=x.get("task"),
                                   provider_price=price_of("flyer", x),
                                   normalized_price=await normalize_price("flyer", price_of("flyer", x)))
    if isinstance(brizahub, list):
        for x in brizahub:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(uid, "brizahub", str(x["id"]), x["link"], reward,
                                   task_type=x.get("type"),
                                   provider_price=price_of("brizahub", x),
                                   normalized_price=await normalize_price("brizahub", price_of("brizahub", x)))
    if isinstance(trafsly, list):
        for x in trafsly:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(
                    uid, "trafsly", str(x["id"]), x["link"], reward,
                    signature=x.get("source"), provider_pool=x.get("provider_pool"),
                    provider_price=price_of("trafsly", x),
                    normalized_price=await normalize_price("trafsly", price_of("trafsly", x)),
                )
    if isinstance(darkboost, list):
        for x in darkboost:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(
                    uid, "darkboost", str(x["id"]), x["link"], reward,
                    task_type=x.get("type"), provider_pool=x.get("session_id"),
                    provider_price=price_of("darkboost", x),
                    normalized_price=await normalize_price("darkboost", price_of("darkboost", x)),
                )
    await set_setting("price_coverage", await _price_coverage_text())

# ========== РЕФЕРАЛЬНОЕ НАЧИСЛЕНИЕ (АТОМАРНОЕ) ==========
async def process_referral_reward(user_id: int):
    ref_bonus = await get_ref_bonus()
    ref_subs = await get_ref_subs()
    pool = await get_pool()
    rewarded = None

    async with pool.acquire() as db:
        async with db.transaction():
            rewarded = await db.fetchrow("""
                UPDATE users u SET ref_rewarded=TRUE
                WHERE u.user_id=$1
                  AND u.referrer_id IS NOT NULL
                  AND u.referrer_id <> u.user_id
                  AND u.ref_rewarded IS NOT TRUE
                  AND (
                      SELECT COUNT(DISTINCT t.link)
                      FROM sponsor_tasks t
                      WHERE t.user_id=u.user_id
                        AND t.status='subscribed'
                  ) >= $2
                RETURNING u.referrer_id, u.username
            """, user_id, ref_subs)

            if rewarded and ref_bonus > 0:
                await db.execute("""
                    UPDATE users
                    SET balance=balance+$1,
                        referred_earned=referred_earned+$1
                    WHERE user_id=$2
                """, ref_bonus, rewarded["referrer_id"])

            # --- 2-й уровень: процент от бонуса достаётся рефереру реферера ---
            lvl2_pct = float(os.getenv("DEFAULT_REF_LVL2_PCT", "10"))
            try:
                lvl2_pct = float(await db.fetchval("SELECT value FROM settings WHERE key='ref_lvl2_pct'") or lvl2_pct)
            except Exception:
                pass
            lvl2_reward = 0.0
            lvl2_id = None
            if rewarded and lvl2_pct > 0 and ref_bonus > 0:
                lvl2_id = await db.fetchval(
                    "SELECT referrer_id FROM users WHERE user_id=$1", rewarded["referrer_id"]
                )
                if lvl2_id and lvl2_id != rewarded["referrer_id"] and lvl2_id != user_id:
                    lvl2_reward = round(ref_bonus * lvl2_pct / 100.0, 2)
                    if lvl2_reward > 0:
                        await db.execute(
                            "UPDATE users SET balance=balance+$1, referred_earned=referred_earned+$1 WHERE user_id=$2",
                            lvl2_reward, lvl2_id
                        )

    if rewarded and ref_bonus > 0:
        await notify_referrer(
            rewarded["referrer_id"],
            rewarded["username"] or "",
            ref_subs,
            ref_bonus
        )
    if lvl2_id and lvl2_reward > 0:
        try:
            await bot.send_message(
                lvl2_id,
                f"🌐 <b>Второй уровень</b>\n\nВаш реферал привёл нового пользователя — вам начислено <b>{fmt_money(lvl2_reward)} монет</b>"
            )
        except Exception:
            pass

# ========== ПРОВЕРКА ==========
async def check_all(user_id, links, source_label):
    """Проверяет только показанные ссылки. Вызывается под get_user_lock."""
    tasks = await pending_tasks(user_id)
    enabled = {svc for svc in {t[0] for t in tasks} if await is_service_enabled(svc)}
    visible = set(links)
    grouped = {}
    for task in tasks:
        if task[0] in enabled and task[2] in visible:
            grouped.setdefault(task[0], []).append(task)

    async def verify(service, rows):
        if service == "piarflow":
            result = await check_piarflow(user_id, list(dict.fromkeys(r[2] for r in rows)))
            ids, dead = set(), set()
            for item in result:
                if not isinstance(item, dict):
                    continue
                st = str(item.get("status") or "").lower()
                if _flag(st):
                    ids.add(item.get("link"))
                elif st in ("not_counted", "offer_unavailable", "removed", "expired"):
                    # сервис сказал: это задание больше не будет оплачено — закрываем,
                    # чтобы оно не висело в списке до бесконечности
                    dead.add(item.get("link"))
            for r in rows:
                if r[2] in dead:
                    await expire_task(user_id, "piarflow", r[1], "provider says closed")
            return [r for r in rows if r[2] in ids]
        if service == "brizahub":
            ids = await check_brizahub(user_id, [r[1] for r in rows])
            return [r for r in rows if str(r[1]) in ids]
        if service == "darkboost":
            why: dict[str, str] = {}
            paid: dict[str, float] = {}
            ids = await check_darkboost(user_id, [(r[1], r[6]) for r in rows],
                                       {r[1]: r[2] for r in rows}, why, paid)
            for aid, rub in paid.items():
                await set_task_reason(user_id, "darkboost", aid, None)
                await save_provider_price(user_id, "darkboost", aid, rub)
            for aid, text in why.items():
                await set_task_reason(user_id, "darkboost", aid, text)
            for r in rows:
                # подписка подтверждена и выплата прошла — старую причину убираем
                if str(r[1]) in ids and not why.get(str(r[1])):
                    await set_task_reason(user_id, "darkboost", str(r[1]), "")
            return [r for r in rows if str(r[1]) in ids]

        async def one(row):
            _, aid, _, _, signature, _, provider_pool = row
            if service == "trafsly":
                ok, closed = await check_trafsly(user_id, aid, signature, provider_pool)
            elif service == "flowly" and signature:
                ok, closed = await check_flowly_offer(user_id, signature)
            elif service == "flyer" and signature:
                ok, closed = (await check_flyer(signature) == "complete"), False
            else:
                ok, closed = False, False
            if closed:
                await expire_task(user_id, service, aid, "provider says closed")
            return ok

        # Ограничиваем одновременные запросы к одному сервису.
        out = []
        for pos in range(0, len(rows), 4):
            chunk = rows[pos:pos+4]
            results = await asyncio.gather(*(one(row) for row in chunk), return_exceptions=True)
            out.extend(row for row, ok in zip(chunk, results) if ok is True)
        return out

    new_subs = []
    jobs = [asyncio.create_task(verify(service, rows)) for service, rows in grouped.items()]
    try:
        for job in asyncio.as_completed(jobs):
            try:
                confirmed = await job
            except Exception:
                logging.exception("Sponsor provider check failed")
                continue
            for svc, aid, link, _, _, task_type, _ in confirmed:
                reward = await credit_sponsor(user_id, svc, aid, link)
                if reward is not None:
                    new_subs.append((svc, aid, reward, link, task_type))
            if confirmed:
                # Не ждём самый медленный сервис, чтобы убрать подтверждённую кнопку.
                try:
                    await refresh_sponsor_panel(user_id)
                except Exception:
                    logging.exception("Sponsor panel refresh failed")
    finally:
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
    if new_subs:
        for fn, args in (
            (process_referral_reward, (user_id,)),
            (check_achievements, (user_id,)),
        ):
            try:
                await fn(*args)
            except Exception:
                logging.exception("Sponsor post-credit hook failed")
        try:
            await notify_admin_new_subs(user_id, new_subs, source_label=source_label)
        except Exception:
            logging.exception("Sponsor notification failed")
    return len(new_subs)

# ========== ВОРКЕРЫ ==========
async def autocheck_worker():
    await asyncio.sleep(300)
    while True:
        try:
            if await get_setting("autocheck", "true") == "true":
                pool = await get_pool()
                async with pool.acquire() as db:
                    rows = await db.fetch(
                        "SELECT user_id, username, language_code FROM users WHERE blocked = FALSE AND created_at > $1 LIMIT 500",
                        time.time() - 86400
                    )
                for r in rows:
                    uid = r["user_id"]
                    try:
                        try:
                            tg = await bot.get_chat(uid)
                            if tg.username:
                                await update_username(uid, tg.username)
                        except Exception:
                            pass
                        async with get_user_lock(uid):
                            if await load_sponsor_panel(uid):
                                continue
                            before = await pending_count(uid)
                            user = types.User(
                                id=uid,
                                is_bot=False,
                                first_name="",
                                language_code=r["language_code"] or "ru",
                                username=r["username"] or ""
                            )
                            await collect_sponsors(user)
                            after = await pending_count(uid)
                        if after > before:
                            try:
                                await bot.send_message(
                                    uid,
                                    f"🔔 <b>Новые задания</b>\n\n🎯 Доступно: <b>{after - before}</b>\nОткройте «🚀 Задания»."
                                )
                            except Exception:
                                pass
                    except Exception as e:
                        logging.error(f"autocheck {uid}: {e}")
                    await asyncio.sleep(0.5)
            await asyncio.sleep(AUTOCHECK_INTERVAL)
        except Exception as e:
            logging.error(f"autocheck_worker: {e}")
            await asyncio.sleep(600)

async def lazy_worker():
    await asyncio.sleep(60)
    while True:
        try:
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch("SELECT user_id, referrer_id, created_at, last_notified, admin_notified FROM lazy_watch")
            for r in rows:
                uid = r["user_id"]
                try:
                    total = await count_total_subs(uid)
                    if total >= LAZY_THRESHOLD:
                        await remove_lazy_watch(uid)
                        continue
                    if await pending_count(uid) == 0:
                        continue
                    if time.time() - (r["last_notified"] or 0) < LAZY_INTERVAL:
                        continue
                    if await notify_lazy_user(uid):
                        pool2 = await get_pool()
                        async with pool2.acquire() as db:
                            await db.execute("UPDATE lazy_watch SET last_notified=$1 WHERE user_id=$2", time.time(), uid)
                        if not r["admin_notified"]:
                            mins = int((time.time() - (r["created_at"] or time.time())) / 60)
                            await notify_admin_lazy(uid, total, mins)
                            pool3 = await get_pool()
                            async with pool3.acquire() as db:
                                await db.execute("UPDATE lazy_watch SET admin_notified=TRUE WHERE user_id=$1", uid)
                except Exception as e:
                    logging.error(f"lazy check {uid}: {e}")
                await asyncio.sleep(0.3)
            await asyncio.sleep(LAZY_INTERVAL)
        except Exception as e:
            logging.error(f"lazy_worker: {e}")
            await asyncio.sleep(120)

# ========== ДИАГНОСТИКА ==========
async def diagnose_service(name, key, checker):
    if not key:
        return f"❌ <b>{name}</b> — ключ не задан"
    t0 = time.time()
    try:
        res = await checker()
        dt = int((time.time() - t0) * 1000)
        if res.get("error"):
            return f"❌ <b>{name}</b> — {res['error']} ({dt}мс)"
        cnt, extra = res.get("count", 0), res.get("extra", "")
        if cnt > 0:
            return f"✅ <b>{name}</b> — {cnt} заданий ({dt}мс){extra}"
        return f"🟡 <b>{name}</b> — 0 заданий ({dt}мс){extra}"
    except Exception as e:
        dt = int((time.time() - t0) * 1000)
        return f"❌ <b>{name}</b> — {escape_html(str(e)[:100])} ({dt}мс)"

async def _diag_piarflow():
    s = await http()
    async with s.post(
        "https://piarflow.com/v1/sponsors",
        json={"user_id": ADMIN_ID, "chat_id": ADMIN_ID, "max_sponsors": 5},
        headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}"}
    ) as r:
        body = await r.text()
        if r.status == 404:
            return {"count": 0, "extra": " (нет офферов)"}
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        if d.get("status") == "ok":
            return {"count": len(d.get("sponsors", []))}
        return {"error": d.get("message", "unknown"), "count": 0}

async def _diag_flowly():
    if not FLOWLY_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/offers",
            headers={"Auth": FLOWLY_API_KEY},
            json={"tg_user_id": ADMIN_ID, "lang": "ru", "is_premium": False},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT)
        ) as r:
            if r.status != 200:
                return {"error": f"HTTP {r.status}", "count": 0}
            d = await r.json()
            if d.get("status") == "ok":
                return {"count": 0, "extra": " (всё выполнено)"}
            return {"count": sum(1 for o in d.get("offers", []) if not o.get("subscribed"))}
    except asyncio.TimeoutError:
        return {"error": "timeout", "count": 0}

async def _diag_flyer():
    if not flyer:
        return {"error": "flyerapi не подключён", "count": 0}
    tasks = await flyer.get_tasks(user_id=ADMIN_ID, language_code="ru", limit=5)
    if not tasks:
        return {"count": 0}
    return {"count": len([t for t in tasks if t.get('status') in INCOMPLETE_STATUSES])}

async def _diag_brizahub():
    if not BRIZAHUB_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        f"{BRIZAHUB_BASE}/v1/tasks",
        json={"user_id": ADMIN_ID, "limit": 5},
        headers={"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        tasks = [t for t in (d.get("tasks") or []) if (t.get("task_id") is not None or t.get("id") is not None) and (t.get("link") or t.get("url"))]
        return {"count": len(tasks)}

async def _diag_trafsly():
    if not TRAFSLY_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        "https://api.trafsly.com/api/v1/get-sponsors",
        json={"user_id": ADMIN_ID, "language_code": "ru"},
        headers={"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        sponsors = d.get("sponsors") or []
        direct = [x for x in sponsors if "api.trafsly.com/go" not in str(x.get("link") or "") and "/go?token=" not in str(x.get("link") or "")]
        return {"count": len(direct), "extra": f" (всего: {len(sponsors)}, прямых: {len(direct)})"}

async def _diag_darkboost():
    if not DARKBOOST_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        f"{DARKBOOST_BASE}/api/v1/sponsors",
        json={"user_id": ADMIN_ID, "chat_id": ADMIN_ID, "max_sponsors": 5},
        headers={"Auth": DARKBOOST_API_KEY, "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        tasks = [t for t in (d.get("sponsors") or []) if (t.get("id") or t.get("ads_id")) and t.get("link")]
        return {"count": len(tasks)}

async def run_diagnostics():
    checks = []
    mapping = [
        ("Piarflow", "piarflow", PIARFLOW_API_KEY, _diag_piarflow),
        ("Flowly", "flowly", FLOWLY_API_KEY, _diag_flowly),
        ("Flyer", "flyer", FLYER_API_KEY, _diag_flyer),
        ("BrizaHub", "brizahub", BRIZAHUB_API_KEY, _diag_brizahub),
        ("Trafsly", "trafsly", TRAFSLY_API_KEY, _diag_trafsly),
        ("DarkBoost", "darkboost", DARKBOOST_API_KEY, _diag_darkboost),
    ]
    for name, key, api, fn in mapping:
        if not await is_service_enabled(key):
            checks.append(f"⏸ <b>{name}</b> — выключен")
        else:
            checks.append(await diagnose_service(name, api, fn))
    return f"🔎 <b>Диагностика</b>\n🆔 <code>{ADMIN_ID}</code>\n\n" + "\n".join(checks)

async def get_recent_errors(hours=3):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            "SELECT service, error_type, message, created_at FROM error_log WHERE created_at > $1 ORDER BY created_at DESC LIMIT 30",
            time.time() - hours * 3600
        )

async def get_top_by_balance(limit=15):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch("SELECT user_id, username, balance FROM users WHERE blocked = FALSE ORDER BY balance DESC LIMIT $1", limit)

async def get_top_by_refs(limit=15):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            "SELECT u.user_id, u.username, (SELECT COUNT(*) FROM users r WHERE r.referrer_id = u.user_id AND r.ref_rewarded IS TRUE) AS refs_count FROM users u WHERE u.blocked = FALSE ORDER BY refs_count DESC, u.user_id ASC LIMIT $1",
            limit
        )

# ========== КЛАВИАТУРЫ ==========
def user_menu():
    return ReplyKeyboardMarkup(keyboard=[
        [KeyboardButton(text="🚀 Задания"), KeyboardButton(text="📸 Скрин-задания")],
        [KeyboardButton(text="👛 Кошелёк"), KeyboardButton(text="🎁 Бонус дня")],
        [KeyboardButton(text="📥 Вывод"), KeyboardButton(text="🤝 Партнёры")],
        [KeyboardButton(text="🏅 Достижения"), KeyboardButton(text="🎯 Квесты")],
        [KeyboardButton(text="📈 Статистика"), KeyboardButton(text="🎟 Бонус-код")],
    ], resize_keyboard=True, is_persistent=True)

def admin_reply_menu():
    return ReplyKeyboardMarkup(keyboard=[
        [KeyboardButton(text="🚀 Задания"), KeyboardButton(text="📸 Скрин-задания")],
        [KeyboardButton(text="👛 Кошелёк"), KeyboardButton(text="🎁 Бонус дня")],
        [KeyboardButton(text="📥 Вывод"), KeyboardButton(text="🤝 Партнёры")],
        [KeyboardButton(text="🏅 Достижения"), KeyboardButton(text="🎯 Квесты")],
        [KeyboardButton(text="📈 Статистика"), KeyboardButton(text="🎟 Бонус-код")],
        [KeyboardButton(text="⚙️ Панель")],
    ], resize_keyboard=True, is_persistent=True)

def get_menu(user_id):
    return admin_reply_menu() if user_id == ADMIN_ID else user_menu()

def sponsors_kb(links, with_why=False):
    kb = InlineKeyboardBuilder()
    for i, link in enumerate(links, 1):
        kb.button(text=f"🔗 Спонсор {i}", url=link)
    kb.button(text="✅ Проверить подписки", callback_data="check_subs")
    rows = [2] * (len(links) // 2)
    if len(links) % 2:
        rows.append(1)
    rows.append(1)
    if with_why:
        kb.button(text="❓ Почему нет начисления", callback_data="why_subs")
        rows.append(1)
    kb.adjust(*rows)
    return kb.as_markup()

def promo_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="⬅️ Отмена", callback_data="promo_cancel")
    return kb.as_markup()

def admin_menu():
    kb = InlineKeyboardBuilder()
    kb.button(text="💰 Награда", callback_data="adm_reward")
    kb.button(text="👥 Лимит", callback_data="adm_max")
    kb.button(text="🩺 Почему не засчитало", callback_data="adm_why")
    kb.button(text="📥 Заявки", callback_data="adm_withdraws")
    kb.button(text="📊 Статистика", callback_data="adm_stats")
    kb.button(text="🏆 Топ", callback_data="adm_top")
    kb.button(text="🔎 Поиск", callback_data="adm_find")
    kb.button(text="💎 Начислить", callback_data="adm_give")
    kb.button(text="🎟 Код", callback_data="adm_promo_create")
    kb.button(text="📢 Рассылка", callback_data="adm_broadcast")
    kb.button(text="📥 Мин. вывод", callback_data="adm_minw")
    kb.button(text="🤝 Реф-бонус", callback_data="adm_refb")
    kb.button(text="🎯 Реф-порог", callback_data="adm_refs")
    kb.button(text="🎁 Бонус дня", callback_data="adm_daily")
    kb.button(text="🌐 Реф 2-й ур.", callback_data="adm_reflvl2")
    kb.button(text="📊 Диагностика", callback_data="adm_diag")
    kb.button(text="🔌 Сервисы", callback_data="adm_services")
    kb.button(text="🎚 Порядок спонсоров", callback_data="adm_priority")
    kb.button(text="📊 Аналитика", callback_data="adm_analytics")
    kb.button(text="🌐 Вебхуки", callback_data="adm_webhooks")
    kb.button(text="🛠 Скрин-задания", callback_data="adm_custom_tasks")
    kb.button(text="📢 Сегменты", callback_data="adm_segment")
    kb.button(text="📥 Экспорт", callback_data="adm_export")
    kb.adjust(2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2)
    return kb.as_markup()

MODE_LABELS = {
    "priority": "🎯 По приоритету",
    "price": "💸 По цене",
    "time": "🕒 По времени",
}
MODE_ORDER = ["priority", "price", "time"]


def priority_menu_kb(order, mode):
    kb = InlineKeyboardBuilder()
    for i, s in enumerate(order, 1):
        kb.row(
            InlineKeyboardButton(text=f"{i}. {s}", callback_data=f"prio_noop_{s}"),
            InlineKeyboardButton(text="⬆️", callback_data=f"prio_up_{s}"),
            InlineKeyboardButton(text="⬇️", callback_data=f"prio_down_{s}"),
        )
    kb.row(
        InlineKeyboardButton(text=f"Режим: {MODE_LABELS.get(mode, MODE_LABELS['priority'])}",
                             callback_data="prio_mode"),
    )
    kb.row(
        InlineKeyboardButton(text="💱 Курс Briza (USDT→₽)", callback_data="prio_rate"),
    )
    kb.row(
        InlineKeyboardButton(text="🧪 Проверить цены", callback_data="prio_probe"),
    )
    kb.row(
        InlineKeyboardButton(text="🔀 Сбросить порядок", callback_data="prio_reset"),
        InlineKeyboardButton(text="⬅️ Назад", callback_data="diag_back"),
    )
    return kb.as_markup()

PRIMARY_PRIORITY_TEXT = (
    "🎚 <b>Порядок выдачи спонсоров</b>\n\n"
    "Сервис сверху выдаётся первым, снизу — последним. "
    "Если спонсоров больше лимита, в список попадут в первую очередь верхние сервисы.\n\n"
    "Режимы:\n"
    "🎯 По приоритету — сначала весь верхний сервис\n"
    "💸 По цене — сначала задания, за которые платят больше (при равной цене — по порядку сервисов)\n"
    "🕒 По времени — как пришло от сервисов\n\n"
    "Стрелки меняют позицию, «Режим» переключает поведение."
)

async def _priority_view():
    order = await get_service_priority()
    mode = await get_priority_mode()
    lines = [PRIMARY_PRIORITY_TEXT]
    if mode == "price":
        rate = await get_price_scale("brizahub")
        lines.append(f"\n💱 Briza в USDT: 1 USDT = <b>{rate:g} ₽</b>")
        known = await get_setting("price_coverage", "")
        if known:
            lines.append(f"\n📊 С ценой в базе: <b>{known}</b>")
        else:
            lines.append("\n<i>Цены подтянутся при следующем сборе заданий.</i>")
    return "".join(lines), priority_menu_kb(order, mode)

def webhooks_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="🔑 Ключ Flowly", callback_data="adm_wh_flowly")
    kb.button(text="🔑 Секрет BrizaHub", callback_data="adm_wh_brizahub")
    kb.button(text="🔑 Секрет Flyer", callback_data="adm_wh_flyer")
    kb.button(text="🔑 Секрет DarkBoost", callback_data="adm_wh_darkboost")
    kb.button(text="🔑 Ключ Trafsly", callback_data="adm_wh_trafsly")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(2, 2, 1, 1)
    return kb.as_markup()

def services_menu_kb(enabled_map):
    kb = InlineKeyboardBuilder()
    for s in SERVICES_ALL:
        emoji = "✅" if enabled_map.get(s) else "❌"
        kb.button(text=f"{emoji} {s}", callback_data=f"svc_toggle_{s}")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(2, 2, 2, 1, 1)
    return kb.as_markup()

def diag_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="🔍 Проверить сервисы", callback_data="diag_services")
    kb.button(text="⚠️ Ошибки за 3ч", callback_data="diag_errors")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(2, 1)
    return kb.as_markup()

def top_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="👛 По балансу", callback_data="top_balance")
    kb.button(text="🤝 По партнёрам", callback_data="top_refs")
    kb.button(text="⬅️ Назад", callback_data="top_back")
    kb.adjust(2, 1)
    return kb.as_markup()

# ========== ФРАЗЫ ==========
NO_SPONSORS_MSGS = [
    "🙂 <b>Пока новых заданий нет.</b>\n\nЗагляните через 15–20 минут — мы регулярно добавляем новых спонсоров.",
    "🌤 <b>Задания закончились.</b>\n\nОтдохните 10–15 минут — скоро появятся новые.",
    "😴 <b>Спонсоры пока отдыхают.</b>\n\nЗагляните чуть позже.",
    "🎉 <b>Всё выполнено!</b>\n\nНовые задания появятся в течение 15–20 минут.",
    "💤 <b>Пока тихо.</b>\n\nЗагляните через несколько минут."
]

LAZY_USER_MSGS = [
    "👋 <b>Здравствуйте!</b>\n\nВы зашли в бота, но пока не выполнили ни одного задания.\n\n1️⃣ «🚀 Задания»\n2️⃣ Подпишитесь\n3️⃣ «✅ Проверить»\n\n<i>Минимум 5 подписок.</i>",
    "🙂 <b>Напоминание</b>\n\nЗадания ждут: подписка занимает пару минут.",
    "📌 <b>Вы пока не начинали</b>\n\nЗайдите в «🚀 Задания».",
    "💡 <b>Всё просто</b>\n\n«🚀 Задания» → подписки → «✅ Проверить».",
    "🔔 <b>Напоминание</b>\n\nВы ещё не выполнили ни одного задания.",
    "🙌 <b>Начнём?</b>\n\nВ боте есть задания."
]

# ========== ВЫДАЧА ==========
async def load_sponsor_panel(uid):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetchrow("SELECT * FROM sponsor_panels WHERE user_id=$1", uid)


def sponsor_panel_view(links, done, earned, balance, reasons=None):
    title = f"🎯 <b>Осталось подписаться: {len(links)}</b>" if links else "🎉 <b>Все задания из списка выполнены!</b>"
    text = (f"{title}\n\n✅ Засчитано: <b>{done}</b>\n"
            f"💰 Начислено за этот список: <b>{fmt_money(earned)} монет</b>\n"
            f"👛 Баланс: <b>{fmt_money(balance)} монет</b>")
    if links:
        hint = ("Подписки проверяются автоматически в течение 20 минут после открытия списка. "
                if SPONSOR_AUTO_INTERVAL else "")
        text += f"\n\n{hint}Кнопка «Проверить подписки» работает и вручную."
        if reasons:
            text += "\n\n❓ <b>Почему ещё нет начисления:</b>"
            short = [w.split(" · ")[0] for w in reasons.values()]
            grouped: dict[str, int] = {}
            for w in short:
                grouped[w] = grouped.get(w, 0) + 1
            for why, n in list(grouped.items())[:5]:
                text += f"\n• {escape_html(why)}" + (f" — {n} шт." if n > 1 else "")
    return text, sponsors_kb(links, bool(reasons)) if links else None


async def sponsor_panel_remaining(uid, links):
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""SELECT DISTINCT link FROM sponsor_tasks WHERE user_id=$1
                              AND link=ANY($2::text[]) AND status IN ('subscribed','unsubscribed','expired')""", uid, links)
    finished = {r["link"] for r in rows}
    return [link for link in links if link not in finished]


async def refresh_sponsor_panel(uid):
    panel = await load_sponsor_panel(uid)
    if not panel:
        return [], False
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT DISTINCT ON (link) link, status, reward, confirmed_at FROM sponsor_tasks
            WHERE user_id=$1 AND link=ANY($2::text[]) AND status IN ('subscribed','unsubscribed','expired')
            ORDER BY link, confirmed_at DESC NULLS LAST, id DESC
        """, uid, panel["links"])
        balance = await db.fetchval("SELECT balance FROM users WHERE user_id=$1", uid)
    finished = {r["link"] for r in rows}
    left = [link for link in panel["links"] if link not in finished]
    earned = sum(float(r["reward"] or 0) for r in rows
                 if r["status"] == "subscribed" and (r["confirmed_at"] or 0) >= panel["opened_at"])
    text, markup = sponsor_panel_view(left, len(finished), earned, balance or 0,
                                      await pending_reasons(uid, panel["links"]))
    fingerprint = hashlib.sha256(json.dumps([text, left], ensure_ascii=False).encode()).hexdigest()
    if fingerprint != panel["rendered"]:
        try:
            await bot.edit_message_text(text=text, chat_id=panel["chat_id"], message_id=panel["message_id"],
                                        reply_markup=markup, disable_web_page_preview=True)
        except Exception as exc:
            message = str(exc).lower()
            if "message to edit not found" in message or "message can't be edited" in message or "bot was blocked" in message:
                # Остановить правки удалённого сообщения, не трогая ни баланс, ни задания.
                async with pool.acquire() as db:
                    await db.execute("UPDATE sponsor_panels SET expires_at=0 WHERE user_id=$1 AND message_id=$2",
                                     uid, panel["message_id"])
                return left, False
            if "message is not modified" not in message:
                raise
        async with pool.acquire() as db:
            await db.execute("UPDATE sponsor_panels SET rendered=$3 WHERE user_id=$1 AND message_id=$2",
                             uid, panel["message_id"], fingerprint)
    return left, True


async def issue_sponsors_message(user, chat_id, delete_msg_id=None):
    uid = user.id
    if chat_id != uid:
        return False, "Откройте задания в личном чате с ботом."
    async with get_user_lock(uid):
        try:
            panel = await load_sponsor_panel(uid)
            links = []
            if panel:
                left = await sponsor_panel_remaining(uid, panel["links"])
                if panel["expires_at"] > time.time():
                    links = left
            if not links:
                started = time.time()
                await collect_sponsors(user)
                links = await pending_links(uid, limit=await get_max_sponsors(), since=started)
                if not links and panel:
                    links = left
            if not links:
                note = DARKBOOST_FETCH_NOTE.pop(uid, None)
                if note:
                    return False, f"🙂 <b>Заданий нет</b>\n\n{escape_html(note)}"
                return False, random.choice(NO_SPONSORS_MSGS)
            u = await get_user(uid)
            now = time.time()
            text, markup = sponsor_panel_view(links, 0, 0, u["balance"] if u else 0,
                                              await pending_reasons(uid, links))
            sent = await bot.send_message(chat_id, text, reply_markup=markup, disable_web_page_preview=True)
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute("""
                    INSERT INTO sponsor_panels (user_id, chat_id, message_id, links, opened_at, expires_at, next_check)
                    VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (user_id) DO UPDATE SET
                    chat_id=EXCLUDED.chat_id, message_id=EXCLUDED.message_id, links=EXCLUDED.links,
                    opened_at=EXCLUDED.opened_at, expires_at=EXCLUDED.expires_at, next_check=EXCLUDED.next_check,
                    rendered=''
                """, uid, chat_id, sent.message_id, links, now, now + SPONSOR_PANEL_WINDOW, now + max(4, SPONSOR_AUTO_INTERVAL))
            if panel:
                try:
                    await bot.edit_message_reply_markup(chat_id=chat_id, message_id=panel["message_id"], reply_markup=None)
                except Exception:
                    pass
            return True, None
        finally:
            if delete_msg_id:
                try:
                    await bot.delete_message(chat_id, delete_msg_id)
                except Exception:
                    pass


async def check_sponsor_panel(uid, *, message_id=None):
    async with get_user_lock(uid):
        panel = await load_sponsor_panel(uid)
        u = await get_user(uid)
        if not panel or not u or u["blocked"] or (message_id is not None and panel["message_id"] != message_id):
            return None
        auto = message_id is None
        now = time.time()
        if auto and (panel["expires_at"] <= now or panel["next_check"] > now):
            return None
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute("UPDATE sponsor_panels SET next_check=$2 WHERE user_id=$1", uid, now + max(4, SPONSOR_AUTO_INTERVAL))
        left = await sponsor_panel_remaining(uid, panel["links"])
        if not left:
            # На рестарте или после сбоя Telegram отрисуем уже сохранённый результат.
            _, editable = await refresh_sponsor_panel(uid)
            if editable:
                async with pool.acquire() as db:
                    await db.execute("UPDATE sponsor_panels SET expires_at=0 WHERE user_id=$1", uid)
            return 0
        result = await check_all(uid, left, "автопроверка" if auto else "кнопка")
        left, editable = await refresh_sponsor_panel(uid)
        if editable and not left:
            async with pool.acquire() as db:
                await db.execute("UPDATE sponsor_panels SET expires_at=0 WHERE user_id=$1", uid)
        return result


async def sponsor_panel_worker():
    loop_no = 0
    while True:
        loop_no += 1
        try:
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch("""
                    SELECT p.user_id FROM sponsor_panels p JOIN users u USING (user_id)
                    WHERE p.expires_at>$1 AND p.next_check<=$1 AND NOT u.blocked
                    ORDER BY p.next_check LIMIT 3
                """, time.time())
            results = await asyncio.gather(*(check_sponsor_panel(r["user_id"]) for r in rows), return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    logging.error("Sponsor auto-check failed: %s", result)
        except Exception:
            logging.exception("Sponsor panel worker failed")
        # Раз в ~10 минут проверяем задания, выпавшие из старой панели и забытые.
        if SPONSOR_AUTO_INTERVAL and loop_no % 300 == 0:
            try:
                await check_orphan_tasks()
            except Exception:
                logging.exception("Orphan sponsor check failed")
        await asyncio.sleep(2)

async def check_orphan_tasks(limit: int = 200) -> int:
    """Проверяет pending-задания, которые не попали в текущую панель пользователя.
    Иначе подписался, закрыл окно — и задание висит вечно."""
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT t.user_id, t.link
            FROM sponsor_tasks t
            JOIN users u ON u.user_id = t.user_id AND NOT u.blocked
            WHERE t.status='pending'
              AND NOT EXISTS (
                  SELECT 1 FROM sponsor_panels p
                  WHERE p.user_id = t.user_id AND p.expires_at > $1
                    AND t.link = ANY(p.links)
              )
            GROUP BY t.user_id, t.link
            LIMIT $2
        """, time.time(), limit)
    by_user: dict[int, list[str]] = {}
    for r in rows:
        by_user.setdefault(int(r["user_id"]), []).append(r["link"])
    checked = 0
    for uid, links in by_user.items():
        try:
            async with get_user_lock(uid):
                await check_all(uid, links, "фоновая проверка")
            checked += 1
        except Exception:
            logging.exception("Orphan check failed for %s", uid)
        await asyncio.sleep(0.3)
    return checked

# ========== КАСТОМНЫЕ СКРИН-ЗАДАНИЯ (ХЕЛПЕРЫ) ==========
async def _build_custom_tasks_view(user_id: int):
    pool = await get_pool()
    async with pool.acquire() as db:
        tasks = await db.fetch(
            "SELECT id, title, description, link, reward FROM custom_tasks WHERE active=TRUE ORDER BY id DESC"
        )
        subs = await db.fetch(
            "SELECT task_id, status FROM custom_submissions WHERE user_id=$1 AND status IN ('pending', 'approved')",
            user_id
        )
    sub_map = {r["task_id"]: r["status"] for r in subs}

    if not tasks:
        return "📸 <b>Скрин-задания</b>\n\nПока нет активных заданий со скриншотами. Загляните позже!", None

    lines = ["📸 <b>Скрин-задания</b>\n\nВыполните условия задания и отправьте скриншот для проверки:\n"]
    kb = InlineKeyboardBuilder()
    available_count = 0

    for t in tasks:
        tid = t["id"]
        st = sub_map.get(tid)
        if st == "approved":
            lines.append(f"✅ <b>{escape_html(t['title'])}</b> — выполнено (+{fmt_money(t['reward'])})")
        elif st == "pending":
            lines.append(f"⏳ <b>{escape_html(t['title'])}</b> — на проверке ({fmt_money(t['reward'])})")
        else:
            available_count += 1
            lines.append(f"🎯 <b>{escape_html(t['title'])}</b> — <b>+{fmt_money(t['reward'])} монет</b>")
            kb.button(
                text=f"📸 {t['title'][:28]} (+{fmt_money(t['reward'])})",
                callback_data=f"ctask_open_{tid}"
            )

    if available_count == 0:
        lines.append("\n🎉 Вы уже выполнили все доступные скрин-задания или отправили их на проверку!")
        return "\n".join(lines), None

    kb.adjust(1)
    return "\n".join(lines), kb.as_markup()

async def _build_admin_custom_tasks_view():
    pool = await get_pool()
    async with pool.acquire() as db:
        tasks = await db.fetch(
            "SELECT id, title, reward, active FROM custom_tasks ORDER BY id DESC LIMIT 20"
        )
    lines = ["🛠 <b>Управление скрин-заданиями</b>\n"]
    kb = InlineKeyboardBuilder()
    kb.button(text="➕ Добавить задание", callback_data="adm_custom_add")
    if not tasks:
        lines.append("Список пуст. Нажмите «➕ Добавить задание».")
    else:
        for t in tasks:
            emoji = "✅" if t["active"] else "⏸"
            lines.append(f"{emoji} #{t['id']} · <b>{escape_html(t['title'])}</b> — {fmt_money(t['reward'])} монет")
            kb.button(
                text=f"🗑 Удалить #{t['id']} ({t['title'][:18]})",
                callback_data=f"adm_custom_del_{t['id']}"
            )
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(1)
    return "\n".join(lines), kb.as_markup()

# ========== ХЭНДЛЕРЫ ==========
@dp.message(CommandStart())
async def start_cmd(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    args = msg.text.split()
    ref_id = None
    if len(args) > 1 and args[1].startswith("ref"):
        try:
            ref_id = int(args[1].replace("ref", ""))
        except Exception:
            pass
    un = msg.from_user.username or ""
    is_new = await register_user(msg.from_user.id, ref_id, un, msg.from_user.language_code)
    u_check = await get_user(msg.from_user.id)
    if u_check and u_check["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    await msg.answer("👋 <b>Добро пожаловать!</b>", reply_markup=get_menu(msg.from_user.id))
    if is_new and ref_id:
        await add_lazy_watch(msg.from_user.id, ref_id)
    try:
        loading = await msg.answer("⏳ <b>Собираем задания…</b>")
    except Exception:
        loading = None
    ok, err = await issue_sponsors_message(
        msg.from_user, msg.chat.id, delete_msg_id=loading.message_id if loading else None
    )
    if is_new:
        try:
            services_map = await pending_by_service(msg.from_user.id)
            await notify_admin_new_user(
                msg.from_user.id,
                f"@{un}" if un else "",
                msg.from_user.full_name or "",
                sum(services_map.values()),
                services_map,
                ref_id
            )
        except Exception as e:
            logging.error(f"notify: {e}")
    if not ok:
        await msg.answer(err, reply_markup=get_menu(msg.from_user.id))

@dp.message(Command("admin"))
async def cmd_admin(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    _states.pop(msg.from_user.id, None)
    await msg.answer("⚙️ <b>Панель</b>", reply_markup=admin_menu())

@dp.message(F.text == "⚙️ Панель")
async def msg_admin_panel(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    _states.pop(msg.from_user.id, None)
    await msg.answer("⚙️ <b>Панель</b>", reply_markup=admin_menu())

@dp.message(F.text == "🏅 Достижения")
async def msg_achievements(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    uid = msg.from_user.id
    u = await get_user(uid)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    # на всякий случай пересчитаем выполнимые
    try:
        await check_achievements(uid)
    except Exception:
        pass
    all_ach = await list_achievements()
    pool = await get_pool()
    async with pool.acquire() as db:
        unlocked = {r["code"] for r in await db.fetch("SELECT code FROM user_achievements WHERE user_id=$1", uid)}
    total = len(all_ach)
    got = len([a for a in all_ach if a["code"] in unlocked])
    lines = [f"🏅 <b>Достижения</b>  ({got}/{total})\n"]
    for a in all_ach:
        if a["code"] in unlocked:
            lines.append(f"{a['emoji']} <b>{escape_html(a['title'])}</b> — <i>{escape_html(a['descr'])}</i> ✅")
        else:
            lines.append(f"🔒 {escape_html(a['title'])} — <i>{escape_html(a['descr'])}</i> (+{fmt_money(a['reward'])})")
    text = "\n".join(lines)
    # режем по лимиту телеграма, сплитуем на части
    if len(text) > 4000:
        text = text[:3990] + "…"
    await msg.answer(text, reply_markup=get_menu(uid), disable_web_page_preview=True)

@dp.message(F.text == "🎯 Квесты")
async def msg_quests(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    uid = msg.from_user.id
    u = await get_user(uid)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    quests = await quest_progress(uid)
    kb = InlineKeyboardBuilder()
    lines = ["🎯 <b>Ежедневные квесты</b>\n", "<i>Сбрасываются каждый день в полночь по МСК</i>\n"]
    for q in quests:
        bar_done = q["done"]
        bar_total = q["target"]
        pct = int(bar_done * 100 / bar_total) if bar_total else 0
        filled = int(pct / 10)
        bar = "█" * filled + "░" * (10 - filled)
        status = "✅ Забрано" if q["claimed"] else ("🎁 Забрать" if bar_done >= bar_total else f"{bar_done}/{bar_total}")
        lines.append(f"• <b>{escape_html(q['title'])}</b>\n  {bar}  <b>{status}</b>  (+{fmt_money(q['reward'])})\n")
        if not q["claimed"] and bar_done >= bar_total:
            kb.button(text=f"🎁 Забрать: {q['title'][:20]}", callback_data=f"quest_claim:{q['key']}")
    kb.button(text="🔄 Обновить", callback_data="quest_refresh")
    kb.adjust(1)
    await msg.answer("\n".join(lines)[:4000], reply_markup=kb.as_markup())

@dp.callback_query(F.data.startswith("quest_claim:"))
async def cb_quest_claim(cq: types.CallbackQuery):
    uid = cq.from_user.id
    key = cq.data.split(":", 1)[1]
    ok, reward = await claim_quest(uid, key)
    if not ok:
        await cq.answer("Квест не выполнен или уже забран", show_alert=True)
        return
    await cq.answer(f"+{fmt_money(reward)} монет!")
    u = await get_user(uid)
    bal = u["balance"] if u else 0
    try:
        await cq.message.edit_text(
            f"🎉 <b>Квест выполнен!</b>\n\n💰 +<b>{fmt_money(reward)} монет</b>\n💎 Баланс: <b>{fmt_money(bal)}</b>\n\n<i>Нажмите «🎯 Квесты» для обновления.</i>"
        )
    except Exception:
        pass

@dp.callback_query(F.data == "quest_refresh")
async def cb_quest_refresh(cq: types.CallbackQuery):
    uid = cq.from_user.id
    quests = await quest_progress(uid)
    kb = InlineKeyboardBuilder()
    lines = ["🎯 <b>Ежедневные квесты</b>\n", "<i>Сбрасываются каждый день в полночь по МСК</i>\n"]
    for q in quests:
        bar_done, bar_total = q["done"], q["target"]
        pct = int(bar_done * 100 / bar_total) if bar_total else 0
        filled = int(pct / 10)
        bar = "█" * filled + "░" * (10 - filled)
        status = "✅ Забрано" if q["claimed"] else ("🎁 Забрать" if bar_done >= bar_total else f"{bar_done}/{bar_total}")
        lines.append(f"• <b>{escape_html(q['title'])}</b>\n  {bar}  <b>{status}</b>  (+{fmt_money(q['reward'])})\n")
        if not q["claimed"] and bar_done >= bar_total:
            kb.button(text=f"🎁 Забрать: {q['title'][:20]}", callback_data=f"quest_claim:{q['key']}")
    kb.button(text="🔄 Обновить", callback_data="quest_refresh")
    kb.adjust(1)
    await cq.answer("Обновлено")
    try:
        await cq.message.edit_text("\n".join(lines)[:4000], reply_markup=kb.as_markup())
    except Exception:
        pass

@dp.message(F.text == "📈 Статистика")
async def msg_my_stats(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    uid = msg.from_user.id
    u = await get_user(uid)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        total_subs = int(await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", uid) or 0)
        pending = int(await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE user_id=$1 AND status='pending'", uid) or 0)
        by_service = await db.fetch(
            """SELECT service, COUNT(*) AS c FROM sponsor_tasks
               WHERE user_id=$1 AND status='subscribed' GROUP BY service ORDER BY c DESC""", uid)
        refs = int(await db.fetchval("SELECT COUNT(*) FROM users WHERE referrer_id=$1", uid) or 0)
        wd_done = float(await db.fetchval(
            "SELECT COALESCE(SUM(amount),0) FROM withdrawals WHERE user_id=$1 AND status='done'", uid) or 0)
        bonus_cnt = int(await db.fetchval("SELECT COUNT(*) FROM daily_bonus WHERE user_id=$1", uid) or 0)
        ach_cnt = int(await db.fetchval("SELECT COUNT(*) FROM user_achievements WHERE user_id=$1", uid) or 0)
        # место в топе по балансу
        rank = await db.fetchval(
            "SELECT COUNT(*)+1 FROM users WHERE blocked=FALSE AND balance > (SELECT balance FROM users WHERE user_id=$1)", uid)
    bal = u["balance"] if u else 0
    svc_lines = "\n".join(f"   • {r['service']}: <b>{r['c']}</b>" for r in by_service) or "   • пока нет"
    text = (
        f"📈 <b>Ваша статистика</b>\n\n"
        f"💎 Баланс: <b>{fmt_money(bal)}</b>  ·  🏆 место: <b>#{int(rank or 0)}</b>\n"
        f"✅ Подписок выполнено: <b>{total_subs}</b>\n"
        f"⏳ Ожидают: <b>{pending}</b>\n"
        f"🤝 Рефералов: <b>{refs}</b>\n"
        f"💸 Всего выведено: <b>{fmt_money(wd_done)}</b>\n"
        f"🎁 Бонусов забрано: <b>{bonus_cnt}</b>\n"
        f"🏅 Достижений: <b>{ach_cnt}</b>\n\n"
        f"<b>По сервисам:</b>\n{svc_lines}"
    )
    await msg.answer(text[:4000], reply_markup=get_menu(uid))

@dp.message(F.text == "🚀 Задания")
async def msg_earn(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    u = await get_user(msg.from_user.id)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    await update_username(msg.from_user.id, msg.from_user.username, msg.from_user.language_code)
    try:
        loading = await msg.answer("⏳ <b>Собираем…</b>")
    except Exception:
        loading = None
    ok, err = await issue_sponsors_message(
        msg.from_user, msg.chat.id, delete_msg_id=loading.message_id if loading else None
    )
    if not ok:
        await msg.answer(err, reply_markup=get_menu(msg.from_user.id))

@dp.message(F.text.contains("Скрин-задания") | F.text.contains("Скрин задание"))
async def msg_custom_tasks(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    u = await get_user(msg.from_user.id)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    text, markup = await _build_custom_tasks_view(msg.from_user.id)
    await msg.answer(text, reply_markup=markup or get_menu(msg.from_user.id), disable_web_page_preview=True)

@dp.message(F.text == "🎁 Бонус дня")
async def msg_daily_bonus(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    uid = msg.from_user.id
    u = await get_user(uid)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    can, streak, left = await get_daily_state(uid)
    if not can:
        h = left // 3600
        m = (left % 3600) // 60
        nxt = await get_daily_bonus_amount(streak + 1)
        await msg.answer(
            f"🎁 <b>Бонус дня уже получен</b>\n\n"
            f"🔥 Стрик: <b>{streak}</b> дн.\n"
            f"⏳ Следующий через: <b>{h}ч {m}м</b>\n"
            f"Завтра получите: <b>{fmt_money(nxt)} монет</b>",
            reply_markup=get_menu(uid)
        )
        return
    amount, new_streak = await claim_daily_bonus(uid)
    if amount is None:
        await msg.answer("🎁 <b>Бонус уже получен сегодня.</b>", reply_markup=get_menu(uid))
        return
    u = await get_user(uid)
    bal = u["balance"] if u else 0
    nxt = await get_daily_bonus_amount(new_streak + 1)
    await msg.answer(
        f"🎁 <b>Бонус получен!</b>\n\n"
        f"💰 +<b>{fmt_money(amount)} монет</b>\n"
        f"🔥 Стрик: <b>{new_streak}</b> дн.\n"
        f"💎 Баланс: <b>{fmt_money(bal)}</b>\n\n"
        f"<i>Заходите завтра — бонус вырастет до {fmt_money(nxt)}.</i>",
        reply_markup=get_menu(uid)
    )
    try:
        await check_achievements(uid)
    except Exception:
        pass

@dp.message(F.text == "👛 Кошелёк")
async def msg_balance(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    u = await get_user(msg.from_user.id)
    bal = u["balance"] if u else 0
    min_wd = await get_min_withdraw()
    await msg.answer(
        f"👛 <b>Кошелёк</b>\n\n💎 Баланс: <b>{fmt_money(bal)} монет</b>\n📥 Минимум: <b>{fmt_money(min_wd)} монет</b>",
        reply_markup=get_menu(msg.from_user.id)
    )

@dp.message(F.text == "📥 Вывод")
async def msg_withdraw(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    u = await get_user(msg.from_user.id)
    if u and u["blocked"]:
        await msg.answer("🚫 <b>Доступ ограничен.</b>")
        return
    bal = u["balance"] if u else 0
    min_wd = await get_min_withdraw()
    if bal < min_wd:
        await msg.answer(
            f"❌ <b>Недостаточно</b>\n\n📥 Минимум: <b>{fmt_money(min_wd)}</b>\n💎 У вас: <b>{fmt_money(bal)}</b>",
            reply_markup=get_menu(msg.from_user.id)
        )
        return
    _states[msg.from_user.id] = "await_withdraw"
    await msg.answer(
        f"📥 <b>Вывод в Bytecoin</b>\n\n💎 Доступно: <b>{fmt_money(bal)} монет</b>\n\nОтправьте сумму:\nНапример: <code>1500</code>",
        reply_markup=get_menu(msg.from_user.id)
    )

@dp.message(F.text == "🤝 Партнёры")
async def msg_refs(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    me = await bot.get_me()
    ref_link = f"https://t.me/{me.username}?start=ref{msg.from_user.id}"
    pool = await get_pool()
    async with pool.acquire() as db:
        stats = await db.fetchrow("""
            SELECT COUNT(*) AS invited,
                   COUNT(*) FILTER (WHERE ref_rewarded IS TRUE) AS rewarded
            FROM users WHERE referrer_id=$1
        """, msg.from_user.id)
        earned = (await db.fetchrow("SELECT COALESCE(referred_earned, 0) as s FROM users WHERE user_id=$1", msg.from_user.id))["s"]
        # второй уровень: рефералы моих рефералов
        lvl2 = int(await db.fetchval(
            """SELECT COUNT(*) FROM users u2
               WHERE u2.referrer_id IN (SELECT user_id FROM users WHERE referrer_id=$1)""",
            msg.from_user.id
        ) or 0)
    ref_bonus = await get_ref_bonus()
    ref_subs = await get_ref_subs()
    lvl2_pct = float(await get_setting("ref_lvl2_pct", os.getenv("DEFAULT_REF_LVL2_PCT", "10")))
    kb = InlineKeyboardBuilder()
    kb.button(text="🏆 Топ дня", callback_data="daily_top")
    kb.adjust(1)
    await msg.answer(
        f"🤝 <b>Партнёры</b>\n\n"
        f"💎 Награда: <b>{fmt_money(ref_bonus)} монет</b> за реферала\n"
        f"📌 Условие: <b>{ref_subs}</b> подтверждённых спонсоров\n"
        f"👥 2-й уровень: <b>{fmt_money(lvl2_pct)}%</b> с заработка ваших рефералов\n\n"
        f"🔗 <code>{ref_link}</code>\n\n"
        f"👤 Приглашено: <b>{stats['invited']}</b>  ·  ✅ Засчитано: <b>{stats['rewarded']}</b>\n"
        f"🌐 Второй уровень: <b>{lvl2}</b> чел.\n"
        f"💰 Заработано: <b>{fmt_money(earned)} монет</b>",
        reply_markup=kb.as_markup()
    )
    await msg.answer("Меню 👇", reply_markup=get_menu(msg.from_user.id))

@dp.callback_query(F.data == "daily_top")
async def cb_daily_top(cq: types.CallbackQuery):
    rows = await get_daily_leaderboard(10)
    if not rows:
        await cq.answer("Сегодня пока нет подписок", show_alert=True)
        return
    lines = ["🏆 <b>Топ дня</b> — кто больше всех подписался сегодня:\n"]
    medals = ["🥇", "🥈", "🥉"]
    for i, r in enumerate(rows):
        mark = medals[i] if i < 3 else f"{i+1}."
        name = await get_user_display(r["user_id"])
        lines.append(f"{mark} {name} — <b>{r['c']}</b>")
    await cq.answer()
    try:
        await cq.message.edit_text("\n".join(lines)[:4000])
    except Exception:
        await cq.message.answer("\n".join(lines)[:4000])

@dp.message(F.text == "🎟 Бонус-код")
async def msg_promo(msg: types.Message):
    _states.pop(msg.from_user.id, None)
    _states[msg.from_user.id] = "await_promo"
    await msg.answer("🎟 <b>Бонус-код</b>\n\nОтправьте код:", reply_markup=promo_kb())

# ========== CALLBACKS КАСТОМНЫХ СКРИН-ЗАДАНИЙ ==========
@dp.callback_query(F.data == "ctask_list")
async def cb_ctask_list(cq: types.CallbackQuery):
    _states.pop(cq.from_user.id, None)
    await cq.answer()
    text, markup = await _build_custom_tasks_view(cq.from_user.id)
    try:
        await cq.message.edit_text(text, reply_markup=markup, disable_web_page_preview=True)
    except Exception:
        await cq.message.answer(text, reply_markup=markup or get_menu(cq.from_user.id), disable_web_page_preview=True)

@dp.callback_query(F.data.startswith("ctask_open_"))
async def cb_ctask_open(cq: types.CallbackQuery):
    uid = cq.from_user.id
    try:
        task_id = int(cq.data.replace("ctask_open_", ""))
    except Exception:
        await cq.answer("Ошибка задания", show_alert=True)
        return

    pool = await get_pool()
    async with pool.acquire() as db:
        t = await db.fetchrow(
            "SELECT id, title, description, link, reward, active FROM custom_tasks WHERE id=$1",
            task_id
        )
        existing = await db.fetchrow(
            "SELECT status FROM custom_submissions WHERE task_id=$1 AND user_id=$2 AND status IN ('pending', 'approved')",
            task_id, uid
        )

    if not t or not t["active"]:
        await cq.answer("Задание больше неактивно", show_alert=True)
        return
    if existing:
        msg_st = "Вы уже выполнили это задание" if existing["status"] == "approved" else "Скриншот уже отправлен и ждёт проверки"
        await cq.answer(msg_st, show_alert=True)
        return

    _states[uid] = f"await_ctask_photo_{task_id}"
    await cq.answer()

    kb = InlineKeyboardBuilder()
    link = (t["link"] or "").strip()
    if link.startswith("http://") or link.startswith("https://"):
        kb.button(text="🔗 Перейти к заданию", url=link)
    kb.button(text="⬅️ К списку", callback_data="ctask_list")
    kb.adjust(1)

    desc_block = f"\n📝 <b>Описание:</b>\n{escape_html(t['description'])}\n" if t["description"] else ""
    link_line = f"\n🔗 Ссылка: {escape_html(link)}\n" if link and not link.startswith("http") else ""
    text = (
        f"📸 <b>{escape_html(t['title'])}</b>\n"
        f"💎 Награда: <b>+{fmt_money(t['reward'])} монет</b>\n"
        f"{desc_block}{link_line}\n"
        f"📤 <b>Отправьте скриншот (фото) выполнения прямо в этот чат:</b>"
    )
    try:
        await cq.message.edit_text(text, reply_markup=kb.as_markup(), disable_web_page_preview=True)
    except Exception:
        await cq.message.answer(text, reply_markup=kb.as_markup(), disable_web_page_preview=True)

@dp.callback_query(F.data.startswith("csub_ok_"))
async def cb_csub_approve(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        sub_id = int(cq.data.replace("csub_ok_", ""))
    except Exception:
        await cq.answer("Ошибка ID", show_alert=True)
        return

    pool = await get_pool()
    async with pool.acquire() as db:
        async with db.transaction():
            sub = await db.fetchrow(
                """UPDATE custom_submissions SET status='approved'
                   WHERE id=$1 AND status='pending'
                   RETURNING id, task_id, user_id""",
                sub_id
            )
            if not sub:
                await cq.answer("Заявка уже обработана", show_alert=True)
                return
            task = await db.fetchrow("SELECT title, reward FROM custom_tasks WHERE id=$1", sub["task_id"])
            rw = float(task["reward"]) if task else 0.0
            title = task["title"] if task else f"Задание #{sub['task_id']}"
            if rw > 0:
                await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", rw, sub["user_id"])

    await cq.answer("Одобрено ✅")
    try:
        old_cap = cq.message.caption or ""
        await cq.message.edit_caption(
            caption=f"{old_cap}\n\n✅ <b>Одобрено</b> (+{fmt_money(rw)} монет)",
            reply_markup=None
        )
    except Exception:
        pass

    try:
        await bot.send_message(
            sub["user_id"],
            f"✅ <b>Скрин-задание проверено!</b>\n\n"
            f"📌 Задание: <b>{escape_html(title)}</b>\n"
            f"💰 Начислено: <b>+{fmt_money(rw)} монет</b>",
            reply_markup=get_menu(sub["user_id"])
        )
    except Exception:
        pass

@dp.callback_query(F.data.startswith("csub_no_"))
async def cb_csub_reject(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        sub_id = int(cq.data.replace("csub_no_", ""))
    except Exception:
        await cq.answer("Ошибка ID", show_alert=True)
        return

    pool = await get_pool()
    async with pool.acquire() as db:
        sub = await db.fetchrow(
            """UPDATE custom_submissions SET status='rejected'
               WHERE id=$1 AND status='pending'
               RETURNING id, task_id, user_id""",
            sub_id
        )
        if not sub:
            await cq.answer("Заявка уже обработана", show_alert=True)
            return
        task = await db.fetchrow("SELECT title FROM custom_tasks WHERE id=$1", sub["task_id"])
        title = task["title"] if task else f"Задание #{sub['task_id']}"

    await cq.answer("Отклонено ❌")
    try:
        old_cap = cq.message.caption or ""
        await cq.message.edit_caption(
            caption=f"{old_cap}\n\n❌ <b>Отклонено</b>",
            reply_markup=None
        )
    except Exception:
        pass

    try:
        await bot.send_message(
            sub["user_id"],
            f"❌ <b>Скриншот отклонён</b>\n\n"
            f"📌 Задание: <b>{escape_html(title)}</b>\n"
            f"Проверьте условия задания и при необходимости отправьте скриншот заново через «📸 Скрин-задания».",
            reply_markup=get_menu(sub["user_id"])
        )
    except Exception:
        pass

@dp.callback_query(F.data == "promo_cancel")
async def cb_promo_cancel(cq: types.CallbackQuery):
    _states.pop(cq.from_user.id, None)
    u = await get_user(cq.from_user.id)
    bal = u["balance"] if u else 0
    await cq.answer("Отменено")
    try:
        await cq.message.edit_text("Отменено.")
    except Exception:
        pass
    await cq.message.answer(f"👛 Баланс: <b>{fmt_money(bal)}</b>", reply_markup=get_menu(cq.from_user.id))

@dp.callback_query(F.data == "check_subs")
async def cb_check(cq: types.CallbackQuery):
    uid = cq.from_user.id
    if not cq.message or cq.message.chat.id != uid:
        await cq.answer("Откройте задания в личном чате с ботом", show_alert=True)
        return
    panel = await load_sponsor_panel(uid)
    if not panel or panel["message_id"] != cq.message.message_id:
        await cq.answer("Откройте свежий список через «🚀 Задания»", show_alert=True)
        return
    if time.time() - _last.get(uid, 0) < CHECK_COOLDOWN:
        await cq.answer("⏱ Подождите")
        return
    _last[uid] = time.time()
    await cq.answer("Проверяем… Если подписка подтвердится, список обновится")
    await check_sponsor_panel(uid, message_id=cq.message.message_id)

@dp.callback_query(F.data == "why_subs")
async def cb_why_subs(cq: types.CallbackQuery):
    uid = cq.from_user.id
    panel = await load_sponsor_panel(uid)
    if not panel:
        await cq.answer("Сначала откройте «Получить»", show_alert=True)
        return
    left = await sponsor_panel_remaining(uid, panel["links"])
    why = await pending_reasons(uid, left)
    if not why:
        await cq.answer("Пока нет данных — нажмите «Проверить подписки»", show_alert=True)
        return
    lines = ["Почему ещё нет начисления:"]
    for text in list(why.values())[:5]:
        lines.append("• " + text)
    body = "\n".join(lines)
    if len(body) <= 190:
        await cq.answer(body, show_alert=True)
    else:
        await cq.answer()
        await cq.message.answer(body[:3500], disable_web_page_preview=True)


@dp.callback_query(F.data == "balance_inline")
async def cb_balance_inline(cq: types.CallbackQuery):
    u = await get_user(cq.from_user.id)
    bal = u["balance"] if u else 0
    await cq.answer()
    await cq.message.answer(
        f"👛 Баланс: <b>{fmt_money(bal)}</b>\n📥 Минимум: <b>{fmt_money(await get_min_withdraw())}</b>",
        reply_markup=get_menu(cq.from_user.id)
    )

# ========== ТЕКСТОВЫЙ ХЭНДЛЕР ==========
@dp.message(F.text & ~F.text.startswith("/"))
async def text_handler(msg: types.Message):
    uid = msg.from_user.id
    state = _states.get(uid)

    if state == "await_promo":
        code = msg.text.strip()
        pool = await get_pool()
        async with pool.acquire() as db:
            async with db.transaction():
                promo = await db.fetchrow(
                    "SELECT * FROM promo_codes WHERE code=$1 AND active=TRUE FOR UPDATE",
                    code
                )
                if not promo:
                    await msg.answer("❌ Неверный", reply_markup=get_menu(uid))
                    _states.pop(uid, None)
                    return
                if promo["used_count"] >= promo["max_uses"]:
                    await msg.answer("❌ Закончился", reply_markup=get_menu(uid))
                    _states.pop(uid, None)
                    return
                if await db.fetchrow("SELECT 1 FROM promo_uses WHERE user_id=$1 AND code=$2", uid, code):
                    await msg.answer("❌ Уже активировали", reply_markup=get_menu(uid))
                    _states.pop(uid, None)
                    return
                await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", promo["amount"], uid)
                await db.execute("UPDATE promo_codes SET used_count = used_count + 1 WHERE code=$1", code)
                await db.execute("INSERT INTO promo_uses (user_id, code, used_at) VALUES ($1,$2,$3)", uid, code, time.time())
        _states.pop(uid, None)
        await msg.answer(f"✅ +<b>{fmt_money(promo['amount'])} монет</b>", reply_markup=get_menu(uid))
        return

    if state == "await_withdraw":
        try:
            amount = float(msg.text.replace(",", "."))
        except Exception:
            await msg.answer("❌ Сумма?", reply_markup=get_menu(uid))
            return
        min_wd = await get_min_withdraw()
        u = await get_user(uid)
        bal = u["balance"] if u else 0
        if amount < min_wd:
            await msg.answer(f"❌ Минимум {fmt_money(min_wd)}", reply_markup=get_menu(uid))
            return
        if amount > bal:
            await msg.answer(f"❌ У вас {fmt_money(bal)}", reply_markup=get_menu(uid))
            return
        _states.pop(uid, None)
        pool = await get_pool()
        async with pool.acquire() as db:
            async with db.transaction():
                if await db.execute(
                    "UPDATE users SET balance = balance - $1 WHERE user_id=$2 AND balance >= $1",
                    amount, uid
                ) == "UPDATE 0":
                    await msg.answer("❌ Недостаточно", reply_markup=get_menu(uid))
                    return
                wid = (
                    await db.fetchrow(
                        "INSERT INTO withdrawals (user_id, amount, status, created_at) VALUES ($1,$2,'pending',$3) RETURNING id",
                        uid, amount, time.time()
                    )
                )["id"]
        await msg.answer(f"⏳ Вывод {fmt_money(amount)} монет обрабатывается…", reply_markup=get_menu(uid))
        resp = await bc_transfer(uid, amount)
        if resp.get("status") == "ok":
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute("UPDATE withdrawals SET status='done', tx_id=$1 WHERE id=$2", resp.get("transaction_id"), wid)
            await msg.answer(
                f"✅ Выведено: <b>{fmt_money(amount)}</b>\nTX: <code>{str(resp.get('transaction_id',''))[:16]}…</code>\n\n💎 <a href=\"https://t.me/byteappbot\">@byteappbot</a>",
                reply_markup=get_menu(uid)
            )
            await notify_admin(
                f"💸 Выплата\n👤 {await get_user_display(uid)}\n💰 {fmt_money(amount)}\nTX: <code>{resp.get('transaction_id','')}</code>"
            )
            try:
                await check_achievements(uid)
            except Exception:
                pass
        else:
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", amount, uid)
                await db.execute("UPDATE withdrawals SET status='failed', error=$1 WHERE id=$2", resp.get("error", ""), wid)
            await msg.answer(f"❌ Ошибка: {resp.get('error','unknown')}\nСредства возвращены.", reply_markup=get_menu(uid))
        return

    if state and state.startswith("await_ctask_photo_"):
        await msg.answer("📸 Пожалуйста, отправьте именно <b>фотографию (скриншот)</b> выполнения задания или нажмите «📸 Скрин-задания» для отмены.")
        return

    if state == "adm_custom_add":
        if uid != ADMIN_ID:
            _states.pop(uid, None)
            return
        parts = [p.strip() for p in msg.text.split("|")]
        if len(parts) == 4:
            title, desc, link, rw_s = parts
        elif len(parts) == 3:
            title, link, rw_s = parts
            desc = ""
        else:
            await msg.answer("❌ Формат:\n<code>Название | Описание | Ссылка | Награда</code>")
            return
        try:
            rw = float(rw_s.replace(",", "."))
            if rw <= 0:
                await msg.answer("❌ Награда должна быть > 0")
                return
        except Exception:
            await msg.answer("❌ Укажите числом награду в конце")
            return
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute(
                "INSERT INTO custom_tasks (title, description, link, reward, active, created_at) VALUES ($1,$2,$3,$4,TRUE,$5)",
                title, desc, link, rw, time.time()
            )
        _states.pop(uid, None)
        text, markup = await _build_admin_custom_tasks_view()
        await msg.answer(f"✅ Задание <b>{escape_html(title)}</b> (+{fmt_money(rw)}) добавлено!\n\n{text}", reply_markup=markup)
        return

    if state in ("adm_wh_flowly", "adm_wh_brizahub", "adm_wh_flyer", "adm_wh_darkboost", "adm_wh_trafsly"):
        if uid != ADMIN_ID:
            _states.pop(uid, None)
            return
        val = msg.text.strip()
        key_map = {
            "adm_wh_flowly": ("wh_key_flowly", "Flowly"),
            "adm_wh_brizahub": ("wh_key_brizahub", "BrizaHub"),
            "adm_wh_flyer": ("wh_key_flyer", "Flyer"),
            "adm_wh_darkboost": ("wh_key_darkboost", "DarkBoost"),
            "adm_wh_trafsly": ("wh_key_trafsly", "Trafsly"),
        }
        db_key, label = key_map[state]
        if val in ("-", "очистить", "удалить", "clear"):
            await set_setting(db_key, "")
            _states.pop(uid, None)
            await msg.answer(f"🗑 Секрет <b>{label}</b> очищен.", reply_markup=webhooks_kb())
            return
        await set_setting(db_key, val)
        _states.pop(uid, None)
        await msg.answer(f"✅ Секрет <b>{label}</b> сохранён!", reply_markup=webhooks_kb())
        return

    if state == "adm_reward":
        try:
            v = float(msg.text.replace(",", "."))
            if v <= 0:
                await msg.answer("❌ > 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("reward", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}", reply_markup=admin_menu())
        return

    if state == "adm_max":
        try:
            v = int(msg.text)
        except Exception:
            await msg.answer("❌ Целое")
            return
        if v > MAX_MAX_SPONSORS or v < 1:
            await msg.answer(f"❌ 1-{MAX_MAX_SPONSORS}")
            return
        await set_setting("max_sponsors", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {v}", reply_markup=admin_menu())
        return

    if state == "adm_price_scale":
        if uid != ADMIN_ID:
            _states.pop(uid, None)
            return
        try:
            v = float(msg.text.replace(",", "."))
        except Exception:
            await msg.answer("❌ Нужно число, например 90")
            return
        if v <= 0:
            await msg.answer("❌ Курс должен быть больше нуля")
            return
        await set_setting("price_scale_brizahub", v)
        _states.pop(uid, None)
        try:
            known, total = await rebase_prices()
            rebase_note = f"\n♻️ Пересчитано: {known} из {total} заданий"
        except Exception as e:
            rebase_note = ""
            logging.error("rebase_prices: %s", e)
        text, markup = await _priority_view()
        await msg.answer(f"✅ Курс Briza: 1 USDT = {v:g} ₽{rebase_note}\n\n{text}", reply_markup=markup)
        return

    if state == "adm_daily":
        try:
            v = float(msg.text.replace(",", "."))
            if v <= 0:
                await msg.answer("❌ > 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("daily_bonus", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ База бонуса дня: {fmt_money(v)}", reply_markup=admin_menu())
        return

    if state == "adm_minw":
        try:
            v = float(msg.text.replace(",", "."))
            if v <= 0:
                await msg.answer("❌ > 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("min_withdraw", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}", reply_markup=admin_menu())
        return

    if state == "adm_refb":
        try:
            v = float(msg.text.replace(",", "."))
            if v < 0:
                await msg.answer("❌ ≥ 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("ref_bonus", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}", reply_markup=admin_menu())
        return

    if state == "adm_refs":
        try:
            v = int(msg.text)
            if v < 1:
                await msg.answer("❌ ≥ 1")
                return
        except Exception:
            await msg.answer("❌ Целое")
            return
        await set_setting("ref_subs", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ Порог подписок: {v}", reply_markup=admin_menu())
        return

    if state == "adm_reflvl2":
        try:
            v = float(msg.text.replace(",", "."))
            if v < 0 or v > 100:
                await msg.answer("❌ 0–100")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("ref_lvl2_pct", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ 2-й уровень: {fmt_money(v)}%", reply_markup=admin_menu())
        return

    if state and state.startswith("seg_broadcast:"):
        seg = state.split(":", 1)[1]
        _states.pop(uid, None)
        where, args = _segment_where(seg)
        pool = await get_pool()
        async with pool.acquire() as db:
            rows = await db.fetch(f"SELECT user_id FROM users u WHERE u.blocked=FALSE AND {where}", *args)
        ok = 0
        fail = 0
        for r in rows:
            try:
                await msg.copy_to(r["user_id"])
                ok += 1
            except Exception:
                fail += 1
            await asyncio.sleep(0.05)
        await msg.answer(f"📢 Рассылка ({seg}) готова\n✅ {ok}\n❌ {fail}", reply_markup=admin_menu())
        return

    if state == "adm_broadcast":
        _states.pop(uid, None)
        await msg.answer("📢 Рассылка…")
        pool = await get_pool()
        async with pool.acquire() as db:
            rows = await db.fetch("SELECT user_id FROM users WHERE blocked=FALSE")
        ok = 0
        fail = 0
        for r in rows:
            try:
                await msg.copy_to(r["user_id"])
                ok += 1
            except Exception:
                fail += 1
            await asyncio.sleep(0.05)
        await msg.answer(f"✅ {ok}\n❌ {fail}", reply_markup=admin_menu())
        return

    if state == "adm_promo_create":
        parts = [p.strip() for p in msg.text.split("|")]
        if len(parts) != 3:
            await msg.answer("❌ <code>КОД | СУММА | АКТ</code>")
            return
        code, a_s, u_s = parts
        try:
            a = float(a_s)
            u = int(u_s)
        except Exception:
            await msg.answer("❌ Числа")
            return
        pool = await get_pool()
        async with pool.acquire() as db:
            try:
                await db.execute(
                    "INSERT INTO promo_codes (code, amount, max_uses, created_at) VALUES ($1,$2,$3,$4)",
                    code, a, u, time.time()
                )
            except Exception:
                await msg.answer("❌ Уже есть")
                return
        _states.pop(uid, None)
        await msg.answer(f"✅ <code>{code}</code>: {fmt_money(a)} × {u}", reply_markup=admin_menu())
        return

    if state == "adm_find":
        query = msg.text.strip()
        _states.pop(uid, None)
        target = await find_user(query)
        if not target:
            await msg.answer("❌ Не найден", reply_markup=admin_menu())
            return
        u = await get_user(target)
        pool = await get_pool()
        async with pool.acquire() as db:
            refs = (await db.fetchrow("SELECT COUNT(*) as c FROM users WHERE referrer_id=$1 AND ref_rewarded IS TRUE", target))["c"]
            subs = (await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", target))["c"]
        await msg.answer(
            f"🔎 {user_display(target, u['username'])}\n💰 {fmt_money(u['balance'])}\n📊 {subs}\n🤝 {refs}",
            reply_markup=admin_menu()
        )
        return

    if state == "adm_why":
        query = msg.text.strip()
        _states.pop(uid, None)
        target = await find_user(query)
        if not target:
            await msg.answer("❌ Пользователь не найден", reply_markup=admin_menu())
            return
        text = await build_why_report(target)
        kb = InlineKeyboardBuilder()
        kb.row(InlineKeyboardButton(text="🔄 Перепроверить сейчас", callback_data=f"why_recheck_{target}"))
        kb.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="diag_back"))
        await msg.answer(text[:4000], reply_markup=kb.as_markup(), disable_web_page_preview=True)
        return

    if state == "adm_give":
        parts = msg.text.strip().split()
        if len(parts) != 2:
            await msg.answer("❌ <code>ID СУММА</code>")
            return
        target = await find_user(parts[0])
        if not target:
            await msg.answer("❌ Не найден")
            return
        try:
            a = float(parts[1].replace(",", "."))
        except Exception:
            await msg.answer("❌ Сумма")
            return
        await add_balance(target, a)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(a)} → {await get_user_display(target)}", reply_markup=admin_menu())
        try:
            await bot.send_message(target, f"🎁 +<b>{fmt_money(a)} монет</b>")
        except Exception:
            pass
        return

# ========== КОМАНДЫ ==========
@dp.message(Command("ban"))
async def cmd_ban(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        q = msg.text.split()[1]
    except Exception:
        await msg.answer("Формат: /ban ID")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET blocked=TRUE WHERE user_id=$1", t)
    await msg.answer(f"🚫 {await get_user_display(t)}", reply_markup=admin_menu())

@dp.message(Command("unban"))
async def cmd_unban(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        q = msg.text.split()[1]
    except Exception:
        await msg.answer("Формат: /unban ID")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET blocked=FALSE WHERE user_id=$1", t)
    await msg.answer(f"✅ {await get_user_display(t)}", reply_markup=admin_menu())

@dp.message(Command("give"))
async def cmd_give(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        p = msg.text.split()
        q = p[1]
        a = float(p[2].replace(",", "."))
    except Exception:
        await msg.answer("Формат: /give ID СУММА")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    await add_balance(t, a)
    await msg.answer(f"✅ {fmt_money(a)} → {await get_user_display(t)}", reply_markup=admin_menu())
    try:
        await bot.send_message(t, f"🎁 +<b>{fmt_money(a)} монет</b>")
    except Exception:
        pass

@dp.message(Command("errors"))
async def cmd_errors(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        rows = await get_recent_errors(hours=3)
    except Exception as e:
        await msg.answer(f"❌ {e}")
        return
    if not rows:
        await msg.answer("✅ Ошибок нет")
        return
    text = "⚠️ <b>Ошибки:</b>\n\n"
    for r in rows[:15]:
        ts = time.strftime("%d.%m %H:%M", time.localtime(r["created_at"]))
        text += f"<b>{escape_html(r['service'])}</b> · {escape_html(r['error_type'])}\n<code>{escape_html((r['message'] or '')[:100])}</code>\n<i>{ts}</i>\n\n"
    await msg.answer(text[:4000])

# ========== МЕДИА (СКРИНШОТЫ И РАССЫЛКА) ==========
@dp.message(F.photo)
async def photo_handler(msg: types.Message):
    uid = msg.from_user.id
    state = _states.get(uid) or ""

    if state.startswith("await_ctask_photo_"):
        try:
            task_id = int(state.replace("await_ctask_photo_", ""))
        except Exception:
            _states.pop(uid, None)
            return

        pool = await get_pool()
        async with pool.acquire() as db:
            t = await db.fetchrow(
                "SELECT id, title, reward, active FROM custom_tasks WHERE id=$1",
                task_id
            )
            if not t or not t["active"]:
                _states.pop(uid, None)
                await msg.answer("❌ Это задание уже неактивно.", reply_markup=get_menu(uid))
                return
            existing = await db.fetchrow(
                "SELECT status FROM custom_submissions WHERE task_id=$1 AND user_id=$2 AND status IN ('pending', 'approved')",
                task_id, uid
            )
            if existing:
                _states.pop(uid, None)
                await msg.answer("⏳ Вы уже отправили скриншот по этому заданию.", reply_markup=get_menu(uid))
                return
            photo_id = msg.photo[-1].file_id
            sub_row = await db.fetchrow(
                "INSERT INTO custom_submissions (task_id, user_id, photo_file_id, status, created_at) VALUES ($1,$2,$3,'pending',$4) RETURNING id",
                task_id, uid, photo_id, time.time()
            )
        _states.pop(uid, None)
        await msg.answer(
            "✅ <b>Скриншот отправлен на проверку!</b>\n\nПосле подтверждения монеты автоматически зачислятся на ваш баланс.",
            reply_markup=get_menu(uid)
        )

        if ADMIN_ID:
            kb = InlineKeyboardBuilder()
            kb.button(text=f"✅ Одобрить (+{fmt_money(t['reward'])})", callback_data=f"csub_ok_{sub_row['id']}")
            kb.button(text="❌ Отклонить", callback_data=f"csub_no_{sub_row['id']}")
            kb.adjust(2)
            user_str = user_display(uid, msg.from_user.username)
            caption = (
                f"📸 <b>Новый скриншот по заданию #{sub_row['id']}</b>\n\n"
                f"👤 Пользователь: {user_str}\n"
                f"📌 Задание: <b>{escape_html(t['title'])}</b>\n"
                f"💰 Награда: <b>{fmt_money(t['reward'])} монет</b>"
            )
            try:
                await bot.send_photo(ADMIN_ID, photo=photo_id, caption=caption, reply_markup=kb.as_markup())
            except Exception as e:
                await log_error("custom_tasks", "send_photo_admin", str(e))
        return

    if uid == ADMIN_ID and state == "adm_broadcast":
        _states.pop(uid, None)
        await msg.answer("📢 Рассылка…")
        pool = await get_pool()
        async with pool.acquire() as db:
            rows = await db.fetch("SELECT user_id FROM users WHERE blocked=FALSE")
        ok = 0
        fail = 0
        for r in rows:
            try:
                await msg.copy_to(r["user_id"])
                ok += 1
            except Exception:
                fail += 1
            await asyncio.sleep(0.05)
        await msg.answer(f"✅ {ok}\n❌ {fail}", reply_markup=admin_menu())

@dp.message((F.video | F.document | F.animation | F.sticker | F.voice) & (F.from_user.id == ADMIN_ID))
async def media_broadcast_handler(msg: types.Message):
    uid = msg.from_user.id
    if _states.get(uid) != "adm_broadcast":
        return
    _states.pop(uid, None)
    await msg.answer("📢 Рассылка…")
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("SELECT user_id FROM users WHERE blocked=FALSE")
    ok = 0
    fail = 0
    for r in rows:
        try:
            await msg.copy_to(r["user_id"])
            ok += 1
        except Exception:
            fail += 1
        await asyncio.sleep(0.05)
    await msg.answer(f"✅ {ok}\n❌ {fail}", reply_markup=admin_menu())

# ========== АДМИН CALLBACKS ==========
@dp.callback_query(F.data == "adm_custom_tasks")
async def adm_custom_tasks(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states.pop(cq.from_user.id, None)
    await cq.answer()
    text, markup = await _build_admin_custom_tasks_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        await cq.message.answer(text, reply_markup=markup)

@dp.callback_query(F.data == "adm_custom_add")
async def adm_custom_add(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_custom_add"
    await cq.answer()
    kb = InlineKeyboardBuilder()
    kb.button(text="⬅️ Отмена", callback_data="adm_custom_tasks")
    prompt_text = (
        "➕ <b>Новое скрин-задание</b>\n\n"
        "Отправьте данные одним сообщением в формате:\n"
        "<code>Название | Описание | Ссылка | Награда</code>\n\n"
        "Пример:\n"
        "<code>Бот спонсора | Перейдите в бота и нажмите Старт | https://t.me/example_bot | 500</code>"
    )
    try:
        await cq.message.edit_text(prompt_text, reply_markup=kb.as_markup())
    except Exception:
        await cq.message.answer(prompt_text, reply_markup=kb.as_markup())

@dp.callback_query(F.data.startswith("adm_custom_del_"))
async def adm_custom_del(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        tid = int(cq.data.replace("adm_custom_del_", ""))
    except Exception:
        await cq.answer("Ошибка ID", show_alert=True)
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("DELETE FROM custom_tasks WHERE id=$1", tid)
    await cq.answer("Удалено 🗑")
    text, markup = await _build_admin_custom_tasks_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        await cq.message.answer(text, reply_markup=markup)

@dp.callback_query(F.data == "adm_reward")
async def adm_reward(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_reward"
    await cq.answer()
    try:
        await cq.message.edit_text(f"💰 Текущая: <b>{fmt_money(await get_reward())}</b>\n\nНовое:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_max")
async def adm_max(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_max"
    await cq.answer()
    try:
        await cq.message.edit_text(f"👥 Текущий: <b>{await get_max_sponsors()}</b>\n\n1-{MAX_MAX_SPONSORS}:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_daily")
async def adm_daily(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_daily"
    await cq.answer()
    cur = await get_setting("daily_bonus", os.getenv("DEFAULT_DAILY_BONUS", "25"))
    try:
        await cq.message.edit_text(
            f"🎁 <b>Бонус дня</b>\n\nСейчас база: <b>{fmt_money(cur)}</b>\n"
            f"Растёт со стриком до x5.\n\nОтправьте новое значение:"
        )
    except Exception:
        pass

@dp.callback_query(F.data == "adm_reflvl2")
async def adm_reflvl2(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_reflvl2"
    await cq.answer()
    cur = await get_setting("ref_lvl2_pct", os.getenv("DEFAULT_REF_LVL2_PCT", "10"))
    try:
        await cq.message.edit_text(
            f"🌐 <b>Рефералы 2-го уровня</b>\n\nСейчас: <b>{fmt_money(cur)}%</b> от бонуса реферера\n"
            f"0 — выключить.\n\nОтправьте процент (0–100):"
        )
    except Exception:
        pass

@dp.callback_query(F.data == "adm_segment")
async def adm_segment(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    pool = await get_pool()
    async with pool.acquire() as db:
        total = int(await db.fetchval("SELECT COUNT(*) FROM users WHERE blocked=FALSE") or 0)
        zero_subs = int(await db.fetchval("""
            SELECT COUNT(*) FROM users u WHERE u.blocked=FALSE AND NOT EXISTS
            (SELECT 1 FROM sponsor_tasks t WHERE t.user_id=u.user_id AND t.status='subscribed')
        """) or 0)
        active = int(await db.fetchval("""
            SELECT COUNT(DISTINCT user_id) FROM sponsor_tasks
            WHERE status='subscribed' AND created_at > $1
        """, time.time() - 7 * 86400) or 0)
        rich = int(await db.fetchval("SELECT COUNT(*) FROM users WHERE blocked=FALSE AND balance >= 1000") or 0)
    kb = InlineKeyboardBuilder()
    kb.button(text=f"📢 Всем ({total})", callback_data="seg_send:all")
    kb.button(text=f"😴 Без подписок ({zero_subs})", callback_data="seg_send:nosubs")
    kb.button(text=f"🔥 Активные 7д ({active})", callback_data="seg_send:active")
    kb.button(text=f"💎 Богатые ≥1000 ({rich})", callback_data="seg_send:rich")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(1, 1, 1, 1, 1)
    try:
        await cq.message.edit_text("📢 <b>Рассылка по сегментам</b>\n\nВыберите аудиторию:", reply_markup=kb.as_markup())
    except Exception:
        pass

@dp.callback_query(F.data.startswith("seg_send:"))
async def cb_seg_send(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    seg = cq.data.split(":", 1)[1]
    _states[cq.from_user.id] = f"seg_broadcast:{seg}"
    await cq.answer()
    names = {"all": "всем", "nosubs": "без подписок", "active": "активным 7д", "rich": "богатым"}
    try:
        await cq.message.edit_text(f"📢 Рассылка {names.get(seg,'')}. Отправьте сообщение:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_export")
async def adm_export(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Готовлю…")
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT user_id, username, balance, referrer_id, created_at, blocked FROM users ORDER BY created_at ASC"
        )
    lines = ["user_id,username,balance,referrer_id,created_at,blocked"]
    for r in rows:
        un = (r["username"] or "").replace(",", " ")
        ts = time.strftime("%Y-%m-%d %H:%M", time.localtime(r["created_at"] or 0))
        lines.append(f"{r['user_id']},{un},{r['balance']},{r['referrer_id'] or ''},{ts},{r['blocked']}")
    csv_text = "\n".join(lines)
    path = f"/tmp/users_export_{int(time.time())}.csv"
    with open(path, "w", encoding="utf-8") as f:
        f.write(csv_text)
    try:
        from aiogram.types import FSInputFile
        await cq.message.answer_document(FSInputFile(path), caption=f"📥 Экспорт базы: {len(rows)} пользователей")
    except Exception as e:
        await cq.message.answer(f"❌ Не удалось отправить файл: {escape_html(str(e)[:100])}")

@dp.callback_query(F.data == "adm_minw")
async def adm_minw(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_minw"
    await cq.answer()
    try:
        await cq.message.edit_text(f"📥 Мин: <b>{fmt_money(await get_min_withdraw())}</b>\n\nНовое:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_refb")
async def adm_refb(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_refb"
    await cq.answer()
    try:
        await cq.message.edit_text(f"🤝 Реф-награда: <b>{fmt_money(await get_ref_bonus())}</b>\n\nНовое:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_refs")
async def adm_refs(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_refs"
    await cq.answer()
    try:
        await cq.message.edit_text(f"🎯 Подписок для зачёта реферала: <b>{await get_ref_subs()}</b>\n\nНовое (≥ 1):")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_webhooks")
async def adm_webhooks(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    secret = await get_webhook_secret()
    base = WEBHOOK_URL or "https://ВАШ-ДОМЕН"
    fl_key = "✅ задан" if await get_setting("wh_key_flowly", "") else "❌ не задан"
    bh_key = "✅ задан" if await get_setting("wh_key_brizahub", "") else "❌ не задан"
    fy_key = "✅ задан" if await get_setting("wh_key_flyer", "") else "❌ не задан"
    db_key = "✅ задан" if await get_setting("wh_key_darkboost", "") else "❌ не задан"
    tr_key = "✅ задан" if await get_setting("wh_key_trafsly", "") else "❌ не задан"
    lines = [
        "🌐 <b>URL-адреса вебхуков</b>\n",
        "Скопируйте нужный URL в настройки кабинета сервиса:\n",
    ]
    for svc in SERVICES_ALL:
        lines.append(f"• <b>{svc}</b>:\n<code>{base}/webhook/{svc}/{secret}</code>")
    lines.append(
        f"\n🔐 <b>Секреты подписи (HMAC):</b>\n"
        f"• Flowly: {fl_key}\n"
        f"• BrizaHub: {bh_key}\n"
        f"• Flyer: {fy_key}\n"
        f"• DarkBoost: {db_key}\n"
        f"• Trafsly (Api-Key): {tr_key}\n\n"
        f"💡 <i>Если сервис не принимает токен в URL, укажите <code>{base}/webhook/&lt;сервис&gt;</code> и сохраните его секрет кнопками ниже:</i>"
    )
    try:
        await cq.message.edit_text("\n".join(lines), reply_markup=webhooks_kb(), disable_web_page_preview=True)
    except Exception:
        await cq.message.answer("\n".join(lines), reply_markup=webhooks_kb(), disable_web_page_preview=True)

@dp.callback_query(F.data.in_({"adm_wh_flowly", "adm_wh_brizahub", "adm_wh_flyer", "adm_wh_darkboost", "adm_wh_trafsly"}))
async def adm_wh_key_prompt(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = cq.data
    await cq.answer()
    hints = {
        "adm_wh_flowly": "🔑 Отправьте <b>ключ подписи Flowly</b> (из настроек вебхука Flowly):\n\n<i>Для очистки отправьте <code>-</code></i>",
        "adm_wh_brizahub": "🔑 Отправьте <b>секрет BrizaHub</b> (начинается с <code>whsec_...</code>):\n\n<i>Для очистки отправьте <code>-</code></i>",
        "adm_wh_flyer": "🔑 Отправьте <b>секрет вебхука Flyer</b> (если задан в кабинете Flyer):\n\n<i>Для очистки отправьте <code>-</code></i>",
        "adm_wh_darkboost": "🔑 Отправьте <b>секрет вебхука DarkBoost</b> (из настроек вебхука DarkBoost):\n\n<i>Для очистки отправьте <code>-</code></i>",
    }
    try:
        await cq.message.edit_text(hints[cq.data])
    except Exception:
        await cq.message.answer(hints[cq.data])

@dp.callback_query(F.data == "adm_stats")
async def adm_stats(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        total = (await db.fetchrow("SELECT COUNT(*) as c FROM users"))["c"]
        blocked = (await db.fetchrow("SELECT COUNT(*) as c FROM users WHERE blocked=TRUE"))["c"]
        balances = (await db.fetchrow("SELECT COALESCE(SUM(balance),0) as s FROM users"))["s"]
        subs = (await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE status='subscribed'"))["c"]
        paid = (await db.fetchrow("SELECT COALESCE(SUM(amount),0) as s FROM withdrawals WHERE status='done'"))["s"]
        pend = (await db.fetchrow("SELECT COUNT(*) as c FROM withdrawals WHERE status='pending'"))["c"]
        errs = (await db.fetchrow("SELECT COUNT(*) as c FROM error_log WHERE created_at > $1", time.time() - 86400))["c"]
    await cq.answer()
    try:
        await cq.message.edit_text(
            f"📊 <b>Статистика</b>\n\n👥 {total} (🚫 {blocked})\n💰 {fmt_money(balances)}\n✅ {subs}\n💸 {fmt_money(paid)}\n📥 {pend}\n⚠️ {errs}",
            reply_markup=admin_menu()
        )
    except Exception:
        pass

@dp.callback_query(F.data == "adm_why")
async def adm_why(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_why"
    await cq.answer()
    try:
        await cq.message.edit_text(
            "🩺 <b>Почему не засчитало</b>\n\n"
            "Отправьте ID или @username пользователя.\n"
            "Покажу все его задания: что подтверждено, что висит, что закрыто, и с какого сервиса."
        )
    except Exception:
        pass

async def build_why_report(user_id: int) -> str:
    """Подробно: почему у пользователя не засчитываются задания."""
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT service, assignment_id, link, status, created_at, confirmed_at, provider_price,
                   normalized_price, provider_reason
            FROM sponsor_tasks WHERE user_id=$1
            ORDER BY created_at DESC LIMIT 60
        """, user_id)
        u = await get_user(user_id)

    u_disp = user_display(user_id, u["username"] if u else None)
    lines = [f"🩺 <b>Разбор заданий</b>\n👤 {u_disp}\n"]
    counters: dict[str, dict[str, int]] = {}
    old_pending: list[str] = []
    now = time.time()
    for r in rows:
        svc = r["service"]
        c = counters.setdefault(svc, {"subscribed": 0, "pending": 0, "expired": 0, "unsubscribed": 0})
        st = r["status"]
        c[st] = c.get(st, 0) + 1
        if st == "pending" and now - float(r["created_at"] or 0) > 24 * 3600:
            old_pending.append(f"• {svc} — <code>{escape_html(str(r['assignment_id'])[:24])}</code>")

    if not rows:
        return lines[0] + "\nЗаданий вообще нет — пользователь не открывал «Задания» или все биржи вернули пусто."

    for svc, c in counters.items():
        parts = []
        if c.get("subscribed"):
            parts.append(f"✅ {c['subscribed']}")
        if c.get("pending"):
            parts.append(f"⏳ {c['pending']}")
        if c.get("expired"):
            parts.append(f"⌛️ {c['expired']}")
        if c.get("unsubscribed"):
            parts.append(f"❌ {c['unsubscribed']}")
        enabled = "вкл" if await is_service_enabled(svc) else "ВЫКЛ"
        lines.append(f"<b>{svc}</b> ({enabled}): " + ", ".join(parts))

    # Причины по неоплаченным заданиям — что именно ответила биржа.
    why_rows = [r for r in rows if r["status"] == "pending" and str(r["provider_reason"] or "").strip()]
    if why_rows:
        lines.append(f"\n❓ <b>Почему нет начисления ({len(why_rows)}):</b>")
        seen = set()
        for r in why_rows[:12]:
            key = (r["service"], r["provider_reason"])
            if key in seen:
                continue
            seen.add(key)
            lines.append(f"• <b>{escape_html(r['service'])}</b>: {escape_html(r['provider_reason'])}")
        lines.append("<i>Это ответ биржи на проверку задания. Деньги не придут, пока причина не снимется.</i>")

    if old_pending:
        lines.append(f"\n🕸 <b>Висят больше суток ({len(old_pending)}):</b>")
        lines.extend(old_pending[:10])
        lines.append("<i>Такие высыхают: биржа уже не подтвердит или пользователь отписался.</i>")

    lines.append(
        "\n<b>Что делать:</b>\n"
        "• много ⏳ — нажать «Перепроверить сейчас»\n"
        "• много ⌛️ — задание закрыто биржей, это норма\n"
        "• 0 заданий от сервиса — ключ или модерация"
    )
    return "\n".join(lines)

@dp.callback_query(F.data.startswith("why_recheck_"))
async def why_recheck(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        target = int(cq.data.replace("why_recheck_", ""))
    except ValueError:
        await cq.answer("Ошибка", show_alert=True)
        return
    await cq.answer("Проверяю…")
    pool = await get_pool()
    async with pool.acquire() as db:
        links = [r["link"] for r in await db.fetch(
            "SELECT DISTINCT link FROM sponsor_tasks WHERE user_id=$1 AND status='pending'", target)]
    got = 0
    if links:
        try:
            async with get_user_lock(target):
                got = await check_all(target, links, "админ-перепроверка")
        except Exception as e:
            logging.exception("why_recheck failed")
            await cq.message.answer(f"❌ Ошибка проверки: {type(e).__name__}")
            return
    text = await build_why_report(target)
    text += f"\n\n✅ Перепроверено, новых: <b>{got}</b>"
    try:
        await cq.message.edit_text(text[:4000],
                                   reply_markup=InlineKeyboardBuilder().row(
                                       InlineKeyboardButton(text="⬅️ Назад", callback_data="diag_back")
                                   ).as_markup())
    except Exception:
        await cq.message.answer(text[:4000])

@dp.callback_query(F.data == "adm_find")
async def adm_find(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_find"
    await cq.answer()
    try:
        await cq.message.edit_text("🔎 <b>Найти юзера</b>\n\nID или @username:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_give")
async def adm_give(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_give"
    await cq.answer()
    try:
        await cq.message.edit_text("💎 <b>Начислить</b>\n\n<code>ID СУММА</code>")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_broadcast")
async def adm_broadcast(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_broadcast"
    await cq.answer()
    try:
        await cq.message.edit_text("📢 Отправьте сообщение:")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_promo_create")
async def adm_promo_create(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_promo_create"
    await cq.answer()
    try:
        await cq.message.edit_text("Формат: <code>КОД | СУММА | АКТ</code>")
    except Exception:
        pass

@dp.callback_query(F.data == "adm_withdraws")
async def adm_withdraws(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT w.id, w.user_id, w.amount, w.status, u.username FROM withdrawals w LEFT JOIN users u ON u.user_id = w.user_id ORDER BY w.id DESC LIMIT 20"
        )
    if not rows:
        await cq.answer("Нет заявок", show_alert=True)
        return
    text = "📥 <b>Последние выводы:</b>\n\n"
    for r in rows:
        emoji = {"done": "✅", "pending": "⏳", "failed": "❌"}.get(r["status"], "•")
        text += f"{emoji} #{r['id']} · {user_display(r['user_id'], r['username'])} · <b>{fmt_money(r['amount'])}</b>\n"
    await cq.answer()
    try:
        await cq.message.edit_text(text[:4000], reply_markup=admin_menu())
    except Exception:
        pass

@dp.callback_query(F.data == "adm_diag")
async def adm_diag(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("📊 <b>Диагностика</b>", reply_markup=diag_kb())
    except Exception:
        await cq.message.answer("📊 <b>Диагностика</b>", reply_markup=diag_kb())

@dp.callback_query(F.data == "diag_back")
async def cb_diag_back(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states.pop(cq.from_user.id, None)
    await cq.answer()
    try:
        await cq.message.edit_text("⚙️ <b>Панель</b>", reply_markup=admin_menu())
    except Exception:
        pass

@dp.callback_query(F.data == "diag_services")
async def cb_diag_services(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Проверяем…")
    try:
        await cq.message.edit_text("🔎 <b>Проверяем…</b>")
    except Exception:
        pass
    try:
        report = await run_diagnostics()
    except Exception as e:
        report = f"❌ {e}"
    if len(report) > 4000:
        report = report[:4000] + "…"
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄", callback_data="diag_services")
    kb.button(text="⚠️", callback_data="diag_errors")
    kb.button(text="⬅️", callback_data="diag_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(report, reply_markup=kb.as_markup())
    except Exception:
        try:
            await cq.message.answer(report, reply_markup=kb.as_markup())
        except Exception:
            pass

@dp.callback_query(F.data == "diag_errors")
async def cb_diag_errors(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        rows = await get_recent_errors(hours=3)
    except Exception as e:
        await cq.answer(f"Ошибка БД: {e}", show_alert=True)
        return
    if not rows:
        text = "✅ <b>Ошибок нет</b>"
    else:
        text = "⚠️ <b>Ошибки:</b>\n\n"
        for r in rows[:15]:
            ts = time.strftime("%d.%m %H:%M", time.localtime(r["created_at"]))
            text += f"<b>{escape_html(r['service'])}</b> · {escape_html(r['error_type'])}\n<code>{escape_html((r['message'] or '')[:100])}</code>\n<i>{ts}</i>\n\n"
    if len(text) > 4000:
        text = text[:4000] + "…"
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄", callback_data="diag_errors")
    kb.button(text="🔍", callback_data="diag_services")
    kb.button(text="⬅️", callback_data="diag_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text, reply_markup=kb.as_markup())
    except Exception:
        try:
            await cq.message.answer(text, reply_markup=kb.as_markup())
        except Exception:
            pass

@dp.callback_query(F.data == "adm_top")
async def adm_top(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("🏆 <b>Топ</b>", reply_markup=top_kb())
    except Exception:
        await cq.message.answer("🏆 <b>Топ</b>", reply_markup=top_kb())

@dp.callback_query(F.data == "top_back")
async def cb_top_back(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("⚙️ <b>Панель</b>", reply_markup=admin_menu())
    except Exception:
        pass

@dp.callback_query(F.data == "top_balance")
async def cb_top_balance(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    rows = await get_top_by_balance(15)
    text = (
        "🏆 <b>Топ по балансу</b>\n\n"
        + "".join(f"{i}. {user_display(r['user_id'], r['username'])} — <b>{fmt_money(r['balance'])}</b>\n" for i, r in enumerate(rows, 1))
        if rows else "📭 Пусто"
    )
    kb = InlineKeyboardBuilder()
    kb.button(text="🤝", callback_data="top_refs")
    kb.button(text="🔄", callback_data="top_balance")
    kb.button(text="⬅️", callback_data="top_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup())
    except Exception:
        pass

@dp.callback_query(F.data == "top_refs")
async def cb_top_refs(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    rows = await get_top_by_refs(15)
    text = (
        "🏆 <b>Топ по партнёрам</b>\n\n"
        + "".join(f"{i}. {user_display(r['user_id'], r['username'])} — <b>{r['refs_count'] or 0}</b>\n" for i, r in enumerate(rows, 1))
        if rows else "📭 Пусто"
    )
    kb = InlineKeyboardBuilder()
    kb.button(text="👛", callback_data="top_balance")
    kb.button(text="🔄", callback_data="top_refs")
    kb.button(text="⬅️", callback_data="top_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup())
    except Exception:
        pass

# ========== СЕРВИСЫ ==========
@dp.callback_query(F.data == "adm_services")
async def adm_services(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    enabled_map = {s: await is_service_enabled(s) for s in SERVICES_ALL}
    text = "🔌 <b>Управление сервисами</b>\n\nНажми на сервис, чтобы включить/выключить:"
    try:
        await cq.message.edit_text(text, reply_markup=services_menu_kb(enabled_map))
    except Exception:
        await cq.message.answer(text, reply_markup=services_menu_kb(enabled_map))

@dp.callback_query(F.data == "adm_analytics")
async def adm_analytics(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT service,
                   COUNT(*) FILTER (WHERE status='subscribed') AS subs,
                   COUNT(*) FILTER (WHERE status='pending') AS pend,
                   COALESCE(SUM(reward) FILTER (WHERE status='subscribed'), 0) AS paid
            FROM sponsor_tasks
            GROUP BY service
            ORDER BY subs DESC
        """)
        total_u = await db.fetchval("SELECT COUNT(*) FROM users WHERE blocked=FALSE")
    if not rows:
        await cq.answer("Пока нет данных", show_alert=True)
        return
    lines = ["📊 <b>Аналитика по сервисам</b>\n", f"👥 Пользователей: <b>{int(total_u or 0)}</b>\n"]
    grand_subs = 0
    grand_paid = 0.0
    for r in rows:
        svc = r["service"]
        subs = int(r["subs"] or 0)
        pend = int(r["pend"] or 0)
        paid = float(r["paid"] or 0)
        grand_subs += subs
        grand_paid += paid
        enabled_mark = "✅" if await is_service_enabled(svc) else "⏸"
        lines.append(
            f"{enabled_mark} <b>{svc}</b> — подписок: <b>{subs}</b>· ждут: {pend}· выплачено: <b>{fmt_money(paid)}</b>"
        )
    lines.append(f"\n━━━━━━━━━━━━━━━\n💰 Итого подписок: <b>{grand_subs}</b>\n💸 Выплачено: <b>{fmt_money(grand_paid)} монет</b>")
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄 Обновить", callback_data="adm_analytics")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(1, 1)
    await cq.message.edit_text("\n".join(lines)[:4000], reply_markup=kb.as_markup())
@dp.callback_query(F.data == "adm_priority")
async def adm_priority(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    text, markup = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        await cq.message.answer(text, reply_markup=markup)

@dp.callback_query(F.data.startswith("prio_noop_"))
async def prio_noop(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Стрелки ⬆️ ⬇️ меняют позицию")

@dp.callback_query(F.data.startswith("prio_up_") | F.data.startswith("prio_down_"))
async def prio_move(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    up = cq.data.startswith("prio_up_")
    service = cq.data.replace("prio_up_", "").replace("prio_down_", "")
    order = await get_service_priority()
    if service in order:
        i = order.index(service)
        j = i - 1 if up else i + 1
        if 0 <= j < len(order):
            order[i], order[j] = order[j], order[i]
            await set_service_priority(order)
        else:
            await cq.answer("Уже крайний")
            return
    await cq.answer()
    text, markup = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        pass

@dp.callback_query(F.data == "prio_mode")
async def prio_mode_toggle(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    cur = await get_priority_mode()
    new = MODE_ORDER[(MODE_ORDER.index(cur) + 1) % len(MODE_ORDER)] if cur in MODE_ORDER else "priority"
    await set_setting("priority_mode", new)
    await cq.answer(f"Режим: {MODE_LABELS[new]}")
    text, markup = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        pass

@dp.callback_query(F.data == "prio_probe")
async def prio_probe(cq: types.CallbackQuery):
    """Живая проверка: отдаёт ли каждый сервис цену задания."""
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Спрашиваю сервисы…")
    try:
        await cq.message.edit_text("🧪 <b>Проверяю цены…</b>")
    except Exception:
        pass

    admin_user = types.User(id=ADMIN_ID, is_bot=False, first_name="Admin", language_code="ru")
    probes = []
    for svc, coro in (
        ("piarflow", get_piarflow(ADMIN_ID)),
        ("flowly", get_flowly(ADMIN_ID, "ru")),
        ("flyer", fetch_flyer(ADMIN_ID, "ru")),
        ("brizahub", get_brizahub(admin_user)),
        ("trafsly", get_trafsly(admin_user)),
        ("darkboost", get_darkboost(admin_user)),
    ):
        probes.append((svc, coro))

    lines = ["🧪 <b>Цены от сервисов — живая проверка</b>\n"]
    for svc, coro in probes:
        try:
            items = await asyncio.wait_for(coro, timeout=20)
        except Exception as e:
            lines.append(f"❌ <b>{svc}</b> — {type(e).__name__}")
            continue
        if not isinstance(items, list):
            lines.append(f"❌ <b>{svc}</b> — не список")
            continue
        if not items:
            lines.append(f"⚪️ <b>{svc}</b> — заданий нет")
            continue
        with_price = [x for x in items if x.get("price") not in (None, "", 0)]
        if not with_price:
            lines.append(f"❌ <b>{svc}</b> — 0 из {len(items)} с ценой")
            continue
        samples = []
        for x in with_price[:3]:
            norm = await normalize_price(svc, x.get("price"))
            samples.append(f"{x.get('price')}" + (f" → {norm:.2f}₽" if norm is not None else ""))
        lines.append(f"✅ <b>{svc}</b> — {len(with_price)} из {len(items)} с ценой: " + ", ".join(samples))

    lines.append("\n<i>Те, у кого ❌, в режиме «По цене» идут в конец списка.</i>")
    kb = InlineKeyboardBuilder()
    kb.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="adm_priority"))
    text = "\n".join(lines)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup(), disable_web_page_preview=True)
    except Exception:
        await cq.message.answer(text[:4000], reply_markup=kb.as_markup(), disable_web_page_preview=True)

@dp.callback_query(F.data == "prio_rate")
async def prio_rate_prompt(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_price_scale"
    cur = await get_price_scale("brizahub")
    await cq.answer()
    try:
        await cq.message.edit_text(
            f"💱 <b>Курс для Briza Hub</b>\n\n"
            f"Сейчас: 1 USDT = <b>{cur:g} ₽</b>\n\n"
            f"Briza платит в USDT, остальные — в рублях. Чтобы сравнивать цены, "
            f"приводим всё к рублям.\n\nОтправьте новое число:"
        )
    except Exception:
        pass

@dp.callback_query(F.data == "prio_reset")
async def prio_reset(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await set_service_priority(list(SERVICES_ALL))
    await cq.answer("Порядок сброшен")
    text, markup = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=markup)
    except Exception:
        pass

@dp.callback_query(F.data.startswith("svc_toggle_"))
async def svc_toggle(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    service = cq.data.replace("svc_toggle_", "")
    cur = await is_service_enabled(service)
    await set_service_enabled(service, not cur)
    await cq.answer(f"{service}: {'выкл' if cur else 'вкл'}")
    enabled_map = {s: await is_service_enabled(s) for s in SERVICES_ALL}
    text = "🔌 <b>Управление сервисами</b>\n\nНажми на сервис, чтобы включить/выключить:"
    try:
        await cq.message.edit_text(text, reply_markup=services_menu_kb(enabled_map))
    except Exception:
        pass

# ========== ВЕБХУКИ СЕРВИСОВ ==========
SERVICE_KEYS = {
    "piarflow": PIARFLOW_API_KEY,
    "flowly": FLOWLY_API_KEY,
    "flyer": FLYER_API_KEY,
    "brizahub": BRIZAHUB_API_KEY,
    "trafsly": TRAFSLY_API_KEY,
    "darkboost": DARKBOOST_API_KEY,
}

UNSUB_STATUSES = {
    "unsubscribed", "unsubscribe", "unsubscription", "left", "leave", "task.left",
    "abort", "cancelled", "canceled", "revoked", "removed"
}

PENDING_STATUSES = {
    "pending", "task.pending", "waiting", "hold"
}

SUB_STATUSES = {
    "subscribed", "subscribe", "subscription", "complete", "completed", "task.completed",
    "done", "success", "new_status", "sub_completed"
}

def _extract_webhook_token(request: web.Request) -> str:
    if request.match_info.get("secret"):
        return request.match_info["secret"].strip()
    for qk in ("secret", "token", "key", "auth"):
        if request.query.get(qk):
            return request.query[qk].strip()
    for hk in ("X-Webhook-Secret", "X-Api-Key", "Api-Key", "Auth", "Authorization"):
        val = request.headers.get(hk, "").strip()
        if val:
            if val.lower().startswith("bearer "):
                return val[7:].strip()
            return val
    return ""

async def _verify_webhook_auth(service: str, request: web.Request, raw_body: bytes, provided_token: str) -> bool:
    expected_secret = await get_webhook_secret()
    service_key = SERVICE_KEYS.get(service, "")
    valid_tokens = {t for t in (expected_secret, service_key) if t}
    token_ok = bool(provided_token and provided_token in valid_tokens)

    if service == "flowly":
        fl_secret = (await get_setting("wh_key_flowly", "")).strip()
        fl_sig = request.headers.get("X-Flowly-Signature", "").strip()
        if fl_secret and fl_sig:
            clean_sig = fl_sig[7:].strip().lower() if fl_sig.lower().startswith("sha256=") else fl_sig.lower()
            calc = hmac.new(fl_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
            return hmac.compare_digest(calc, clean_sig)
        if fl_secret and not fl_sig:
            return token_ok
        return token_ok or not valid_tokens

    if service == "brizahub":
        bh_secret = (await get_setting("wh_key_brizahub", "")).strip()
        bh_sig = request.headers.get("X-Briza-Signature", "").strip()
        bh_ts = request.headers.get("X-Briza-Timestamp", "").strip()
        if bh_secret and bh_sig:
            signed_bytes = (f"{bh_ts}.".encode("utf-8") + raw_body) if bh_ts else raw_body
            calc = "sha256=" + hmac.new(bh_secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
            return hmac.compare_digest(calc, bh_sig)
        if bh_secret and not bh_sig:
            return token_ok
        return token_ok or not valid_tokens

    if service == "flyer":
        fy_secret = (await get_setting("wh_key_flyer", "")).strip()
        fy_sig = (
            request.headers.get("X-Flyer-Signature", "")
            or request.headers.get("X-Signature", "")
        ).strip()
        if fy_secret and fy_sig:
            clean_sig = fy_sig[7:].strip().lower() if fy_sig.lower().startswith("sha256=") else fy_sig.lower()
            calc = hmac.new(fy_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
            return hmac.compare_digest(calc, clean_sig)
        if token_ok:
            return True
        if not raw_body or len(raw_body) < 300:
            return True
        return not valid_tokens

    if service == "darkboost":
        db_secret = (await get_setting("wh_key_darkboost", "")).strip()
        db_sig = (
            request.headers.get("X-DarkBoost-Signature", "")
            or request.headers.get("X-Signature", "")
        ).strip()
        if db_secret and db_sig:
            clean_sig = db_sig[7:].strip().lower() if db_sig.lower().startswith("sha256=") else db_sig.lower()
            calc = hmac.new(db_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
            return hmac.compare_digest(calc, clean_sig)
        if db_secret and not db_sig:
            return token_ok
        return token_ok or not valid_tokens

    if service == "trafsly":
        # Trafsly: ключ вебхука приходит в заголовке Api-Key (или Authorization: Bearer).
        tr_secret = (await get_setting("wh_key_trafsly", "")).strip()
        if tr_secret and provided_token:
            return hmac.compare_digest(provided_token, tr_secret)
        if tr_secret and not provided_token:
            return False
        return True  # секрет не задан — не блокируем, событие только про отписки

    if service == "piarflow":
        # PiarFlow вебхуки ничем не подписывает — принимаем, идемпотентность по event_id.
        return True

    return token_ok or not valid_tokens

def _parse_raw_payload(request: web.Request, raw_body: bytes) -> dict:
    data = {}
    if raw_body:
        try:
            body = json.loads(raw_body.decode("utf-8"))
            if isinstance(body, dict):
                data.update(body)
        except Exception:
            try:
                parsed = parse_qs(raw_body.decode("utf-8", errors="ignore"))
                for k, v in parsed.items():
                    if v:
                        data[k] = v[0]
            except Exception:
                pass
    for k, v in request.query.items():
        data.setdefault(k, v)
    nested = data.get("data")
    if isinstance(nested, dict):
        merged = dict(nested)
        merged.update({k: v for k, v in data.items() if k != "data"})
        return merged
    return data

def _extract_user_id(payload: dict):
    for key in ("user_id", "tg_user_id", "chat_id", "telegram_id", "uid"):
        val = payload.get(key)
        if val is not None and str(val).strip().lstrip("-").isdigit():
            return int(str(val).strip())
    return None

def _extract_identifiers(payload: dict) -> set:
    ids = set()
    for key in ("ads_id", "task_id", "id", "offer_id", "signature", "link", "url", "sponsor_link", "offer_link"):
        val = payload.get(key)
        if val is not None and str(val).strip():
            ids.add(str(val).strip())
    for list_key in ("links", "task_ids", "offers", "sponsors"):
        arr = payload.get(list_key)
        if isinstance(arr, list):
            for item in arr:
                if isinstance(item, (str, int)):
                    ids.add(str(item).strip())
                elif isinstance(item, dict):
                    for sub_k in ("ads_id", "offer_id", "task_id", "id", "signature", "link", "url"):
                        if item.get(sub_k) is not None:
                            ids.add(str(item[sub_k]).strip())
    return ids

async def _register_webhook_event(event_id: str, service: str) -> bool:
    if not event_id:
        return True
    pool = await get_pool()
    async with pool.acquire() as db:
        inserted = await db.fetchval(
            "INSERT INTO webhook_events (event_id, service, created_at) VALUES ($1,$2,$3) "
            "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
            str(event_id), service, time.time()
        )
        return inserted is not None

async def webhook_handler(request: web.Request):
    service = request.match_info.get("service", "").lower().strip()
    if service not in SERVICES_ALL:
        return web.json_response({"ok": False, "error": "unknown_service"}, status=404)

    raw_body = await request.read()
    provided_token = _extract_webhook_token(request)

    if not await _verify_webhook_auth(service, request, raw_body, provided_token):
        await log_error(service, "webhook_auth", f"Invalid signature/token from {request.remote}")
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)

    payload = _parse_raw_payload(request, raw_body)

    # Trafsly присылает {"webhooks": [ {...} ]} — разворачиваем первый элемент
    if isinstance(payload.get("webhooks"), list) and payload["webhooks"]:
        first = payload["webhooks"][0]
        if isinstance(first, dict):
            merged = dict(payload); merged.pop("webhooks", None); merged.update(first)
            payload = merged

    challenge = payload.get("challenge") or request.query.get("challenge")
    if challenge is not None:
        if request.method == "GET":
            return web.Response(text=str(challenge), status=200)
        return web.json_response({"ok": True, "challenge": challenge})

    user_id = _extract_user_id(payload)
    if not user_id:
        return web.json_response({"ok": True, "status": "pong"})

    event_id = (
        payload.get("event_id")
        or request.headers.get("X-DarkBoost-Event-Id")
        or request.headers.get("X-Event-Id")
    )
    if not await is_service_enabled(service):
        return web.json_response({"ok": True, "ignored": "service_disabled"})

    raw_status = str(
        request.headers.get("X-DarkBoost-Event")
        or payload.get("event")
        or payload.get("status")
        or payload.get("type")
        or payload.get("action")
        or ""
    ).lower().strip()
    sub_flag = payload.get("subscribed")
    if isinstance(sub_flag, str):
        sub_flag = {"true": True, "1": True, "false": False, "0": False}.get(sub_flag.lower())

    if raw_status in PENDING_STATUSES:
        # Briza: подписался, оплата через 24ч — пользователя всё равно надо пустить,
        # поэтому перепроверяем через API, а не просто отвечаем 200.
        pending_ids = _extract_identifiers(payload)
        if pending_ids:
            asyncio.create_task(_webhook_recheck(user_id, service, list(pending_ids)))
        return web.json_response({"ok": True, "status": "pending", "action": "recheck_scheduled"})

    if (SPONSOR_AUTO_INTERVAL and service == "darkboost" and request.method == "POST"
            and raw_status == "subscription" and sub_flag is not False):
        key = (await get_setting("wh_key_darkboost", "")).strip()
        received = request.headers.get("X-DarkBoost-Signature", "").strip().lower()
        signed = "sha256=" + hmac.new(key.encode(), raw_body, hashlib.sha256).hexdigest()
        # Use only authenticated body fields; request.query is not covered by HMAC.
        try:
            event = json.loads(raw_body)
        except (ValueError, UnicodeError):
            event = {}
        if (key and hmac.compare_digest(signed, received) and isinstance(event, dict)
                and event.get("event") == "subscription" and event.get("user_id") == user_id
                and not event.get("test") and not event.get("sandbox")):
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute("""
                    UPDATE sponsor_panels p SET next_check=LEAST(next_check,$2)
                    WHERE p.user_id=$1 AND p.expires_at>$2 AND EXISTS (
                        SELECT 1 FROM sponsor_tasks t WHERE t.user_id=p.user_id
                          AND t.service='darkboost' AND t.status='pending' AND t.link=ANY(p.links)
                          AND (
                              t.assignment_id=$3
                              OR ($4 <> '' AND t.provider_pool=$4)
                          )
                    )
                """, user_id, time.time(), str(event.get("offer_id", "")), str(event.get("session_id", "") or ""))
            return web.json_response({"ok": True, "action": "verification_scheduled"})

    # DarkBoost: событие reward — деньги реально зачислены (док: reward_rub = итог начисления,
    # reward_id уникален). Сами баланс не трогаем, но фиксируем цену и снимаем причину «не оплачено».
    if service == "darkboost" and raw_status == "reward" and request.method == "POST":
        key = (await get_setting("wh_key_darkboost", "")).strip()
        received = request.headers.get("X-DarkBoost-Signature", "").strip().lower()
        signed = "sha256=" + hmac.new(key.encode(), raw_body, hashlib.sha256).hexdigest()
        try:
            event = json.loads(raw_body)
        except (ValueError, UnicodeError):
            event = {}
        if (key and isinstance(event, dict) and hmac.compare_digest(signed, received)
                and not event.get("test") and not event.get("sandbox")
                and str(event.get("user_id") or "") == str(user_id)):
            if event_id and not await _register_webhook_event(str(event_id), service):
                return web.json_response({"ok": True, "duplicate": True})
            rub = event.get("reward_rub") or event.get("credited_rub")
            sid = str(event.get("session_id") or "")
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch(
                    """SELECT id FROM sponsor_tasks
                       WHERE user_id=$1 AND service='darkboost' AND status IN ('pending','subscribed')
                         AND ($2 = '' OR provider_pool=$2)
                       ORDER BY id DESC LIMIT 2""",
                    user_id, sid,
                )
                # Только когда сессия однозначно указывает на одно задание — иначе не угадываем.
                if len(rows) == 1:
                    await db.execute(
                        """UPDATE sponsor_tasks SET provider_reason=NULL, provider_price=COALESCE($2, provider_price)
                           WHERE id=$1""",
                        rows[0]["id"], float(rub) if rub not in (None, "") else None,
                    )
            return web.json_response({"ok": True, "action": "reward_recorded"})

    if event_id and not await _register_webhook_event(str(event_id), service):
        return web.json_response({"ok": True, "duplicate": True})

    identifiers = _extract_identifiers(payload)

    if raw_status in UNSUB_STATUSES and sub_flag is not False:
        # Отписка пришла раньше, чем мы успели начислить: закрываем задание, чтобы оно не висело.
        if identifiers:
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute(
                    """UPDATE sponsor_tasks SET status='unsubscribed'
                       WHERE user_id=$1 AND service=$2 AND status='pending'
                         AND (assignment_id = ANY($3::text[]) OR signature = ANY($3::text[]) OR link = ANY($3::text[]))""",
                    user_id, service, list(identifiers)
                )
        return web.json_response({"ok": True, "action": "unsubscribed_before_credit"})

    if raw_status in SUB_STATUSES and sub_flag is not False:
        # Сервис говорит «подписался» — не начисляем сами, но сразу перепроверяем задание.
        # Это решает главную жалобу «подписался, а не засчиталось».
        if identifiers:
            pool = await get_pool()
            async with pool.acquire() as db:
                await db.execute("""
                    UPDATE sponsor_panels p SET next_check=LEAST(next_check,$2)
                    WHERE p.user_id=$1 AND p.expires_at>$2 AND EXISTS (
                        SELECT 1 FROM sponsor_tasks t WHERE t.user_id=p.user_id
                          AND t.service=$3 AND t.status='pending'
                          AND (t.assignment_id = ANY($4::text[]) OR t.signature = ANY($4::text[])
                               OR t.link = ANY($4::text[]))
                    )
                """, user_id, time.time(), service, list(identifiers))
            asyncio.create_task(_webhook_recheck(user_id, service, list(identifiers)))
            return web.json_response({"ok": True, "action": "recheck_scheduled"})
        return web.json_response({"ok": True, "ignored": "no_identifiers"})

    if raw_status in UNSUB_STATUSES or sub_flag is False:
        if not identifiers:
            return web.json_response({"ok": True, "ignored": "missing_assignment"})
        deducted_total = 0.0
        revoked_count = 0
        unsub_links = []
        async with get_user_lock(user_id):
            pool = await get_pool()
            async with pool.acquire() as db, db.transaction():
                await db.fetchval("SELECT user_id FROM users WHERE user_id=$1 FOR UPDATE", user_id)
                rows = await db.fetch(
                    """UPDATE sponsor_tasks SET status='unsubscribed'
                       WHERE user_id=$1 AND service=$2 AND status='subscribed'
                         AND (assignment_id = ANY($3::text[]) OR signature = ANY($3::text[]) OR link = ANY($3::text[]))
                       RETURNING reward, link""",
                    user_id, service, list(identifiers)
                )
                for r in rows:
                    revoked_count += 1
                    deducted_total += float(r["reward"] or 0)
                    if r.get("link"):
                        unsub_links.append(str(r["link"]))
                if deducted_total > 0:
                    await db.execute(
                        "UPDATE users SET balance = GREATEST(0, balance - $1) WHERE user_id=$2",
                        deducted_total, user_id
                    )

        if not unsub_links and payload.get("link"):
            unsub_links.append(str(payload.get("link")))

        deduct_note = f"\n💸 Списано с баланса: <b>-{fmt_money(deducted_total)} монет</b>" if deducted_total > 0 else ""
        await notify_admin(
            f"⚠️ <b>Отписка (вебхук {escape_html(service)})</b>\n"
            f"👤 {await get_user_display(user_id)}\n"
            f"📦 Отменено заданий: <b>{revoked_count}</b>{deduct_note}"
        )

        try:
            u_row = await get_user(user_id)
            cur_bal = u_row["balance"] if u_row else 0
            links_block = ""
            if unsub_links:
                links_block = "\n" + "\n".join(f"🔗 {escape_html(lnk)}" for lnk in unsub_links[:5])
            user_deduct_note = (
                f"\n\n💸 Списано с баланса: <b>-{fmt_money(deducted_total)} монет</b>"
                if deducted_total > 0 else ""
            )
            await bot.send_message(
                user_id,
                f"😈 <b>Шалунишка, ты отписался от спонсоров!</b>{links_block}"
                f"{user_deduct_note}\n"
                f"💎 Текущий баланс: <b>{fmt_money(cur_bal)} монет</b>",
                reply_markup=get_menu(user_id),
                disable_web_page_preview=True,
            )
        except Exception:
            pass

        return web.json_response({"ok": True, "action": "unsubscribed", "deducted": deducted_total})

    if raw_status in SUB_STATUSES or sub_flag is True or not raw_status:
        return web.json_response({"ok": True, "ignored": "auto_credit_disabled"})

    return web.json_response({"ok": True, "ignored": raw_status})

# ========== WEB + MAIN ==========
async def health(_):
    return web.Response(text="ok")

async def start_web():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_post("/webhook/{service}", webhook_handler)
    app.router.add_get("/webhook/{service}", webhook_handler)
    app.router.add_post("/webhook/{service}/{secret}", webhook_handler)
    app.router.add_get("/webhook/{service}/{secret}", webhook_handler)
    app.router.add_post("/webhook/webhook/{service}", webhook_handler)
    app.router.add_get("/webhook/webhook/{service}", webhook_handler)
    app.router.add_post("/webhook/webhook/{service}/{secret}", webhook_handler)
    app.router.add_get("/webhook/webhook/{service}/{secret}", webhook_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    logging.info(f"Web on :{PORT}")

async def _webhook_recheck(user_id: int, service: str, identifiers: list[str]):
    """Вебхук говорит «подписался» — сами не начисляем, но проверяем по API."""
    await asyncio.sleep(3)  # биржа засчитывает не мгновенно
    try:
        pool = await get_pool()
        async with pool.acquire() as db:
            links = [r["link"] for r in await db.fetch(
                """SELECT DISTINCT link FROM sponsor_tasks
                   WHERE user_id=$1 AND service=$2 AND status='pending'
                     AND (assignment_id = ANY($3::text[]) OR signature = ANY($3::text[])
                          OR link = ANY($3::text[]))""",
                user_id, service, identifiers)]
        if not links:
            return
        async with get_user_lock(user_id):
            await check_all(user_id, links, f"вебхук {service}")
    except Exception:
        logging.exception("webhook recheck failed")

async def on_shutdown(*args, **kwargs):
    global _http
    if _http and not _http.closed:
        await _http.close()

async def main():
    await init_db()
    await start_web()
    asyncio.create_task(autocheck_worker())
    if SPONSOR_AUTO_INTERVAL:
        asyncio.create_task(sponsor_panel_worker())
    asyncio.create_task(lazy_worker())
    dp.shutdown.register(on_shutdown)
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
