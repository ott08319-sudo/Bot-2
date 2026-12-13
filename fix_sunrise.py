#!/usr/bin/env python3
"""Накладывает исправление Sunrise на присланную версию main (22).py.
Запуск: python fix_sunrise.py "main (22).py"
Создаёт main_sunrise_fixed.py, оригинал не меняет. Только стандартная библиотека.
"""

import ast
import sys
from pathlib import Path


SUNRISE = '''# ========== API: SUNRISE ==========
SUNRISE_START_TASK = "-4000000000000"


class SunriseError(Exception):
    pass


def sunrise_profile(user, limit):
    payload = {
        "user_id": user.id, "language_code": user.language_code or "ru",
        "is_premium": bool(user.is_premium), "mode": "list", "limit": limit,
    }
    if user.first_name:
        payload["first_name"] = user.first_name
    if user.username:
        payload["username"] = user.username
    return payload


async def sunrise_request(path, payload):
    session = await http()
    async with session.post(
        f"{SUNRISE_BASE}/{path}", json=payload,
        headers={"X-API-Key": SUNRISE_API_KEY}, allow_redirects=False,
        timeout=aiohttp.ClientTimeout(total=max(90.0, SUNRISE_TIMEOUT)),
    ) as response:
        if response.status != 200:
            raise SunriseError(f"/{path}: HTTP {response.status}")
        result = await response.json(content_type=None)
    if not isinstance(result, dict):
        raise SunriseError(f"/{path}: ожидался JSON-объект")
    allowed = ("tasks", "no_tasks") if path == "tasks" else ("pending", "completed", "no_tasks")
    status = result.get("status")
    if status not in allowed:
        code = result.get("error") or status
        hint = ": bad_api_key" if code == "bad_api_key" else ""
        raise SunriseError(f"/{path}: неожиданный статус{hint}")
    if status in ("tasks", "pending"):
        tasks = result.get("tasks")
        if not isinstance(tasks, list) or not tasks:
            raise SunriseError(f"/{path}: отсутствует непустой список tasks")
    elif status == "completed" and result.get("next") is not None:
        tasks = [result["next"]]
    else:
        tasks = []
    out = []
    for task in tasks:
        if not isinstance(task, dict) or type(task.get("id")) is not int:
            raise SunriseError(f"/{path}: некорректный ID задания")
        url = task.get("url")
        parsed = urlsplit(url) if isinstance(url, str) else None
        if not parsed or parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise SunriseError(f"/{path}: некорректная ссылка задания")
        price = finite_sunrise_price(task.get("reward_rub"))
        out.append({"id": str(task["id"]), "link": url, "price": price,
                    "title": str(task.get("title") or "Задание Sunrise")[:60]})
    return out


def finite_sunrise_price(value):
    try:
        price = float(value)
        return price if math.isfinite(price) and price >= 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


async def get_sunrise(user):
    # Интерфейс сохранён для админской проверки цен; она не синхронизирует БД.
    if not SUNRISE_API_KEY:
        return []
    limit = max(1, min(await get_max_sponsors(), 10))
    try:
        return await sunrise_request("tasks", sunrise_profile(user, limit))
    except (SunriseError, aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        await log_error("sunrise", "fetch", str(exc) if isinstance(exc, SunriseError) else type(exc).__name__)
        return None


async def sync_sunrise(user_id, tasks, *, profile=None, panel=None):
    """Сохраняет актуальную выдачу, но не выдаёт награды по списочному API."""
    reward = await get_reward()
    limit = max(1, min(await get_max_sponsors(), MAX_MAX_SPONSORS))
    pool = await get_pool()
    async with pool.acquire() as db, db.transaction():
        await db.fetchval("SELECT user_id FROM users WHERE user_id=$1 FOR UPDATE", user_id)
        if profile is not None:
            await db.execute("UPDATE users SET sunrise_profile=$2::jsonb WHERE user_id=$1",
                             user_id, json.dumps(profile))
        ids = [t["id"] for t in tasks]
        await db.execute("""
            UPDATE sponsor_tasks SET status='sunrise_closed'
            WHERE user_id=$1 AND service='sunrise' AND status='pending'
              AND NOT (assignment_id=ANY($2::text[]))
        """, user_id, ids)
        for task in tasks:
            # Не превращаем доллары из reward в рубли. Служебный запуск не оплачиваем.
            coins = 0 if task["id"] == SUNRISE_START_TASK else reward
            await db.execute("""
                INSERT INTO sponsor_tasks (
                    user_id, service, assignment_id, link, reward, task_type, created_at,
                    provider_price, normalized_price
                ) SELECT $1, 'sunrise', $2, $3, $4, $5, $6, $7, $7
                WHERE NOT EXISTS (SELECT 1 FROM sponsor_tasks
                    WHERE user_id=$1 AND link=$3 AND status IN ('subscribed','unsubscribed','expired'))
                ON CONFLICT (user_id, service, assignment_id) DO UPDATE SET
                    status='pending', link=EXCLUDED.link, task_type=EXCLUDED.task_type,
                    created_at=EXCLUDED.created_at, provider_price=EXCLUDED.provider_price,
                    normalized_price=EXCLUDED.normalized_price, provider_reason=NULL
                WHERE sponsor_tasks.status IN ('pending','sunrise_closed')
            """, user_id, task["id"], task["link"], coins, task["title"], time.time(), task["price"])
        if panel is not None:
            old_links = list(panel["links"])
            active = await db.fetch("""
                SELECT t.link, t.service FROM sponsor_tasks t
                WHERE t.user_id=$1 AND t.status='pending'
                  AND (t.link=ANY($2::text[]) OR (t.service='sunrise' AND t.assignment_id=ANY($3::text[])))
                  AND NOT EXISTS (SELECT 1 FROM sponsor_tasks h WHERE h.user_id=t.user_id
                    AND h.link=t.link AND h.status IN ('subscribed','unsubscribed','expired'))
            """, user_id, old_links, ids)
            live = {r["link"] for r in active}
            sun_live = {r["link"] for r in active if r["service"] == "sunrise"}
            left = [url for url in old_links if url in live]
            added = [t["link"] for t in tasks if t["link"] in sun_live and t["link"] not in left]
            new_links = list(dict.fromkeys(added))[:max(0, limit - len(left))]
            # Завершённые ссылки сохраняем для счётчика панели; неподтверждённые
            # старые ссылки фильтруются при отрисовке.
            if new_links:
                await db.execute("""
                    UPDATE sponsor_panels SET links=$3 WHERE user_id=$1 AND message_id=$2
                """, user_id, panel["message_id"], old_links + [url for url in new_links if url not in old_links])
            # shown_at для новых кнопок будет записан только после правки Telegram.


async def mark_sunrise_shown(user_id, links):
    if links:
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute("""
                UPDATE sponsor_tasks SET sunrise_shown_at=COALESCE(sunrise_shown_at,$3)
                WHERE user_id=$1 AND service='sunrise' AND status='pending' AND link=ANY($2::text[])
            """, user_id, links, time.time())


async def check_sunrise(user_id, rows):
    if not SUNRISE_API_KEY or not rows:
        return []
    pool = await get_pool()
    async with pool.acquire() as db:
        raw = await db.fetchval("SELECT sunrise_profile FROM users WHERE user_id=$1", user_id)
    if not raw:
        # Старые панели не содержат профиль выдачи: не подставляем выдуманный Premium.
        return []
    profile = json.loads(raw)
    try:
        tasks = await sunrise_request("check", profile)
    except (SunriseError, aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        await log_error("sunrise", "check", str(exc) if isinstance(exc, SunriseError) else type(exc).__name__)
        return []
    panel = await load_sponsor_panel(user_id)
    await sync_sunrise(user_id, tasks, panel=panel)
    # completed/pending/no_tasks и счётчик paid не атрибутируют деньги к ID.
    # Реальное начисление — только по подписанному subscribed-событию ниже.
    return []

'''


HOOK = '''async def sunrise_webhook_event(raw_body):
    # Для Sunrise читаем только подписанный JSON. Query string не часть HMAC.
    try:
        data = json.loads(raw_body)
    except (ValueError, UnicodeError):
        return web.json_response({"ok": False}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False}, status=400)
    event = data.get("event")
    uid = data.get("user_id")
    if event == "ping":
        return web.json_response({"ok": True, "status": "pong"})
    if event not in ("subscribed", "unsubscribed") or type(uid) is not int or uid <= 0:
        return web.json_response({"ok": True, "ignored": "unsupported_event"})
    if event == "subscribed" and not any(
        (finite_sunrise_price(data.get(key)) or 0) > 0 for key in ("reward", "reward_rub")
    ):
        return web.json_response({"ok": True, "ignored": "no_positive_reward"})
    ids = _extract_identifiers({k: data[k] for k in ("task_id", "offer_id", "id", "link", "url", "offer_link") if k in data})
    ids.discard(SUNRISE_START_TASK)
    if not ids:
        return web.json_response({"ok": True, "ignored": "no_task_identifier"})
    pool = await get_pool()
    credited = None
    async with get_user_lock(uid):
        async with pool.acquire() as db, db.transaction():
            allowed = await db.fetchval("SELECT NOT blocked FROM users WHERE user_id=$1 FOR UPDATE", uid)
            match = await db.fetch("""
                SELECT id, link, assignment_id, task_type, reward, status FROM sponsor_tasks
                WHERE user_id=$1 AND service='sunrise' AND sunrise_shown_at IS NOT NULL
                  AND assignment_id <> $3 AND (assignment_id=ANY($2::text[]) OR link=ANY($2::text[]))
                LIMIT 2
            """, uid, list(ids), SUNRISE_START_TASK)
            if len(match) != 1:
                logging.info("Sunrise webhook: event=%s user=%s matched=%d", event, uid, len(match))
                return web.json_response({"ok": True, "ignored": "no_unique_shown_task"})
            task = match[0]
            if event == "subscribed" and allowed is True and task["status"] in ("pending", "sunrise_closed"):
                duplicate = await db.fetchval("""
                    SELECT 1 FROM sponsor_tasks WHERE user_id=$1 AND link=$2
                    AND status IN ('subscribed','unsubscribed','expired')
                """, uid, task["link"])
                if not duplicate:
                    await db.execute("UPDATE sponsor_tasks SET status='subscribed', confirmed_at=$2 WHERE id=$1",
                                     task["id"], time.time())
                    coins = float(task["reward"] or 0)
                    await db.execute("UPDATE users SET balance=COALESCE(balance,0)+$2 WHERE user_id=$1", uid, coins)
                    credited = ("sunrise", task["assignment_id"], coins, task["link"], task["task_type"])
            elif event == "unsubscribed" and task["status"] in ("pending", "subscribed", "sunrise_closed"):
                await db.execute("UPDATE sponsor_tasks SET status='unsubscribed', confirmed_at=$2 WHERE id=$1",
                                 task["id"], time.time())
                if task["status"] == "subscribed":
                    await db.execute("UPDATE users SET balance=GREATEST(0,COALESCE(balance,0)-$2) WHERE user_id=$1",
                                     uid, float(task["reward"] or 0))
    # Ответ не ждёт запросов к Telegram. Повтор вебхука не меняет баланс повторно.
    asyncio.create_task(sunrise_after_event(uid, credited))
    return web.json_response({"ok": True})


async def sunrise_after_event(uid, credited):
    try:
        async with get_user_lock(uid):
            await refresh_sponsor_panel(uid)
        if credited is not None:
            await process_referral_reward(uid)
            await check_achievements(uid)
            await notify_admin_new_subs(uid, [credited], source_label="вебхук Sunrise")
    except Exception:
        logging.exception("Sunrise post-webhook hook failed")


'''


FILTER_PANEL = '''async def sponsor_panel_remaining(uid, links):
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT link FROM sponsor_tasks WHERE user_id=$1 AND link=ANY($2::text[])
            GROUP BY link HAVING bool_or(status='pending')
              AND NOT bool_or(status IN ('subscribed','unsubscribed','expired'))
        """, uid, links)
    active = {r["link"] for r in rows}
    return [url for url in links if url in active]

'''


def patch(text):
    def once(old, new):
        nonlocal text
        if text.count(old) != 1:
            raise ValueError(f"Не найден уникальный блок: {old[:100]!r}")
        text = text.replace(old, new, 1)

    def section(start, end, new):
        nonlocal text
        begin = text.index(start)
        finish = text.index(end, begin + len(start))
        text = text[:begin] + new + text[finish:]

    once('import logging\n', 'import logging\nimport math\n')
    once('from urllib.parse import parse_qs', 'from urllib.parse import parse_qs, urlsplit')
    db_anchor = '        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS provider_reason TEXT")'
    once(db_anchor, db_anchor + '\n        await db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS sunrise_profile JSONB")\n        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS sunrise_shown_at DOUBLE PRECISION")')
    section('# ========== API: SUNRISE ==========', '# ========== API: BRIZAHUB ==========', SUNRISE)
    once('async def collect_sponsors(user):', 'async def collect_sponsors(user, *, interactive=False):')
    once('''    async def _call(name, coro):
        if await is_service_enabled(name):
            return await coro
        return []
''', '''    async def _call(name, fn, arg):
        if await is_service_enabled(name):
            return await fn(arg)
        return []

    async def collect_sunrise():
        if not interactive or not SUNRISE_API_KEY or not await is_service_enabled("sunrise"):
            return False
        profile = sunrise_profile(user, max(1, min(await get_max_sponsors(), 10)))
        try:
            tasks = await sunrise_request("tasks", profile)
            await sync_sunrise(uid, tasks, profile=profile)
            return False
        except (SunriseError, aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            await log_error("sunrise", "fetch", str(exc) if isinstance(exc, SunriseError) else type(exc).__name__)
            return True
''')
    once('''        _call("piarflow", get_piarflow(uid)),
        _call("sunrise", get_sunrise(user)),
        _call("brizahub", get_brizahub(user)),''', '''        _call("piarflow", get_piarflow, uid),
        collect_sunrise(),
        _call("brizahub", get_brizahub, user),''')
    section('    if isinstance(sunrise, list):\n', '    if isinstance(brizahub, list):\n', '')
    anchor = '    await set_setting("price_coverage", await _price_coverage_text())'
    once(anchor, anchor + '\n    if isinstance(sunrise, Exception):\n        await log_error("sunrise", "sync", type(sunrise).__name__)\n    return sunrise is True or isinstance(sunrise, Exception)')
    section('async def sponsor_panel_remaining(uid, links):', 'async def refresh_sponsor_panel(uid):', FILTER_PANEL + '\n')
    once('    left = [link for link in panel["links"] if link not in finished]', '    left = await sponsor_panel_remaining(uid, panel["links"])')
    once('"🎉 <b>Все задания из списка выполнены!</b>"', '"📋 <b>В этом списке не осталось активных заданий.</b>"')
    once('async def refresh_sponsor_panel(uid):\n', '''async def sunrise_titles(uid, links):
    if not links:
        return {}
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("""
            SELECT link,task_type FROM sponsor_tasks WHERE user_id=$1 AND service='sunrise'
            AND status='pending' AND link=ANY($2::text[])
        """, uid, links)
    return {r['link']: r['task_type'] or 'Задание Sunrise' for r in rows}


async def refresh_sponsor_panel(uid):
''')
    once('def sponsors_kb(links, with_why=False):', 'def sponsors_kb(links, with_why=False, titles=None):')
    once('        kb.button(text=f"🔗 Спонсор {i}", url=link)', '        kb.button(text=(titles or {}).get(link, f"🔗 Спонсор {i}")[:60], url=link)')
    once('def sponsor_panel_view(links, done, earned, balance, reasons=None):', 'def sponsor_panel_view(links, done, earned, balance, reasons=None, titles=None):')
    once('    return text, sponsors_kb(links, bool(reasons)) if links else None', '    return text, sponsors_kb(links, bool(reasons), titles) if links else None')
    once('''    text, markup = sponsor_panel_view(left, done_count, earned, balance or 0,
                                      await pending_reasons(uid, left))
    fingerprint = hashlib.sha256(json.dumps([text, left], ensure_ascii=False).encode()).hexdigest()''', '''    titles = await sunrise_titles(uid, left)
    text, markup = sponsor_panel_view(left, done_count, earned, balance or 0,
                                      await pending_reasons(uid, left), titles)
    fingerprint = hashlib.sha256(json.dumps([text, left, titles], sort_keys=True, ensure_ascii=False).encode()).hexdigest()''')
    once('    return left, True\n', '    await mark_sunrise_shown(uid, left)\n    return left, True\n')
    once('''            if not links:
                started = time.time()
                await collect_sponsors(user)
                links = await pending_links(uid, limit=await get_max_sponsors(), since=started)
                if not links and panel:
                    links = left
            if not links:
                return False, random.choice(NO_SPONSORS_MSGS)''', '''            sunrise_failed = False
            if not links:
                started = time.time()
                sunrise_failed = await collect_sponsors(user, interactive=True)
                links = await pending_links(uid, limit=await get_max_sponsors(), since=started)
                if not links and panel:
                    links = await sponsor_panel_remaining(uid, panel["links"])
            if not links:
                if sunrise_failed:
                    return False, "Sunrise временно недоступен. Попробуйте открыть задания позже."
                return False, random.choice(NO_SPONSORS_MSGS)''')
    once('''                                              await pending_reasons(uid, links))
            sent''', '''                                              await pending_reasons(uid, links),
                                              await sunrise_titles(uid, links))
            sent''')
    once('''            if panel:
                try:
                    await bot.edit_message_reply_markup''', '''            await mark_sunrise_shown(uid, links)
            if panel:
                try:
                    await bot.edit_message_reply_markup''')
    once('''        result = await check_all(uid, left, "автопроверка" if auto else "кнопка")''', '''        await mark_sunrise_shown(uid, left)
        result = await check_all(uid, left, "автопроверка" if auto else "кнопка")''')
    once('''            SELECT t.user_id, t.link
            FROM sponsor_tasks t
            JOIN users u ON u.user_id = t.user_id AND NOT u.blocked
            WHERE t.status='pending' '' '.rstrip(), '''            SELECT t.user_id, t.link
            FROM sponsor_tasks t
            JOIN users u ON u.user_id = t.user_id AND NOT u.blocked
            WHERE t.status='pending' AND t.service<>'sunrise' '' '.rstrip())
    once('''        if task[0] in enabled and task[2] in visible:''', '''        # Агрегатная проверка Sunrise только из активной панели, не из фонового обхода.
        if task[0] == "sunrise" and source_label not in ("кнопка", "автопроверка"):
            continue
        if task[0] in enabled and task[2] in visible:''')
    once('items = await asyncio.wait_for(coro, timeout=20)', 'items = await asyncio.wait_for(coro, timeout=(max(90.0, SUNRISE_TIMEOUT) + 5 if svc == "sunrise" else 20))')
    section('    if service == "sunrise":\n        sr_secret', '    if service == "brizahub":\n        bh_secret', '''    if service == "sunrise":
        sr_secret = (await get_setting("wh_key_sunrise", "") or "").strip()
        sr_sig = request.headers.get("X-Sunrise-Signature", "")
        sr_ts = request.headers.get("X-Sunrise-Timestamp", "")
        if request.method != "POST" or not sr_secret or not sr_sig:
            return False
        if re.fullmatch(r"[0-9]{1,12}", sr_ts) is None or abs(time.time() - int(sr_ts)) > 300:
            return False
        signed = sr_ts.encode("ascii") + b"." + raw_body
        calc = "sha256=" + hmac.new(sr_secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
        return hmac.compare_digest(calc.encode("ascii"), sr_sig.encode("utf-8"))

''')
    once('async def webhook_handler(request: web.Request):', HOOK + 'async def webhook_handler(request: web.Request):')
    once('    payload = _parse_raw_payload(request, raw_body)', '    if service == "sunrise":\n        return await sunrise_webhook_event(raw_body)\n\n    payload = _parse_raw_payload(request, raw_body)')
    ast.parse(text)
    return text


def main():
    if len(sys.argv) not in (2, 3):
        raise SystemExit('Использование: python fix_sunrise.py "main (22).py" [main_sunrise_fixed.py]')
    source = Path(sys.argv[1])
    out = Path(sys.argv[2]) if len(sys.argv) == 3 else source.with_name('main_sunrise_fixed.py')
    try:
        result = patch(source.read_text(encoding='utf-8-sig'))
        with out.open('x', encoding='utf-8') as handle:
            handle.write(result)
    except (OSError, ValueError, SyntaxError) as error:
        raise SystemExit(f'Исправление не записано: {error}') from error
    print(f'Готово: {out}. Оригинал не изменён.')


if __name__ == '__main__':
    main()
