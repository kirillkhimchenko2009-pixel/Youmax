"""Сборка персональной ленты «Для вас» без привязки к MAX API.

Алгоритм простой и объяснимый: подписки и любимые каналы + интересующие
темы + недавние запросы, а если этого мало — популярное. У каждого ролика
есть причина, почему он здесь. Тяжёлые запросы идут через Catalog (кэш),
а результат кэширует сам бот на PERSONAL_TTL.
"""

from __future__ import annotations

import asyncio
from typing import Any

from catalog import CATEGORY_TITLES
from downloader import MediaInfo

FEED_PAGE_SIZE = 5


async def collect_personal(
    store: Any,
    catalog: Any,
    ytdlp: Any,
    user_id: int,
    *,
    limit: int = FEED_PAGE_SIZE,
) -> tuple[list[MediaInfo], list[str]]:
    """Собрать ленту «Для вас» из подписок, интересов и недавних запросов."""
    subs = store.subscriptions(user_id)[:2]
    interests = store.interests(user_id, limit=20)
    channels = [value for kind, value, _ in interests if kind == "channel"][:2]
    categories = [value for kind, value, _ in interests if kind == "category"][:2]
    searches = store.recent_searches(user_id, limit=2)
    history_rows = store.history(user_id, limit=30)
    history_ids = {row.video_id for row in history_rows if row.video_id}

    jobs: list[tuple[Any, str]] = []
    seen_channels: set[str] = set()
    for channel_id, title in subs:
        label = title or channel_id
        jobs.append((
            catalog.channel(channel_id, limit=limit),
            f"Новое у вашего канала «{label}»",
        ))
        seen_channels.add(channel_id.lower())
        if title:
            seen_channels.add(title.lower())
    for name in channels:
        if len(jobs) >= 2:
            break
        if name.lower() in seen_channels:
            continue
        jobs.append((
            catalog.channel(name, limit=limit),
            f"Потому что вам нравится «{name}»",
        ))
        seen_channels.add(name.lower())
    if len(jobs) < 3 and categories:
        category = categories[0]
        jobs.append((
            catalog.trending(category, limit=limit),
            f"Популярное по теме «{CATEGORY_TITLES.get(category, category)}»",
        ))
    if len(jobs) < 3 and searches:
        query = searches[0]
        jobs.append((
            ytdlp.search(query, limit=limit),
            f"По вашему запросу «{query}»",
        ))
    if not jobs and history_rows and history_rows[0].channel:
        row = history_rows[0]
        jobs.append((
            catalog.channel(row.channel, limit=limit),
            f"Потому что вы смотрели «{row.title or row.channel}»",
        ))

    items: list[MediaInfo] = []
    reasons: list[str] = []
    seen: set[str] = set()

    def hidden(item: MediaInfo, *, check_history: bool) -> bool:
        if item.video_id and store.is_hidden(user_id, "video", item.video_id):
            return True
        if item.uploader and store.is_hidden(user_id, "channel", item.uploader):
            return True
        if check_history and item.video_id and item.video_id in history_ids:
            return True
        return False

    if jobs:
        outcomes = await asyncio.gather(
            *(coro for coro, _ in jobs), return_exceptions=True,
        )
        for (_coro, reason), outcome in zip(jobs, outcomes):
            if isinstance(outcome, Exception) or not outcome:
                continue
            for item in outcome:
                if len(items) >= limit:
                    break
                key = item.video_id or item.url
                if key in seen or hidden(item, check_history=True):
                    continue
                seen.add(key)
                items.append(item)
                reasons.append(reason)
            if len(items) >= limit:
                break

    if len(items) < limit:
        try:
            filler = await catalog.trending("all", limit=limit)
        except Exception:  # noqa: BLE001
            filler = []
        for check_history in (True, False):
            for item in filler:
                if len(items) >= limit:
                    break
                key = item.video_id or item.url
                if key in seen or hidden(item, check_history=check_history):
                    continue
                seen.add(key)
                items.append(item)
                reasons.append("Популярное сейчас")
    return items, reasons
