"""Сборка персональной ленты «Для вас» и «Похожих» без привязки к MAX API.

Алгоритм объяснимый и лёгкий для Render Free:
- сигналы: подписки, любимые каналы, темы, недавние запросы, история;
- вес интереса со временем затухает (полураспад 21 день), чтобы старые
  лайки не перевешивали свежие;
- кандидаты из разных источников собираются один раз (не больше 4 тяжёлых
  запросов), затем сортируются по понятному счёту: источник + близость
  канала + совпадение слов с историей/поисками + популярность + небольшая
  вариативность для обновления ленты;
- в одной ленте не больше двух роликов одного канала, скрытое и уже
  показанное (exclude) исключается;
- у каждого ролика есть причина, почему он здесь.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import re
import time
from typing import Any, Iterable

from catalog import CATEGORY_TITLES
from downloader import MediaInfo

FEED_PAGE_SIZE = 5
INTEREST_HALF_LIFE_DAYS = 21.0
MAX_SOURCE_JOBS = 4
MAX_PER_CHANNEL = 2
MAX_SEEN_ITEMS = 200

_WORD_RE = re.compile(r"[a-zA-Zа-яА-ЯёЁ0-9]{3,}")
_STOPWORDS = {
    "the", "and", "for", "with", "this", "that", "из", "или", "как", "что",
    "это", "для", "про", "над", "под", "без", "при", "все", "всё", "его",
    "она", "они", "оно", "так", "там", "тут", "уже", "ещё", "еще", "был",
    "была", "были", "будет", "очень", "самый", "самая", "самые", "новый",
    "новая", "новое", "новые", "видео", "ролик", "обзор", "часть", "серия",
}


def _tokens(text: str) -> set[str]:
    return {
        word.casefold()
        for word in _WORD_RE.findall(text or "")
        if word.casefold() not in _STOPWORDS
    }


def _decay(weight: float, ts: float, now: float) -> float:
    age_days = max(0.0, now - ts) / 86400.0
    return weight * 0.5 ** (age_days / INTEREST_HALF_LIFE_DAYS)


def _channel_key(name: str | None) -> str:
    return " ".join((name or "").split()).casefold()


def _profile(
    store: Any,
    user_id: int,
    now: float,
    liked: list[Any],
    saved: list[Any],
    history_rows: list[Any],
) -> tuple[dict[str, float], dict[str, str], dict[str, float], set[str], dict[str, float]]:
    """Вернуть профиль: каналы, их имена, категории, антиканалы и веса слов."""
    entries = (
        store.interest_entries(user_id, limit=100)
        if hasattr(store, "interest_entries")
        else [(k, v, w, now) for k, v, w in store.interests(user_id, limit=100)]
    )
    channels: dict[str, float] = {}
    channel_names: dict[str, str] = {}
    categories: dict[str, float] = {}
    negative: set[str] = set()
    for kind, value, weight, ts in entries:
        decayed = _decay(float(weight), float(ts), now)
        if kind == "channel":
            key = _channel_key(value)
            if not key:
                continue
            channel_names.setdefault(key, value)
            channels[key] = channels.get(key, 0.0) + decayed
            if decayed < -2.0:
                negative.add(key)
        elif kind == "category" and decayed > 0:
            categories[value] = categories.get(value, 0.0) + decayed

    # Лайки/сохранения/история дублируют часть сигнала, но помогают, если
    # таблица интересов ещё пуста или запись устарела.
    for rows, factor in ((liked, 1.0), (saved, 0.7)):
        for row in rows:
            raw = getattr(row, "channel", "")
            key = _channel_key(raw)
            if key and key not in negative:
                channel_names.setdefault(key, raw)
                channels[key] = channels.get(key, 0.0) + factor
    for row in history_rows[:15]:
        raw = getattr(row, "channel", "")
        key = _channel_key(raw)
        if key and key not in negative:
            channel_names.setdefault(key, raw)
            channels[key] = channels.get(key, 0.0) + 0.2

    keywords: dict[str, float] = {}

    def add_text(text: str, weight: float) -> None:
        for token in _tokens(text):
            keywords[token] = keywords.get(token, 0.0) + weight

    for query in store.recent_searches(user_id, limit=3):
        add_text(query, 1.5)
    for row in liked[:10]:
        add_text(getattr(row, "title", ""), 0.8)
    for row in saved[:8]:
        add_text(getattr(row, "title", ""), 0.5)
    for row in history_rows[:12]:
        add_text(getattr(row, "title", ""), 0.2)
    return channels, channel_names, categories, negative, keywords


def _score(
    item: MediaInfo,
    base: float,
    channels: dict[str, float],
    keywords: dict[str, float],
    variation: int,
) -> float:
    score = base
    affinity = channels.get(_channel_key(item.uploader), 0.0)
    if affinity:
        score += max(-2.5, min(3.0, affinity * 0.5))
    if keywords:
        item_tokens = _tokens(f"{item.title} {item.uploader}")
        overlap = sum(
            min(2.0, keywords.get(token, 0.0))
            for token in item_tokens
            if token in keywords
        )
        score += min(2.5, overlap)
    if item.view_count:
        try:
            score += min(0.8, math.log10(max(1, int(item.view_count))) * 0.1)
        except (TypeError, ValueError):
            pass
    # Небольшая стабильная вариативность: «Обновить» меняет порядок, но
    # одинаковые запросы без обновления дают одинаковую ленту.
    digest = hashlib.md5(
        f"{variation}:{item.video_id or item.url}".encode("utf-8", "replace")
    ).hexdigest()
    score += (int(digest[:4], 16) / 65535.0) * 0.25
    return score


def _select(
    candidates: list[tuple[float, MediaInfo, str]],
    limit: int,
    per_channel: int,
) -> list[tuple[float, MediaInfo, str]]:
    """Жадный выбор с ограничением на канал и без двух подряд одинаковых."""
    pool = sorted(
        candidates,
        key=lambda entry: (-entry[0], entry[1].video_id or entry[1].url),
    )
    selected: list[tuple[float, MediaInfo, str]] = []
    counts: dict[str, int] = {}
    last_channel = ""
    while pool and len(selected) < limit:
        index = 0
        while index < len(pool):
            item = pool[index][1]
            channel = _channel_key(item.uploader)
            if channel and counts.get(channel, 0) >= per_channel:
                index += 1
                continue
            if channel and channel == last_channel:
                has_alternative = any(
                    _channel_key(other[1].uploader) != last_channel
                    and (
                        not _channel_key(other[1].uploader)
                        or counts.get(_channel_key(other[1].uploader), 0) < per_channel
                    )
                    for other in pool[index + 1:]
                )
                if has_alternative:
                    index += 1
                    continue
            break
        if index >= len(pool):
            break
        chosen = pool.pop(index)
        selected.append(chosen)
        channel = _channel_key(chosen[1].uploader)
        if channel:
            counts[channel] = counts.get(channel, 0) + 1
            last_channel = channel
    return selected


def _choose(
    candidates: dict[str, tuple[float, MediaInfo, str]],
    limit: int,
) -> list[tuple[float, MediaInfo, str]]:
    selected = _select(list(candidates.values()), limit, MAX_PER_CHANNEL)
    if len(selected) < limit:
        selected_ids = {(item.video_id or item.url) for _, item, _ in selected}
        rest = [
            entry for key, entry in candidates.items() if key not in selected_ids
        ]
        # Если другого контента нет, лучше показать больше одного канала,
        # чем оставить ленту полупустой.
        if rest:
            selected.extend(_select(rest, limit - len(selected), limit))
    return selected


async def collect_personal(
    store: Any,
    catalog: Any,
    ytdlp: Any,
    user_id: int,
    *,
    limit: int = FEED_PAGE_SIZE,
    exclude: Iterable[str] | None = None,
    variation: int = 0,
) -> tuple[list[MediaInfo], list[str]]:
    """Собрать ленту «Для вас» из подписок, интересов и недавних запросов."""
    now = time.time()
    subs = store.subscriptions(user_id)[:2]
    searches = store.recent_searches(user_id, limit=3)
    history_rows = store.history(user_id, limit=30)
    history_ids = {row.video_id for row in history_rows if row.video_id}
    liked = store.liked(user_id, limit=10)
    saved = store.saved(user_id, limit=8)
    channels, channel_names, categories, _negative, keywords = _profile(
        store, user_id, now, liked, saved, history_rows,
    )
    hidden_rows = store.hidden(user_id, limit=500)
    hidden_videos = {value for kind, value in hidden_rows if kind == "video"}
    hidden_channels = {
        _channel_key(value) for kind, value in hidden_rows if kind == "channel"
    }
    excluded = {str(item) for item in (exclude or ()) if item}

    def blocked(item: MediaInfo) -> bool:
        if item.video_id and item.video_id in hidden_videos:
            return True
        channel = _channel_key(item.uploader)
        return bool(channel and channel in hidden_channels)

    # --- источники кандидатов (не больше MAX_SOURCE_JOBS тяжёлых запросов) --
    specs: list[tuple[Any, str, float]] = []
    channel_jobs = 0
    seen_channels: set[str] = set()

    def add_channel_job(channel: str, label: str, reason: str, base: float) -> None:
        nonlocal channel_jobs
        key = _channel_key(channel)
        if (
            not channel
            or not key
            or key in seen_channels
            or key in hidden_channels
            or channels.get(key, 0.0) <= 0
            or channel_jobs >= 2
            or len(specs) >= MAX_SOURCE_JOBS
        ):
            return
        seen_channels.add(key)
        channel_jobs += 1
        specs.append((catalog.channel(channel, limit=limit), reason.format(label=label), base))

    for channel_id, title in subs:
        add_channel_job(
            channel_id, title or channel_id,
            "Новое у вашего канала «{label}»", 4.0,
        )
    for channel, weight in sorted(
        channels.items(), key=lambda pair: pair[1], reverse=True,
    ):
        if channel_jobs >= 2 or len(specs) >= MAX_SOURCE_JOBS or weight <= 0:
            break
        display = channel_names.get(channel) or channel
        add_channel_job(
            display, display,
            "Потому что вам нравится «{label}»", 3.4 + min(1.0, max(0.0, weight) * 0.1),
        )

    if channel_jobs < 2 and history_rows and len(specs) < MAX_SOURCE_JOBS:
        row = history_rows[0]
        if row.channel:
            add_channel_job(
                row.channel, row.title or row.channel,
                "Потому что вы смотрели «{label}»", 2.2,
            )

    if categories and len(specs) < MAX_SOURCE_JOBS:
        category = max(categories.items(), key=lambda pair: pair[1])[0]
        # Категорийный запрос — один на ленту; остальные темы добираются
        # через интересы каналов/поиски, чтобы не гонять yt-dlp лишний раз.
        reason = f"Популярное по теме «{CATEGORY_TITLES.get(category, category)}»"
        specs.append((
            catalog.trending(category, limit=limit), reason,
            2.4 + min(0.8, categories[category] * 0.05),
        ))

    if searches and len(specs) < MAX_SOURCE_JOBS:
        query = searches[0]
        specs.append((
            ytdlp.search(query, limit=limit),
            f"По вашему запросу «{query}»", 2.8,
        ))

    candidates: dict[str, tuple[float, MediaInfo, str]] = {}

    def consider(
        item: MediaInfo, reason: str, base: float, *, check_history: bool,
    ) -> None:
        if not item or not item.url or blocked(item):
            return
        key = item.video_id or item.url
        if key in excluded:
            return
        if check_history and item.video_id and item.video_id in history_ids:
            return
        score = _score(item, base, channels, keywords, variation)
        previous = candidates.get(key)
        if previous is None or score > previous[0]:
            candidates[key] = (score, item, reason)

    if specs:
        outcomes = await asyncio.gather(
            *(coro for coro, _, _ in specs), return_exceptions=True,
        )
        for (_coro, reason, base), outcome in zip(specs, outcomes):
            if isinstance(outcome, BaseException) or not outcome:
                continue
            for item in outcome:
                consider(item, reason, base, check_history=True)

    # --- добор популярным, если своих источников не хватило -----------------
    selected = _choose(candidates, limit)
    if len(selected) < limit:
        try:
            filler = await catalog.trending("all", limit=limit * 2)
        except Exception:  # noqa: BLE001
            filler = []
        for item in filler:
            consider(item, "Популярное сейчас", 0.8, check_history=True)
        selected = _choose(candidates, limit)
    if len(selected) < limit:
        # Всё популярное уже просмотрено — показываем его, но не оставляем
        # пользователя с пустой лентой.
        try:
            filler = await catalog.trending("all", limit=limit * 2)
        except Exception:  # noqa: BLE001
            filler = []
        for item in filler:
            consider(item, "Популярное сейчас", 0.8, check_history=False)
        selected = _choose(candidates, limit)

    items = [item for _, item, _ in selected]
    reasons = [reason for _, _, reason in selected]
    return items, reasons


async def collect_similar(
    store: Any,
    catalog: Any,
    ytdlp: Any,
    user_id: int,
    *,
    video_id: str,
    title: str = "",
    uploader: str = "",
    limit: int = FEED_PAGE_SIZE,
) -> list[MediaInfo]:
    """«Похожие» на ролик: микс YouTube + резервный поиск, без скрытого и лишних дублей."""
    items: list[MediaInfo] = []
    try:
        if hasattr(catalog, "recommendations"):
            items = await catalog.recommendations(video_id, limit=limit * 2)
        else:
            items = await ytdlp.recommendations(video_id, limit=limit * 2)
    except Exception:  # noqa: BLE001
        items = []
    if not items and title:
        words = [
            word for word in re.findall(r"[\wа-яА-ЯёЁ-]+", title)
            if len(word) > 2 and word.casefold() not in _STOPWORDS
        ][:5]
        if words and hasattr(ytdlp, "search"):
            try:
                items = await ytdlp.search(" ".join(words), limit=limit * 2)
            except Exception:  # noqa: BLE001
                items = []

    hidden_rows = store.hidden(user_id, limit=500)
    hidden_videos = {value for kind, value in hidden_rows if kind == "video"}
    hidden_channels = {
        _channel_key(value) for kind, value in hidden_rows if kind == "channel"
    }
    history_ids = {row.video_id for row in store.history(user_id, limit=100) if row.video_id}

    def blocked(item: MediaInfo) -> bool:
        if not item or not item.url:
            return True
        if item.video_id and (item.video_id == video_id or item.video_id in hidden_videos):
            return True
        channel = _channel_key(item.uploader)
        return bool(channel and channel in hidden_channels)

    def gather(skip_history: bool) -> list[MediaInfo]:
        seen: set[str] = set()
        pool: list[tuple[float, MediaInfo]] = []
        for item in items:
            if blocked(item):
                continue
            key = item.video_id or item.url
            if key in seen:
                continue
            if skip_history and item.video_id and item.video_id in history_ids:
                continue
            seen.add(key)
            # Небольшой бонус за просмотры — популярные похожие обычно точнее.
            score = 0.0
            if item.view_count:
                try:
                    score = min(0.8, math.log10(max(1, int(item.view_count))) * 0.1)
                except (TypeError, ValueError):
                    pass
            pool.append((score, item))
        chosen = _select(
            [(score, item, "") for score, item in pool], limit, MAX_PER_CHANNEL,
        )
        return [item for _, item, _ in chosen]

    result = gather(skip_history=True)
    if len(result) < limit:
        already = {item.video_id or item.url for item in result}
        extra = [
            item for item in gather(skip_history=False)
            if (item.video_id or item.url) not in already
        ]
        result.extend(extra[: limit - len(result)])
    return result[:limit]
