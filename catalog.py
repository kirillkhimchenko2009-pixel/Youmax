"""Каталог YouTube для бота: тренды, категории, каналы, плейлисты — с кэшем.

Каждый вызов yt-dlp стоит секунды CPU и сетевых обращений, а Render Free даёт
0.1 CPU. Поэтому ответы кэшируются на несколько минут: пока кэш жив, десять
пользователей, открывших тренды, получают их мгновенно из одного запроса.

Сами запросы выполняет downloader.YtDlp (с его перебором маршрутов) —
catalog.py только знает адреса и хранит ответы.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from downloader import DownloadError, MediaInfo, YtDlp

log = logging.getLogger("catalog")

# Категории «Трендов»: показываются кнопками, каждая — поисковый запрос,
# потому что настоящий feed/trending с серверных IP часто закрыт.
CATEGORY_TITLES: dict[str, str] = {
    "all": "🔥 Тренды",
    "music": "🎵 Музыка",
    "games": "🎮 Игры",
    "news": "📰 Новости",
    "movies": "🎬 Фильмы",
    "tech": "💻 Технологии",
}
CATEGORY_QUERIES: dict[str, str] = {
    "all": "популярное",
    "music": "новинки музыки",
    "games": "обзор игры",
    "news": "главные новости",
    "movies": "трейлер фильма",
    "tech": "обзор гаджета",
}


@dataclass
class CacheEntry:
    value: Any
    expires: float
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class Catalog:
    """Кэширующий слой над YtDlp для лент и тяжёлых запросов."""

    def __init__(self, ytdlp: YtDlp, *, ttl_seconds: float = 600.0) -> None:
        self._ytdlp = ytdlp
        self._ttl = ttl_seconds
        # Семафор каталога: yt-dlp прожорлив, больше трёх параллельных
        # разборов на бесплатном хостинге не выдержать.
        self._semaphore: asyncio.Semaphore = asyncio.Semaphore(3)
        self._cache: dict[str, CacheEntry] = {}

    async def _cached(self, key: str, fetch: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._cache.get(key)
        if entry and entry.expires > time.monotonic():
            return entry.value
        if entry is None:
            entry = CacheEntry(value=None, expires=0.0)
            self._cache[key] = entry
        async with entry.lock:
            # Пока ждали замка, кто-то другой мог уже наполнить кэш.
            if entry.expires > time.monotonic():
                return entry.value
            async with self._semaphore:
                value = await fetch()
            entry.value = value
            entry.expires = time.monotonic() + self._ttl
            return value

    # --- ленты ---------------------------------------------------------------

    async def trending(self, category: str = "all", limit: int = 10,
                       page: int = 1) -> list[MediaInfo]:
        """Тренды или категория. Источник — ytsearch: стабильнее feed/trending."""
        query = CATEGORY_QUERIES.get(category) or CATEGORY_QUERIES["all"]
        title = CATEGORY_TITLES.get(category) or CATEGORY_TITLES["all"]

        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.search(query, limit=limit, page=page)

        try:
            return await self._cached(f"trend|{category}|{limit}|{page}", fetch)
        except DownloadError:
            # Кэш с протухшим временем лучше пустой ленты: данные живы 10 минут.
            stale = self._cache.get(f"trend|{category}|{limit}|{page}")
            if stale and stale.value:
                stale.expires = time.monotonic() + self._ttl
                return stale.value
            return []

    async def channel(self, channel: str, limit: int = 10, page: int = 1) -> list[MediaInfo]:
        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.channel(channel, limit, page=page)

        try:
            return await self._cached(f"channel|{channel}|{limit}|{page}", fetch)
        except DownloadError:
            return []

    async def playlist(self, playlist_url: str, limit: int = 20,
                       page: int = 1) -> list[MediaInfo]:
        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.list_url(playlist_url, limit, page=page)

        try:
            return await self._cached(f"playlist|{playlist_url}|{limit}|{page}", fetch)
        except DownloadError:
            return []

    async def shorts(self, channel: str, limit: int = 10, page: int = 1) -> list[MediaInfo]:
        """Shorts канала или общий поток вертикальных роликов."""
        if channel:
            base = f"https://www.youtube.com/{channel if channel.startswith('@') else 'channel/' + channel}/shorts"
        else:
            base = "https://www.youtube.com/feed/shorts"
        extra = ["--extractor-args", "youtubetab:tab=shorts"]

        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.list_url(base, limit, page=page, extra=extra)

        try:
            return await self._cached(f"shorts|{channel}|{limit}|{page}", fetch)
        except DownloadError:
            return []

    async def comments(self, video_url: str, limit: int = 8) -> list[dict[str, str]]:
        """Комментарии без кэша? Нет: они тяжёлые, кэшируем отдельно."""

        def fetch() -> Awaitable[list[dict[str, str]]]:
            return self._ytdlp.comments(video_url, limit)

        return await self._cached(f"comments|{video_url}|{limit}", fetch)

    def invalidate(self) -> None:
        """«Очистить кэш» из настроек — и любые будущие ручные сбросы."""
        self._cache.clear()
