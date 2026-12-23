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
    error: BaseException | None = None


class Catalog:
    """Кэширующий слой над YtDlp для лент и тяжёлых запросов."""

    def __init__(
        self, ytdlp: YtDlp, *, ttl_seconds: float = 600.0,
        fail_ttl_seconds: float = 15.0, concurrency: int = 2,
        semaphore: asyncio.Semaphore | None = None,
    ) -> None:
        self._ytdlp = ytdlp
        self._ttl = ttl_seconds
        self._fail_ttl = max(1.0, fail_ttl_seconds)
        # Семафор каталога: yt-dlp прожорлив, на бесплатном хостинге
        # одновременно запускаем не больше двух тяжёлых разборов.
        # Бот может передать общий семафор, чтобы поиск/карточки/каталог
        # вместе не запускали больше двух yt-dlp.
        self._semaphore: asyncio.Semaphore = (
            semaphore if semaphore is not None
            else asyncio.Semaphore(max(1, concurrency))
        )
        self._cache: dict[str, CacheEntry] = {}

    async def _cached(self, key: str, fetch: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._cache.get(key)
        now = time.monotonic()
        if entry and entry.expires > now:
            if entry.error is not None:
                raise entry.error
            return entry.value
        if entry is None:
            entry = CacheEntry(value=None, expires=0.0)
            self._cache[key] = entry
            # Кэш не должен расти бесконечно от чужих ссылок и запросов.
            if len(self._cache) > 500:
                for old_key, old_entry in list(self._cache.items()):
                    if old_key != key and old_entry.expires <= now:
                        self._cache.pop(old_key, None)
                while len(self._cache) > 500:
                    old_key = next(iter(self._cache))
                    if old_key == key:
                        break
                    self._cache.pop(old_key, None)
        async with entry.lock:
            # Пока ждали замка, кто-то другой мог уже наполнить кэш
            # (в том числе неудачно — тогда 15 с не дёргаем yt-dlp снова).
            now = time.monotonic()
            if entry.expires > now:
                if entry.error is not None:
                    raise entry.error
                return entry.value
            try:
                async with self._semaphore:
                    value = await fetch()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                entry.error = exc
                entry.expires = time.monotonic() + self._fail_ttl
                raise
            entry.error = None
            entry.value = value
            entry.expires = time.monotonic() + self._ttl
            return value

    # --- ленты ---------------------------------------------------------------

    async def search(self, query: str, limit: int = 6, page: int = 1) -> list[MediaInfo]:
        """Поиск по названию: один запрос на всех, кто спросил то же самое."""
        clean = " ".join(str(query).split())[:120]
        if not clean:
            return []
        key = f"search|{clean.lower()}|{limit}|{page}"

        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.search(clean, limit=limit, page=page)

        return await self._cached(key, fetch)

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
                stale.error = None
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
        """Shorts канала или общий поток коротких роликов.

        /feed/shorts yt-dlp не поддерживает (YouTube отвечает 400), поэтому
        общую ленту берём со страницы #shorts, а если она пуста — ищем по
        хештегу. Для канала работает его вкладка /shorts.
        """
        if channel:
            name = channel if channel.startswith("@") else "channel/" + channel
            base = f"https://www.youtube.com/{name}/shorts"
        else:
            base = "https://www.youtube.com/hashtag/shorts"

        async def fetch() -> list[MediaInfo]:
            try:
                items = await self._ytdlp.list_url(base, limit, page=page)
            except DownloadError:
                if channel:
                    raise
                items = []
            if not items and not channel:
                return await self._ytdlp.search("#shorts", limit=limit, page=page)
            return items

        try:
            return await self._cached(f"shorts|{channel}|{limit}|{page}", fetch)
        except DownloadError:
            return []

    async def recommendations(self, video_id: str, limit: int = 8) -> list[MediaInfo]:
        """«Похожие» с кэшем: YouTube-микс тяжёлый, а один ролик смотрят повторно."""
        if not video_id:
            return []

        def fetch() -> Awaitable[list[MediaInfo]]:
            return self._ytdlp.recommendations(video_id, limit)

        key = f"rec|{video_id}|{limit}"
        try:
            return await self._cached(key, fetch)
        except DownloadError:
            stale = self._cache.get(key)
            if stale and stale.value:
                stale.error = None
                stale.expires = time.monotonic() + self._ttl
                return stale.value
            return []

    async def comments(self, video_url: str, limit: int = 8) -> list[dict[str, str]]:
        """Комментарии без кэша? Нет: они тяжёлые, кэшируем отдельно."""

        def fetch() -> Awaitable[list[dict[str, str]]]:
            return self._ytdlp.comments(video_url, limit)

        return await self._cached(f"comments|{video_url}|{limit}", fetch)

    def invalidate(self) -> None:
        """«Очистить кэш» из настроек — и любые будущие ручные сбросы."""
        self._cache.clear()
