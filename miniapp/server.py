"""Маршруты мини-приложения: страница и JSON-лента видео.

Браузер пользователя ходит только сюда, а YouTube/VK/RuTube опрашивает
сервер. Это важно там, где разрешены лишь белые списки адресов:
мини-приложению не нужен прямой доступ к видеохостингам.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import httpx
from aiohttp import web

from downloader import DownloadError, MediaInfo, YtDlp

# С каких хостов нам разрешено тянуть превью для страницы.
THUMB_HOSTS = ("i.ytimg.com", "img.youtube.com")
# Одновременных запросов за превью: браузер держит мало соединений,
# а каждый кадр весит ~200 КБ.
THUMB_CONCURRENCY = 6
THUMB_CACHE_SIZE = 256

log = logging.getLogger("miniapp")

HERE = Path(__file__).parent
FEED_LIMIT = 24


def _item(info: MediaInfo) -> dict[str, Any]:
    """Одна карточка ленты в том виде, который ждёт страница."""
    return {
        "id": info.video_id or "",
        "url": info.url,
        "title": info.title,
        "channel": info.uploader,
        "duration": info.duration,
        "views": info.view_count,
        "thumb": info.thumbnail or "",
        "source": info.source,
        "heights": info.heights[:4],
    }


def add_routes(app: web.Application, ytdlp: YtDlp) -> None:
    """Добавляет маршруты мини-аппа в уже существующее приложение.

    Так один процесс может и принимать вебхуки MAX, и отдавать страницу.
    """
    thumbs: dict[str, tuple[bytes, str]] = {}
    client = httpx.AsyncClient(timeout=25, follow_redirects=True)
    slots = asyncio.Semaphore(THUMB_CONCURRENCY)

    async def index(_: web.Request) -> web.StreamResponse:
        return web.FileResponse(HERE / "index.html")

    async def feed(request: web.Request) -> web.Response:
        """Лента: ?q=поиск или ?id=<video_id> для похожих."""
        query = (request.query.get("q") or "").strip()
        video_id = (request.query.get("id") or "").strip()
        try:
            if query:
                items = await ytdlp.search(query, limit=FEED_LIMIT)
            elif video_id:
                items = await ytdlp.recommendations(video_id, limit=FEED_LIMIT)
            else:
                items = await ytdlp.search("музыка", limit=FEED_LIMIT)
        except DownloadError as exc:
            log.info("Лента не получена: %s", exc.user_message)
            return web.json_response(
                {"ok": False, "error": exc.user_message, "items": []}, status=502,
            )
        return web.json_response(
            {"ok": True, "items": [_item(item) for item in items]},
        )

    async def card(request: web.Request) -> web.Response:
        """Метаданные одного ролика по ссылке."""
        url = (request.query.get("url") or "").strip()
        if not url:
            return web.json_response({"ok": False, "error": "нет url"}, status=400)
        try:
            info = await ytdlp.probe(url)
        except DownloadError as exc:
            return web.json_response({"ok": False, "error": exc.user_message}, status=502)
        return web.json_response({"ok": True, "item": _item(info)})

    async def thumb(request: web.Request) -> web.Response:
        """Превью через наш сервер: у пользователя нет прямого доступа к ytimg."""
        url = (request.query.get("u") or "").strip()
        parts = url.split("/")
        if len(parts) < 4 or not url.startswith("https://") or parts[2] not in THUMB_HOSTS:
            return web.json_response({"ok": False, "error": "недопустимый адрес"}, status=400)
        cached = thumbs.get(url)
        if cached is not None:
            payload, ctype = cached
            return web.Response(
                body=payload,
                content_type=ctype,
                headers={"Cache-Control": "public, max-age=86400"},
            )
        try:
            async with slots:
                response = await client.get(url)
        except httpx.HTTPError as exc:
            log.info("Превью не получено: %s", exc)
            return web.json_response({"ok": False, "error": "нет связи"}, status=502)
        if response.status_code >= 400:
            return web.json_response({"ok": False, "error": "нет превью"}, status=404)
        ctype = response.headers.get("content-type", "image/jpeg")
        if len(thumbs) >= THUMB_CACHE_SIZE:
            thumbs.pop(next(iter(thumbs)))
        thumbs[url] = (response.content, ctype)
        return web.Response(
            body=response.content,
            content_type=ctype,
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def on_cleanup(_: web.Application) -> None:
        await client.aclose()

    app.router.add_get("/", index)
    app.router.add_get("/api/feed", feed)
    app.router.add_get("/api/card", card)
    app.router.add_get("/api/thumb", thumb)
    app.on_cleanup.append(on_cleanup)


def build_app(ytdlp: YtDlp) -> web.Application:
    """Отдельное приложение только с мини-аппом (для локального запуска)."""
    app = web.Application()
    add_routes(app, ytdlp)

    async def health(_: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    app.router.add_get("/healthz", health)
    return app
