"""Бот для мессенджера MAX: присылает видео из YouTube и VK прямо в чат.

Запуск:  python bot.py            # Long Polling (для разработки)
         python bot.py --webhook  # Webhook (для production)
         python bot.py --check    # проверить токен и выйти
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import html
import json
import logging
import os
import re
import shutil
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import parse_qs, unquote, urlparse

import httpx

import cookie_bundle
from downloader import (
    DownloadError,
    MediaInfo,
    TooLarge,
    YtDlp,
    detect_source,
    extract_link,
    human_size,
)
from maxapi import MaxApiError, MaxClient
from store import Store, default_db_path

from catalog import CATEGORY_TITLES, Catalog

log = logging.getLogger("maxbot")

TEXT_LIMIT = 4000
SESSION_TTL = 3 * 3600
# Сколько роликов показывать в ленте рекомендаций и в результатах поиска.
RECOMMENDATIONS = 8
SEARCH_RESULTS = 8
SESSION_LIMIT = 500
QUALITIES = (1080, 720, 480, 360, 240)
# Обложку просим у YouTube в самом крупном размере; остальные — запасные варианты.
YT_THUMB_MAX = "https://i.ytimg.com/vi/{video_id}/maxresdefault.jpg"
YT_THUMB_FALLBACKS = (
    "https://i.ytimg.com/vi/{video_id}/sddefault.jpg",
    "https://i.ytimg.com/vi/{video_id}/hqdefault.jpg",
)
# Минимальная площадь обложки (пиксели), ниже которой считаем её «маленькой».
THUMB_MIN_AREA = 640 * 480
# Фрагмент ролика: «1:30-2:00», «90-150», «0:45-1:00» — пришлют кусок видео.
FRAGMENT_RE = re.compile(
    r"^(?P<start>\d{1,2}(?::\d{1,2}){0,2})\s*[-—–]\s*(?P<end>\d{1,2}(?::\d{1,2}){0,2})$"
)
# Предел длины подписи к обложке: в MAX это текст сообщения с картинкой.
COVER_CAPTION_LIMIT = 1024
# Плашка прогресса: одно сообщение, не чаще раза в PROGRESS_INTERVAL секунд.
PROGRESS_INTERVAL = 4.0
PROGRESS_STEP = 20.0
# Версия сборки — показывается в /healthz, чтобы видеть деплой нового кода.
VERSION = "2.1.0-youmax"
# Ключевые cookies авторизованной сессии YouTube (только имена, без значений).
AUTH_COOKIE_NAMES = frozenset({
    "SID", "SSID", "HSID", "APISID", "SAPISID", "LOGIN_INFO",
    "__Secure-1PSID", "__Secure-3PSID",
    "__Secure-1PAPISID", "__Secure-3PAPISID",
    "__Secure-1PSIDTS", "__Secure-3PSIDTS",
    "SIDCC", "__Secure-1PSIDCC", "__Secure-3PSIDCC",
})

HINT_TEXT = (
    "Не вижу ссылки 🤔\n\n"
    "• пришлите <b>ссылку</b> — https://youtu.be/…, https://vk.com/video… — скачаю файлом\n"
    "• напишите <b>название</b> — найду ролики на YouTube и покажу лентой"
)

# --- дизайн-слой ------------------------------------------------------------
#
# Правила: красный — только главное действие, эмодзи-иконки постоянны,
# максимум три строки текста до кнопок, метаданные серым через точку.

WATCH_HEIGHT = 720  # качество быстрого просмотра «▶ Смотреть»
WATCH_FALLBACK = (480, 360)
FEED_PAGE_SIZE = 8
CATEGORY_ORDER = ("all", "music", "games", "news", "movies", "tech")
LIBRARY_ICONS = {"history": "🕘", "saved": "💾", "liked": "❤️"}
LIBRARY_TITLES = {
    "history": "🕘 История",
    "saved": "💾 Смотреть позже",
    "liked": "❤️ Понравившиеся",
}


# --- настройки ------------------------------------------------------------


def load_dotenv(path: str | None = None) -> None:
    """Минимальный парсер .env, чтобы не тянуть python-dotenv."""
    file = Path(path) if path else Path(__file__).with_name(".env")
    if not file.is_file():
        return
    for raw in file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('\"').strip("'"))


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name) or default)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    token: str
    max_video_mb: int = 240
    max_audio_mb: int = 250
    concurrency: int = 2
    work_dir: Path = Path("tmp")
    ytdlp: str = "yt-dlp"
    proxy: str | None = None
    # Запасные прокси через запятую: YouTube блокирует IP выборочно и со
    # временем снимает блок, поэтому бот пробует их по очереди.
    proxy_pool: tuple[str, ...] = ()
    cookies: str | None = None
    cookies_from_browser: str | None = None
    api_proxy: str | None = None
    api_ca_bundle: str | None = None
    webhook_path: str = "/webhook"
    webhook_host: str = "0.0.0.0"
    webhook_port: int = 8080

    @classmethod
    def from_env(cls) -> "Settings":
        token = _env("MAX_BOT_TOKEN")
        if not token:
            raise SystemExit("Не задан MAX_BOT_TOKEN — заполните .env (см. .env.example)")
        return cls(
            token=token,
            max_video_mb=_env_int("MAX_VIDEO_MB", 240),
            max_audio_mb=_env_int("MAX_AUDIO_MB", 250),
            concurrency=max(1, _env_int("DOWNLOAD_CONCURRENCY", 2)),
            work_dir=Path(_env("WORK_DIR", "tmp")),
            ytdlp=_env("YTDLP_BIN", "yt-dlp") or "yt-dlp",
            proxy=_env("YTDLP_PROXY"),
            proxy_pool=tuple(
                item.strip()
                for item in (_env("YTDLP_PROXY_POOL") or "").split(",")
                if item.strip()
            ),
            cookies=_env("COOKIES_FILE") or _materialize_cookies(Path(_env("WORK_DIR", "tmp") or "tmp")),
            cookies_from_browser=_env("COOKIES_FROM_BROWSER"),
            api_proxy=_env("MAX_API_PROXY"),
            api_ca_bundle=_env("MAX_API_CA_BUNDLE"),
            webhook_path=_env("WEBHOOK_PATH", "/webhook") or "/webhook",
            webhook_host=_env("WEBHOOK_HOST", "0.0.0.0") or "0.0.0.0",
            # Render (и другие хостинги) передают порт в PORT.
            webhook_port=_env_int("PORT", _env_int("WEBHOOK_PORT", 8080)),
        )


# Откуда взяты текущие cookies — для диагностики /debug/yt.
_COOKIES_SOURCE: str | None = None
COOKIES_BUNDLE = Path(__file__).with_name("cookies.enc")


def _materialize_cookies(work_dir: Path) -> str | None:
    """Cookies → файл cookies.txt в рабочей папке.

    Приоритет у защищённой сборки cookies.enc: она зашифрована ключом из
    MAX_BOT_TOKEN и содержит свежий экспорт для .youtube.com. Если сборки нет
    или расшифровать её нечем, используем прежнюю переменную COOKIES_BASE64.
    """
    global _COOKIES_SOURCE
    _COOKIES_SOURCE = None
    target = work_dir / "cookies.txt"
    token = _env("MAX_BOT_TOKEN")
    if COOKIES_BUNDLE.is_file() and token:
        try:
            decoded = cookie_bundle.decrypt_cookies(
                token, COOKIES_BUNDLE.read_text(encoding="utf-8")
            )
            if b".youtube.com" not in decoded:
                raise ValueError("в сборке нет cookies youtube.com")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(decoded)
            _COOKIES_SOURCE = "bundle"
            log.info(
                "Cookies из защищённой сборки: %s (%d байт)",
                target, len(decoded),
            )
            return str(target)
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "Не удалось расшифровать cookies.enc (%s) — беру COOKIES_BASE64",
                exc,
            )
    raw = _env("COOKIES_BASE64")
    if not raw:
        return None
    try:
        import base64

        # Render добавляет пробелы/переносы, пользователи — кавычки; паддинг
        # мог потеряться при обрезке. Всё это чиним перед декодированием.
        cleaned = raw.strip().strip('"').strip("'")
        cleaned = "".join(cleaned.split())
        cleaned += "=" * (-len(cleaned) % 4)
        decoded = base64.b64decode(cleaned, validate=True)
        if b"# Netscape HTTP Cookie File" not in decoded and b".youtube.com" not in decoded:
            log.warning("COOKIES_BASE64 не похож на cookies.txt — проверьте экспорт")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(decoded)
        _COOKIES_SOURCE = "env"
        log.info("Cookies записаны: %s (%d байт, env %d симв.)", target, len(decoded), len(cleaned))
        return str(target)
    except Exception as exc:  # noqa: BLE001
        log.error("Не удалось разобрать COOKIES_BASE64 (env %d симв.): %s", len(raw or ""), exc)
        return None


# --- форматирование -------------------------------------------------------


def human_duration(seconds: int | None) -> str:
    total = int(seconds or 0)
    if total <= 0:
        return ""
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def human_views(count: int | None) -> str:
    if not count:
        return ""
    if count >= 1_000_000_000:
        return f"{count / 1_000_000_000:.1f} млрд просмотров"
    if count >= 1_000_000:
        return f"{count / 1_000_000:.1f} млн просмотров"
    if count >= 1_000:
        return f"{count / 1_000:.0f} тыс. просмотров"
    return f"{count} просмотров"


def pick_heights(heights: Sequence[int], limit: int = 4) -> list[int]:
    suitable = sorted({int(item) for item in heights if 240 <= int(item) <= 1440}, reverse=True)
    return suitable[:limit]


def youtube_video_id(url: str) -> str | None:
    """ID ролика YouTube из любой формы ссылки: watch, youtu.be, shorts, embed, live."""
    if detect_source(url) != "youtube":
        return None
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.hostname or "").lower()
    if host.endswith("youtu.be"):
        candidate = parsed.path.strip("/").split("/")[0]
        return candidate or None
    query_id = (parse_qs(parsed.query).get("v") or [""])[0]
    if query_id:
        return query_id
    parts = [part for part in parsed.path.split("/") if part]
    # /shorts/<id>, /embed/<id>, /live/<id>, /v/<id>
    if len(parts) >= 2 and parts[0] in {"shorts", "embed", "live", "v"}:
        return parts[1]
    return None


def watch_url(session: "Session") -> str:
    """Страница просмотра для кнопки «Смотреть»: у YouTube — канонический watch?v=…"""
    info = session.info
    if info.source == "youtube":
        video_id = youtube_video_id(info.webpage_url or session.url)
        if video_id:
            return f"https://www.youtube.com/watch?v={video_id}"
    return info.webpage_url or session.url


def original_url(session: "Session") -> str:
    """«Оригинал» — ровно та ссылка, которую прислал пользователь."""
    return session.url


def cover_urls(info: MediaInfo) -> list[str]:
    """Варианты обложки от самого крупного к запасным.

    yt-dlp уже отдаёт лучший найденный вариант (thumbnail, см. pick_thumbnail),
    но у YouTube известны прямые адреса по ID ролика: maxresdefault — 1280×720
    (у части роликов 1920×1080). Если maxres у ролика нет, YouTube вернёт 404
    и бот попробует следующий вариант. Крупный вариант от yt-dlp ставим первым,
    если он больше maxresdefault.
    """
    urls: list[str] = []
    video_id = youtube_video_id(info.webpage_url or info.url)
    maxres = YT_THUMB_MAX.format(video_id=video_id) if video_id else None
    # 1280×720 — площадь maxresdefault; если yt-dlp нашёл вариант крупнее, он идёт первым.
    if info.thumbnail and info.thumbnail_area > 1280 * 720:
        urls.append(info.thumbnail)
    if maxres:
        urls.append(maxres)
    if info.thumbnail:
        urls.append(info.thumbnail)
    if video_id:
        urls.extend(template.format(video_id=video_id) for template in YT_THUMB_FALLBACKS)
    # Убираем дубликаты, сохраняя порядок.
    return list(dict.fromkeys(urls))


def cover_caption(session: "Session") -> str:
    """Короткая подпись к обложке: название и канал."""
    info = session.info
    parts = [f"<b>{html.escape(info.title)}</b>"]
    if info.uploader:
        parts.append(html.escape(info.uploader))
    return fit_lines(parts, COVER_CAPTION_LIMIT)


def cover_attachment(url: str) -> dict[str, Any]:
    """Вложение-картинка по ссылке: MAX сам скачает её по payload.url."""
    return {"type": "image", "payload": {"url": url}}


def start_text(max_mb: int) -> str:
    return (
        "<b>Youmax</b>\n"
        "YouTube в MAX: смотрите и скачивайте видео прямо в чате.\n\n"
        "…или просто напишите название видео"
    )


def hint_keyboard() -> list[list[dict[str, Any]]]:
    """Стартовый экран: 4 больших кнопки сеткой 2×2 — как на макете."""
    return [
        [
            {"type": "callback", "text": "🔥 Тренды", "payload": "trend|all"},
            {"type": "callback", "text": "🔍 Поиск", "payload": "search"},
        ],
        [
            {"type": "callback", "text": "⚡ Shorts", "payload": "shorts"},
            {"type": "callback", "text": "📚 Библиотека", "payload": "library"},
        ],
    ]


def build_card(session: "Session", limit_mb: int = 240) -> tuple[str, list[list[dict[str, Any]]]]:
    """Текст карточки и клавиатура в стиле YouTube.

    Структура: заголовок ≤ 2 строк, метаданные серым через точку, максимум
    три строки до кнопок. Красный (главное действие) — «▶ Смотреть».
    """
    info = session.info
    lines = [f"<b>{html.escape(info.title)}</b>"]
    meta = [
        html.escape(value)
        for value in (info.uploader, human_duration(info.duration), human_views(info.view_count))
        if value
    ]
    if meta:
        lines.append(" · ".join(meta))
    if info.is_live:
        lines.append("🔴 Прямой эфир")
    elif info.will_be_too_large(limit_mb):
        lines.append(f"⚠️ Длинный ролик: высоким качеством может не влезть в {limit_mb} МБ")

    heights = pick_heights(info.heights)
    rows: list[list[dict[str, Any]]] = []
    # Главное действие: быстрая 720p-версия для плеера MAX (стримит в чате).
    rows.append([
        {"type": "callback", "text": "▶ Смотреть", "payload": f"watch|{session.sid}"},
        {"type": "callback", "text": "⬇ Скачать", "payload": f"dl|{session.sid}"},
    ])
    quality_buttons = [
        {"type": "callback", "text": f"{height}p", "payload": f"dl|{session.sid}|{height}"}
        for height in heights
        if height > 720
    ]
    if quality_buttons:
        rows.append(quality_buttons[:3])
    rows.append([
        {"type": "callback", "text": "🎵 MP3", "payload": f"au|{session.sid}"},
        {"type": "callback", "text": "💬 Коммент.", "payload": f"cm|{session.sid}"},
        {"type": "callback", "text": "📺 Канал", "payload": f"chan|{session.sid}"},
    ])
    rows.append([
        {"type": "callback", "text": "✂ Фрагмент", "payload": f"cut|{session.sid}"},
        {"type": "callback", "text": "💾 Позже", "payload": f"later|{session.sid}"},
        {"type": "callback", "text": "❤", "payload": f"like|{session.sid}"},
    ])
    rows.append([
        {"type": "callback", "text": "🎬 Похожие", "payload": f"rel|{session.sid}"},
        {"type": "link", "text": "🔗 Ссылка", "url": safe_url(watch_url(session)) or session.url},
    ])
    return fit_lines(lines), rows


def build_caption(session: "Session") -> str:
    info = session.info
    meta = [value for value in (info.uploader, human_duration(info.duration)) if value]
    caption = f"<b>{html.escape(info.title)}</b>"
    if meta:
        caption += "\n" + html.escape(" · ".join(meta))
    return caption[:TEXT_LIMIT]


def _mime_for(path: "Path", audio: bool) -> str:
    """MIME по расширению: MAX принимает file с любым типом, но лучше точный."""
    if audio:
        return "audio/mpeg"
    suffix = path.suffix.lower()
    return {
        ".mp4": "video/mp4",
        ".m4v": "video/mp4",
        ".mkv": "video/x-matroska",
        ".webm": "video/webm",
        ".mov": "video/quicktime",
        ".avi": "video/x-msvideo",
    }.get(suffix, "application/octet-stream")


def _cut_html(text: str, limit: int) -> str:
    """Обрезает текст, не разрывая HTML-теги и сущности.

    Простая обрезка по символам может оставить на конце «<i>» или «&quo» —
    MAX такое не переварит. Поэтому режем по последней закрытой метке
    и отбрасываем хвост, если это незакрытая сущность.
    """
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    head = text[:limit]
    # Убираем незакрытый тег в конце (например «<a href="https://ex...»).
    head = re.sub(r"<[^<>]*$", "", head)
    # Убираем незакрытую HTML-сущность («&quot» вместо «&quot;»).
    head = re.sub(r"&[a-zA-Z#0-9]*$", "", head)
    return head


def safe_url(url: str) -> str:
    """Адрес для атрибута href: только http(s) и без символов, рвущих HTML."""
    cleaned = (url or "").strip().replace('"', "%22").replace("<", "%3C").replace(">", "%3E")
    return cleaned if cleaned.startswith(("http://", "https://")) else ""


def fit_lines(lines: Sequence[str], limit: int = TEXT_LIMIT) -> str:
    """Склеивает строки в текст не длиннее limit, не разрывая HTML-теги.

    Обрезка идёт по границам строк, поэтому теги внутри каждой строки
    остаются целыми; слишком длинная одиночная строка обрезается аккуратно,
    до последней закрытой метки.
    """
    kept: list[str] = []
    used = 0
    for line in lines:
        extra = len(line) + (1 if kept else 0)
        if used + extra > limit:
            room = limit - used - (1 if kept else 0)
            if room > 0:
                kept.append(_cut_html(line, room))
            break
        kept.append(line)
        used += extra
    return "\n".join(kept)


def resolve_target(message: Mapping[str, Any]) -> dict[str, int]:
    """Куда отвечать: chat_id для чатов и каналов, user_id для диалога."""
    recipient = message.get("recipient") or {}
    if recipient.get("chat_id") is not None:
        return {"chat_id": int(recipient["chat_id"])}
    if recipient.get("user_id") is not None:
        return {"user_id": int(recipient["user_id"])}
    sender = message.get("sender") or {}
    return {"user_id": int(sender.get("user_id") or 0)}


@dataclass
class Session:
    sid: str
    url: str
    info: MediaInfo
    created: float


# --- бот ------------------------------------------------------------------


class VideoBot:
    def __init__(self, api: MaxClient, ytdlp: YtDlp, settings: Settings) -> None:
        self._api = api
        self._ytdlp = ytdlp
        self._settings = settings
        self._sessions: dict[str, Session] = {}
        # Названия по video_id — резерв для «Похожих», когда YouTube не отдаёт микс.
        self._titles: dict[str, str] = {}
        self._ytdlp.search_fallback = self._titles.get
        self._semaphore = asyncio.Semaphore(settings.concurrency)
        self._tasks: set[asyncio.Task[Any]] = set()
        self._store = Store(default_db_path())
        self._catalog = Catalog(ytdlp)
        # Последняя открытая карточка на пользователя — чтобы фрагмент «1:30-2:00»,
        # присланный текстом, знал, о каком ролике речь.
        self._last_session: dict[int, str] = {}

    # --- события -----------------------------------------------------------

    async def handle_update(self, update: Mapping[str, Any]) -> None:
        kind = update.get("update_type")
        try:
            if kind == "message_created":
                await self._on_message(update.get("message") or {})
            elif kind == "message_callback":
                await self._on_callback(update)
            elif kind == "bot_started":
                user = update.get("user") or {}
                target = {"chat_id": update["chat_id"]} if update.get("chat_id") else {"user_id": user.get("user_id")}
                if not (target.get("chat_id") or target.get("user_id")):
                    return
                # Мини-приложение передаёт ссылку через ?start=<url> — сразу
                # показываем карточку, чтобы не заставлять вставлять её руками.
                payload = str(update.get("payload") or "").strip()
                link = extract_link(unquote(payload)) if payload else ""
                if link:
                    await self._show_card(target, link)
                else:
                    await self._send_start(target)
        except MaxApiError as exc:
            log.warning("MAX API отказал: %s", exc)
        except Exception:
            log.exception("Не удалось обработать обновление %s", kind)

    async def _on_message(self, message: Mapping[str, Any]) -> None:
        text = ((message.get("body") or {}).get("text") or "").strip()
        sender = message.get("sender") or {}
        if sender.get("is_bot") or not text:
            return
        target = resolve_target(message)
        command = text.split(maxsplit=1)[0].lower().split("@")[0]
        if command == "/id":
            await self._api.send_message(
                **target,
                text=f"🪪 Ваш id: <code>{target.get('user_id') or target.get('chat_id')}</code>",
            )
            return
        if command == "/broadcast":
            self._spawn(self._broadcast(
                int(sender.get("user_id") or 0),
                text.split(maxsplit=1)[1] if len(text.split(maxsplit=1)) > 1 else "",
            ))
            return
        # «1:30-2:00» — запрос фрагмента последнего открытого ролика.
        fragment = FRAGMENT_RE.match(text)
        if fragment:
            await self._on_fragment(target, fragment.group("start"), fragment.group("end"))
            return
        if command in {"/start", "/help"}:
            await self._send_start(target)
            return
        link = extract_link(text)
        if not link:
            # Текст без ссылки — это запрос: ищем по названию и показываем лентой.
            await self._search(target, text)
            return
        await self._show_card(target, link)

    async def _on_callback(self, update: Mapping[str, Any]) -> None:
        callback = update.get("callback") or {}
        payload = str(callback.get("payload") or "")
        message = update.get("message") or {}
        message_id = (message.get("body") or {}).get("mid")
        if message:
            target = resolve_target(message)
        else:
            target = {"user_id": int((callback.get("user") or {}).get("user_id") or 0)}
        if not target.get("chat_id") and not target.get("user_id"):
            return
        callback_id = str(callback.get("callback_id") or "")
        if callback_id:
            with contextlib.suppress(MaxApiError):
                await self._api.answer_callback(callback_id, notification="Принято")

        parts = payload.split("|")
        action = parts[0]
        sid = parts[1] if len(parts) > 1 else ""
        value = parts[2] if len(parts) > 2 else None
        if action == "search":
            await self._api.send_message(
                **target,
                text="🔍 <b>Поиск</b>\n\nНапишите название видео — покажу ленту результатов.",
                keyboard=[[{"type": "callback", "text": "⬅ Назад", "payload": "home"}]],
            )
            return
        if action == "home":
            await self._send_start(target)
            return
        if action == "help":
            await self._api.send_message(**target, text=HINT_TEXT, keyboard=hint_keyboard())
            return
        if action == "trend":
            category = sid or "all"
            self._spawn(self._send_trending(target, category, page=1))
            return
        if action == "trendpage":
            category, page = sid or "all", int(value or 1)
            self._spawn(self._send_trending(target, category, page=page))
            return
        if action == "shorts":
            self._spawn(self._send_shorts(target))
            return
        if action == "library":
            self._spawn(self._send_library(target))
            return
        user_id = target.get("user_id") or target.get("chat_id") or 0
        if action == "lib":
            self._spawn(self._send_library_list(target, user_id, sid or "history"))
            return
        if action == "clearhistory":
            self._store.clear_history(user_id)
            await self._api.send_message(**target, text="🕘 История очищена.")
            return
        session = self._sessions.get(sid)
        if session is None:
            await self._api.send_message(**target, text="Сессия устарела — пришлите ссылку ещё раз.")
            return
        video_item = {
            "video_id": session.info.video_id,
            "title": session.info.title,
            "channel": session.info.uploader,
            "url": session.url,
        }
        if action == "sub":
            channel_id = sid
            subscribed = self._store.is_subscribed(user_id, channel_id)
            if subscribed:
                self._store.unsubscribe(user_id, channel_id)
                note = "❌ Подписка отключена"
            else:
                self._store.subscribe(user_id, channel_id, value or "")
                note = "✅ Подписка включена — буду присылать новые видео"
            if callback_id:
                with contextlib.suppress(MaxApiError):
                    await self._api.answer_callback(callback_id, notification=note)
            return
        if action == "menu":
            await self._send_card(target, session)
        elif action == "rel":
            await self._send_recommendations(target, session)
        elif action == "watch":
            # Плеер MAX: 720p-версия как видеовложение — стримит прямо в чате.
            message_id = None
            self._spawn(self._run_job(target, message_id, session, height=self._pick_watch_height(session), audio=False))
        elif action == "cm":
            self._spawn(self._send_comments(target, session))
        elif action == "chan":
            self._spawn(self._send_channel(target, session))
        elif action == "later":
            if session.info.video_id:
                if self._store.in_saved(user_id, session.info.video_id):
                    self._store.remove_saved(user_id, session.info.video_id)
                    note = "💾 Убрал из «Смотреть позже»"
                else:
                    self._store.add_saved(user_id, video_item)
                    note = "💾 Сохранено в «Смотреть позже»"
                if callback_id:
                    with contextlib.suppress(MaxApiError):
                        await self._api.answer_callback(callback_id, notification=note)
            else:
                await self._api.send_message(**target, text="💾 Этот ролик нельзя сохранить.")
            return
        elif action == "like":
            if session.info.video_id:
                if self._store.in_liked(user_id, session.info.video_id):
                    self._store.remove_liked(user_id, session.info.video_id)
                    note = "❤ Убрал из «Понравившихся»"
                else:
                    self._store.add_liked(user_id, video_item)
                    note = "❤ Добавлено в «Понравившиеся»"
                if callback_id:
                    with contextlib.suppress(MaxApiError):
                        await self._api.answer_callback(callback_id, notification=note)
            else:
                await self._api.send_message(**target, text="❤ Этот ролик нельзя лайкнуть.")
            return
        elif action == "cut":
            await self._api.send_message(
                **target,
                text="✂ <b>Фрагмент</b>\n\nОтветьте на это сообщение в формате <code>от-до</code>, "
                     "например <code>1:30-2:00</code> — пришлю этот кусок видео.",
            )
            return
        elif action == "dl":
            height = int(value) if value and value.isdigit() else None
            if height is None:
                # Кнопка-цифра в ленте: сообщение ленты не редактируем,
                # прогресс и файл приходят отдельными сообщениями.
                message_id = None
            self._spawn(self._run_job(target, message_id, session, height=height, audio=False))
        elif action == "au":
            self._spawn(self._run_job(target, message_id, session, height=None, audio=True))
        else:
            log.info("Неизвестное действие кнопки: %s", payload)

    # --- карточка видео ----------------------------------------------------

    async def _show_card(self, target: dict[str, int], link: str) -> None:
        try:
            info = await asyncio.wait_for(self._ytdlp.probe(link), timeout=120)
        except asyncio.TimeoutError:
            await self._api.send_message(
                **target,
                text="Источник слишком долго отвечает. Попробуйте позже.",
                keyboard=[[{"type": "link", "text": "🔗 Открыть ссылку", "url": link}]],
            )
            return
        except DownloadError as exc:
            # Приватное, удалённое, гео-заблокированное видео и т.п.: метаданных
            # нет, но ссылку показать можно — пользователь откроет её сам.
            log.info("Не удалось получить метаданные: %s", exc.details or exc)
            await self._send_unavailable(target, link, exc.user_message)
            return
        if info.video_id and info.title:
            self._titles[info.video_id] = info.title
        session = self._new_session(link, info)
        user_id = target.get("user_id") or target.get("chat_id") or 0
        if user_id and info.video_id:
            self._store.add_history(int(user_id), {
                "video_id": info.video_id, "title": info.title,
                "channel": info.uploader, "url": watch_url(session),
            })
        await self._send_card(target, session)

    async def _send_unavailable(self, target: dict[str, int], link: str, reason: str) -> None:
        """Fallback, когда карточку собрать не из чего.

        Бот не может показать видео, которое yt-dlp не видит (приватное,
        удалённое, гео-блокировка, «подтвердите, что вы не робот»), поэтому
        честно объясняет причину и даёт ссылку, чтобы открыть ролик вручную.
        """
        text = (
            f"😔 {html.escape(reason)}\n\n"
            "Карточку с качествами показать не могу, но ссылку оставлю — "
            "откройте видео в браузере или приложении YouTube."
        )
        keyboard = [[
            {"type": "callback", "text": "⬅️ Другая ссылка", "payload": "home"},
            {"type": "callback", "text": "🔍 Поиск", "payload": "search"},
        ]]
        await self._api.send_message(**target, text=text[:TEXT_LIMIT], keyboard=keyboard)

    async def _send_card(self, target: dict[str, int], session: Session) -> None:
        """Обложка отдельным сообщением, затем карточка с кнопками.

        В MAX нет плеера и iframe, поэтому «YouTube в чате» собирается из
        стандартных вложений: картинка-обложка (payload.url) + текст карточки
        + inline_keyboard. Обложка идёт первым сообщением, чтобы карточка с
        кнопками всегда была последней и её удобно было нажимать.
        """
        await self._send_cover(target, session)
        text, keyboard = build_card(session, self._settings.max_video_mb)
        user_key = target.get("user_id") or target.get("chat_id") or 0
        if user_key:
            self._last_session[int(user_key)] = session.sid
        try:
            await self._api.send_message(**target, text=text, keyboard=keyboard)
        except MaxApiError as exc:
            log.warning("Карточка не отправилась: %s", exc)
            # Последний шанс: хотя бы ссылка, чтобы пользователь не остался без ответа.
            await self._api.send_message(
                **target,
                text=f"😔 Не удалось показать карточку. Откройте видео по ссылке: {html.escape(watch_url(session))}",
            )

    async def _send_cover(self, target: dict[str, int], session: Session) -> bool:
        """Отправить обложку максимального разрешения отдельным image-вложением.

        MAX скачивает картинку по payload.url сам. Если самый крупный вариант
        недоступен (у YouTube maxresdefault есть не для всех роликов), пробуем
        следующие; если не вышло ничего — просто не шлём обложку, карточка
        от этого не страдает.
        """
        for url in cover_urls(session.info):
            try:
                await self._api.send_message(
                    **target,
                    text=cover_caption(session),
                    attachments=[cover_attachment(url)],
                )
                return True
            except MaxApiError as exc:
                log.info("Обложка %s не принята (%s), пробую следующую", url, exc)
        return False

    # --- скачивание и отправка ---------------------------------------------

    async def _run_job(
        self,
        target: dict[str, int],
        message_id: str | None,
        session: Session,
        *,
        height: int | None,
        audio: bool,
        section: tuple[str, str] | None = None,
    ) -> None:
        label = "фрагмент" if section else ("аудио" if audio else (f"{height}p" if height else "лучшее качество"))
        work = self._settings.work_dir / uuid.uuid4().hex
        work.mkdir(parents=True, exist_ok=True)
        try:
            await self._safe_render(target, message_id, f"⏳ Скачиваю {label}…")
            async with self._semaphore:
                path = await self._fetch(
                    session, work, target, message_id, label,
                    height=height, audio=audio, section=section,
                )
            size = path.stat().st_size
            too_big = not audio and size > self._settings.max_video_mb * 1024 * 1024
            kind = "audio" if audio else ("file" if too_big else "video")
            await self._safe_render(
                target, message_id,
                f"📤 Отправляю {'файлом' if too_big else 'в MAX'} · {human_size(size)}…",
            )
            token = await self._api.upload(kind, path, _mime_for(path, audio))
            attachment = [{"type": kind, "payload": {"token": token, "name": path.name}}]
            keyboard = [[
                {"type": "callback", "text": "🔁 Другое качество", "payload": f"menu|{session.sid}"},
                {"type": "callback", "text": "🎬 Похожие", "payload": f"rel|{session.sid}"},
            ]]
            await self._send_attachment_waiting(
                target, message_id, session, attachment, keyboard,
            )
        except TooLarge as exc:
            log.info("Файл не влез: %s", exc)
            await self._safe_render(
                target, message_id,
                f"😔 Файл больше {self._settings.max_video_mb} МБ — столько MAX не принимает.\n"
                "Выберите качество ниже или откройте видео по ссылке.",
                keyboard=[[{"type": "link", "text": "🔗 Открыть", "url": session.url}]],
            )
        except DownloadError as exc:
            log.info("Ошибка скачивания: %s", exc.details or exc)
            await self._safe_render(
                target, message_id, f"❌ {html.escape(exc.user_message)}",
                keyboard=[[{"type": "link", "text": "🔗 Открыть", "url": session.url}]],
            )
        except MaxApiError as exc:
            log.warning("MAX не принял файл: %s", exc)
            await self._safe_render(
                target, message_id,
                "❌ MAX отклонил загрузку файла. Попробуйте другое качество или позже.",
                keyboard=[[{"type": "link", "text": "🔗 Открыть", "url": session.url}]],
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Неожиданная ошибка при скачивании")
            await self._safe_render(
                target, message_id, "❌ Что-то пошло не так. Попробуйте ещё раз.",
                keyboard=[[{"type": "link", "text": "🔗 Открыть", "url": session.url}]],
            )
        finally:
            shutil.rmtree(work, ignore_errors=True)

    async def _send_attachment_waiting(
        self,
        target: dict[str, int],
        message_id: str | None,
        session: Session,
        attachment: Sequence[Mapping[str, Any]],
        keyboard: Sequence[Sequence[Mapping[str, Any]]],
    ) -> None:
        """Отправить вложение, дождавшись обработки файла на стороне MAX.

        MAX кладёт загруженный файл в очередь обработки и на сообщение с ещё
        не готовым вложением отвечает 400 attachment.not.ready. Раньше это
        выглядело для пользователя как «MAX отклонил загрузку файла», хотя
        файл загружен успешно — просто не дошёл конвейер.
        """
        kind = attachment[0]["type"]
        token = attachment[0]["payload"]["token"]
        text = build_caption(session)
        try:
            await self._api.send_attachment(
                kind, token, text=text, keyboard=keyboard, **target,
            )
            if message_id:
                # Черновик с прогрессом больше не нужен — убираем подпись.
                with contextlib.suppress(MaxApiError):
                    await self._api.edit_message(message_id, text="✅ Готово")
            return
        except MaxApiError as exc:
            if exc.code != "attachment.not.ready":
                raise
            log.info("Файл так и не обработался, отправляю текст без вложения")
        await self._render(
            target, message_id,
            build_caption(session)
            + "\n\n⚠️ Файл не успел обработаться в MAX. Попробуйте качество ниже.",
            keyboard=keyboard,
        )

    async def _fetch(
        self,
        session: Session,
        work: Path,
        target: dict[str, int],
        message_id: str | None,
        label: str,
        *,
        height: int | None,
        audio: bool,
        section: tuple[str, str] | None = None,
    ) -> Path:
        max_bytes = (self._settings.max_audio_mb if audio else self._settings.max_video_mb) * 1024 * 1024
        if audio and session.info.duration and session.info.duration > 3600:
            raise DownloadError("Видео длиннее 60 минут — MAX не примет такой аудиофайл.")

        # Видео сверх лимита больше не ошибка — оно уйдёт файлом. Поэтому
        # намеренно не пересобираем в меньшем качестве: качаем то, что просили.
        attempts: list[int | None] = [height]
        if audio:
            # Аудио уходит только аудио-вложением, лимит жёсткий.
            attempts = [attempt for attempt in attempts if True]
        progress = self._progress_reporter(target, message_id, label)
        for attempt in attempts:
            self._clear(work)
            try:
                return await self._ytdlp.download(
                    session.url, work, height=attempt, max_bytes=max_bytes,
                    audio_only=audio, progress=progress, section=section,
                )
            except TooLarge as exc:
                log.info("Аудио не влезло при %sp: %s — пробую ниже", attempt, exc)
                if attempt is None:
                    raise
        raise DownloadError("Не удалось скачать видео.")

    async def _on_fragment(self, target: dict[str, int], start: str, end: str) -> None:
        """«1:30-2:00» → кусок последнего открытого ролика."""
        user_key = target.get("user_id") or target.get("chat_id") or 0
        sid = self._last_session.get(int(user_key)) or ""
        session = self._sessions.get(sid)
        if session is None:
            await self._api.send_message(
                **target,
                text="✂ Сначала откройте ролик — пришлите ссылку или найдите поиском.",
            )
            return
        self._spawn(self._run_job(
            target, None, session, height=None, audio=False, section=(start, end),
        ))

    # --- служебное ---------------------------------------------------------

    async def _broadcast(self, admin_id: int, message: str) -> None:
        """Рассылка объявления всем пользователям бота.

        Доступна только админам из ADMIN_IDS (env, через запятую). Пауза
        между отправками — чтобы не упереться в лимиты MAX API.
        """
        admin_ids = {
            int(raw) for raw in re.split(r"[\s,]+", _env("ADMIN_IDS") or "") if raw.isdigit()
        }
        if not admin_ids:
            await self._api.send_message(
                {"user_id": admin_id},
                text="🔒 Рассылка выключена: добавьте ADMIN_IDS в переменные Render, "
                     "узнать свой id — команда /id.",
            )
            return
        if admin_id not in admin_ids:
            await self._api.send_message({"user_id": admin_id}, text="🔒 Только для администратора.")
            return
        if not message:
            await self._api.send_message(
                {"user_id": admin_id},
                text="📣 Использование: /broadcast Текст объявления",
            )
            return
        users = self._store.all_users()
        sent = failed = 0
        for user_id in users:
            try:
                await self._api.send_message({"user_id": user_id}, text=f"📣 {message}")
                sent += 1
            except MaxApiError:
                failed += 1
            await asyncio.sleep(0.3)
        await self._api.send_message(
            {"user_id": admin_id},
            text=f"✅ Рассылка завершена: {sent} доставлено, {failed} не прошло.",
        )

    async def watch_subscriptions(self, interval: float = 1800.0) -> None:
        """Фоновый воркер подписок: раз в interval проверяет каналы и уведомляет.

        Первая проверка только запоминает последнее видео, чтобы не забивать
        чат старьём после подписки; уведомления — начиная со следующей.
        """
        await asyncio.sleep(30)  # даём боту подняться
        while True:
            try:
                subscriptions = self._store.channels_to_check()
                by_channel: dict[str, list[tuple[int, str]]] = {}
                for user_id, channel_id, _title, last_video in subscriptions:
                    by_channel.setdefault(channel_id, []).append((user_id, last_video))
                for channel_id, subscribers in by_channel.items():
                    try:
                        items = await self._catalog.channel(channel_id, limit=5)
                    except Exception:  # noqa: BLE001
                        continue
                    if not items:
                        continue
                    newest = items[0]
                    for user_id, last_video in subscribers:
                        if not last_video:
                            self._store.mark_last_video(user_id, channel_id, newest.video_id or "")
                            continue
                        if newest.video_id and newest.video_id != last_video:
                            await self._send_feed(
                                {"user_id": user_id}, [newest],
                                title="<b>📺 Новое видео на канале</b>",
                            )
                            self._store.mark_last_video(user_id, channel_id, newest.video_id)
            except Exception:  # noqa: BLE001
                log.exception("Воркер подписок ошибился, продолжаю")
            await asyncio.sleep(interval)

    def _pick_watch_height(self, session: Session) -> int | None:
        """Качество для «▶ Смотреть»: 720p, а если файл не влезет в MAX — ниже."""
        info = session.info
        limit_mb = self._settings.max_video_mb
        for height in (WATCH_HEIGHT, *WATCH_FALLBACK):
            if info.heights and height > max(info.heights):
                continue
            candidate = MediaInfo(
                url=info.url, title=info.title, duration=info.duration,
                heights=[height], source=info.source,
            )
            if not candidate.estimated_bytes() or not candidate.will_be_too_large(limit_mb):
                return height
        # Даже оценка сверху в лимит не влезает — пробуем 720p как есть:
        # слишком большой файл MAX всё равно уйдёт документом.
        return WATCH_HEIGHT

    def _spawn(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    @staticmethod
    def _clear(directory: Path) -> None:
        for item in directory.iterdir():
            with contextlib.suppress(OSError):
                item.unlink()

    def _progress_reporter(self, target: dict[str, int], message_id: str | None, label: str) -> Any:
        """Обновляет одно и то же сообщение, не чаще раза в PROGRESS_INTERVAL.

        Раньше каждые 7% уходило новое сообщение — чат забивался десятком
        строк. Теперь это одна плашка, которая просто меняет текст.
        """
        state: dict[str, Any] = {"percent": -1.0, "at": 0.0, "message_id": message_id}

        def report(percent: float) -> None:
            now = time.monotonic()
            if now - state["at"] < PROGRESS_INTERVAL:
                return
            if percent < 99.5 and percent - state["percent"] < PROGRESS_STEP:
                return
            state["percent"] = percent
            state["at"] = now
            self._spawn(self._render_progress(target, state, f"⬇️ Скачиваю {label}: {percent:.0f}%"))

        return report

    async def _render_progress(
        self, target: dict[str, int], state: dict[str, Any], text: str,
    ) -> None:
        """Правит плашку прогресса на месте, а не плодит сообщения."""
        if state["message_id"]:
            try:
                await self._api.edit_message(state["message_id"], text=text)
                return
            except MaxApiError as exc:
                log.debug("Прогресс не обновился: %s", exc)
                return
        message = await self._api.send_message(**target, text=text)
        state["message_id"] = message.get("body", {}).get("mid") if isinstance(message, dict) else None

    async def _render(
        self,
        target: dict[str, int],
        message_id: str | None,
        text: str,
        *,
        attachments: Sequence[Mapping[str, Any]] | None = None,
        keyboard: Sequence[Sequence[Mapping[str, Any]]] | None = None,
    ) -> None:
        if message_id:
            try:
                await self._api.edit_message(message_id, text=text, attachments=attachments, keyboard=keyboard)
                return
            except MaxApiError as exc:
                log.info("edit_message не удался (%s), отправляю новое сообщение", exc)
        await self._api.send_message(**target, text=text, attachments=attachments, keyboard=keyboard)

    async def _safe_render(self, *args: Any, **kwargs: Any) -> None:
        try:
            await self._render(*args, **kwargs)
        except MaxApiError as exc:
            log.info("Не удалось обновить сообщение: %s", exc)

    async def _send_start(self, target: dict[str, int]) -> None:
        await self._api.send_message(
            **target,
            text=start_text(self._settings.max_video_mb),
            keyboard=hint_keyboard(),
        )

    # --- тренды, shorts, библиотека, комментарии, канал -----------------------

    async def _send_trending(self, target: dict[str, int], category: str, *, page: int) -> None:
        """Тренды/категория: чипы категорий + карточная лента с пагинацией."""
        title = CATEGORY_TITLES.get(category) or CATEGORY_TITLES["all"]
        items = await self._catalog.trending(category, limit=FEED_PAGE_SIZE, page=page)
        if not items:
            await self._api.send_message(
                **target,
                text=f"😔 {title}: не удалось получить ленту. Попробуйте позже.",
                keyboard=[[{"type": "callback", "text": "⬅ Меню", "payload": "home"}]],
            )
            return
        header = title if page == 1 else f"{title} · стр. {page}"
        await self._send_feed(
            target, items, title=f"<b>{header}</b>",
            footer=self._trend_footer(category, page, bool(items)),
            chips=CATEGORY_ORDER, active_chip=category,
        )

    def _trend_footer(self, category: str, page: int, has_items: bool) -> list[list[dict[str, Any]]]:
        rows: list[list[dict[str, Any]]] = []
        if page > 1:
            rows.append([
                {"type": "callback", "text": "‹ Назад", "payload": f"trendpage|{category}|{page - 1}"},
                {"type": "callback", "text": "Ещё ›", "payload": f"trendpage|{category}|{page + 1}"},
            ])
        else:
            rows.append([
                {"type": "callback", "text": "Ещё ›", "payload": f"trendpage|{category}|{page + 1}"},
            ])
        rows.append([{"type": "callback", "text": "⬅ Меню", "payload": "home"}])
        return rows

    async def _send_shorts(self, target: dict[str, int]) -> None:
        items = await self._catalog.shorts("", limit=FEED_PAGE_SIZE)
        if not items:
            await self._api.send_message(
                **target,
                text="⚡ Shorts сейчас не отвечают — попробуйте позже.",
                keyboard=[[{"type": "callback", "text": "⬅ Меню", "payload": "home"}]],
            )
            return
        await self._send_feed(target, items, title="<b>⚡ Shorts</b>")

    async def _send_library(self, target: dict[str, int]) -> None:
        await self._api.send_message(
            **target,
            text="📚 <b>Библиотека</b>",
            keyboard=[
                [{"type": "callback", "text": "🕘 История", "payload": "lib|history"},
                 {"type": "callback", "text": "💾 Позже", "payload": "lib|saved"}],
                [{"type": "callback", "text": "❤ Понравившиеся", "payload": "lib|liked"}],
                [{"type": "callback", "text": "⬅ Меню", "payload": "home"}],
            ],
        )

    async def _send_library_list(self, target: dict[str, int], user_id: int, kind: str) -> None:
        rows_map = {
            "history": self._store.history,
            "saved": self._store.saved,
            "liked": self._store.liked,
        }
        rows = (rows_map.get(kind) or self._store.history)(user_id)
        title = LIBRARY_TITLES.get(kind) or LIBRARY_TITLES["history"]
        if not rows:
            await self._api.send_message(
                **target,
                text=f"{title}\n\nПока пусто — откройте любое видео.",
                keyboard=[[{"type": "callback", "text": "⬅ Библиотека", "payload": "library"}]],
            )
            return
        items = [
            MediaInfo(
                url=row.url, title=row.title, uploader=row.channel,
                duration=0, thumbnail="", heights=[], source="youtube",
                video_id=row.video_id,
            )
            for row in rows
        ]
        footer: list[list[dict[str, Any]]] = [
            [{"type": "callback", "text": "⬅ Библиотека", "payload": "library"}]
        ]
        if kind == "history":
            footer.append([{"type": "callback", "text": "🗑 Очистить историю", "payload": "clearhistory"}])
        await self._send_feed(target, items, title=f"<b>{title}</b>", footer=footer)

    async def _send_comments(self, target: dict[str, int], session: Session) -> None:
        video_id = session.info.video_id or youtube_video_id(session.url)
        if not video_id:
            await self._api.send_message(**target, text="💬 Для этого источника комментариев нет.")
            return
        try:
            items = await self._catalog.comments(f"https://www.youtube.com/watch?v={video_id}")
        except DownloadError as exc:
            await self._api.send_message(**target, text=f"💬 {html.escape(exc.user_message)}")
            return
        if not items:
            await self._api.send_message(**target, text="💬 Комментариев нет или они закрыты.")
            return
        lines = ["💬 <b>Топ-комментарии</b>", ""]
        for item in items:
            text = html.escape(item["text"][:200])
            author = html.escape(item["author"] or "Аноним")
            likes = item.get("likes") or "0"
            lines.append(f"<b>{author}</b> · 👍 {likes}\n{text}")
            lines.append("")
        await self._api.send_message(
            **target,
            text=fit_lines(lines),
            keyboard=[[{"type": "callback", "text": "⬅ Карточка", "payload": f"menu|{session.sid}"}]],
        )

    async def _send_channel(self, target: dict[str, int], session: Session) -> None:
        """Свежие видео канала карточки + кнопка подписки."""
        info = session.info
        channel_id = info.channel_id or ("@" + re.sub(r"\s+", "", info.uploader) if info.uploader else "")
        items = await self._catalog.channel(channel_id, limit=FEED_PAGE_SIZE) if channel_id else []
        if not items:
            await self._api.send_message(
                **target,
                text=f"📺 Не удалось открыть канал {html.escape(info.uploader or '')}.",
                keyboard=[[{"type": "callback", "text": "⬅ Карточка", "payload": f"menu|{session.sid}"}]],
            )
            return
        channel_key = info.channel_id or channel_id
        subscribed = self._store.is_subscribed(target.get("user_id") or 0, channel_key)
        await self._send_feed(
            target, items, title=f"<b>📺 {html.escape(info.uploader or 'Канал')}</b>",
            footer=[[{
                "type": "callback",
                "text": "✅ Вы подписаны" if subscribed else "➕ Подписаться",
                "payload": f"sub|{channel_key}|{html.escape(info.uploader or '')}",
            }], [{"type": "callback", "text": "⬅ Карточка", "payload": f"menu|{session.sid}"}]],
        )

    # --- лента рекомендаций и поиск ----------------------------------------

    async def _send_feed(
        self,
        target: dict[str, int],
        items: Sequence[MediaInfo],
        *,
        title: str,
        sid: str = "",
        query: str = "",
        footer: list[list[dict[str, Any]]] | None = None,
        chips: tuple[str, ...] = (),
        active_chip: str = "",
    ) -> None:
        """Лента: обложка первого ролика + нумерованный список + кнопки-цифры.

        YouTube нельзя встроить в сообщение MAX, поэтому лента — это нумерованный
        список (позиция, название, канал, длительность, просмотры) на обложке
        самого ролика и кнопки «1», «2», … для открытия карточки любого из них.
        """
        if not items:
            await self._api.send_message(**target, text=title, keyboard=[[
                {"type": "callback", "text": "🔍 Поиск", "payload": "search"},
                {"type": "callback", "text": "⬅ Меню", "payload": "home"},
            ]])
            return

        first = items[0]
        feed_sid = uuid.uuid4().hex[:10]
        now = time.time()
        self._gc(now)
        for index, item in enumerate(items, start=1):
            key = f"{feed_sid}{index:02d}"
            self._sessions[key] = Session(sid=key, url=item.url, info=item, created=now)
            if item.video_id and item.title:
                self._titles[item.video_id] = item.title

        lines = [title, ""]
        for index, item in enumerate(items, start=1):
            meta = " · ".join(
                value
                for value in (human_duration(item.duration), human_views(item.view_count))
                if value
            )
            channel = f" — {html.escape(item.uploader)}" if item.uploader else ""
            suffix = f"  <i>{meta}</i>" if meta else ""
            lines.append(f"<b>{index}.</b> {html.escape(item.title)}{channel}{suffix}")
            # Ссылка: в href нельзя ставить html.escape (он делает &#x27; и ломает адрес),
            # поэтому небезопасные символы кодируются в процентах, а подпись экранируется.
            link = safe_url(item.url)
            label = html.escape(f"youtube.com/watch?v={item.video_id}" if item.video_id else item.url)
            if link:
                lines.append(f'<a href="{link}">{label}</a>')
            lines.append("")

        rows: list[list[dict[str, Any]]] = []
        # Чипы категорий — только в трендах; активная категория — первая в ряду.
        if chips:
            for chunk_start in range(0, len(chips), 3):
                chunk = chips[chunk_start:chunk_start + 3]
                rows.append([
                    {"type": "callback",
                     "text": ("• " if chip == active_chip else "") + CATEGORY_TITLES.get(chip, chip).split(" ", 1)[1],
                     "payload": f"trend|{chip}"}
                    for chip in chunk
                ])
        # Кнопки-цифры: payload вида dl|<feed_sid><NN>, где sid — ключ сессии.
        numbered = [
            {"type": "callback", "text": str(index), "payload": f"menu|{feed_sid}{index:02d}"}
            for index in range(1, len(items) + 1)
        ]
        rows.extend(numbered[index:index + 5] for index in range(0, len(numbered), 5))
        rows.extend(footer or [[
            {"type": "callback", "text": "🔍 Поиск", "payload": "search"},
            {"type": "callback", "text": "⬅ Меню", "payload": "home"},
        ]])
        if first.thumbnail:
            with contextlib.suppress(MaxApiError):
                # title — это уже готовая разметка (с <b> и т. п.), её не экранируем.
                await self._api.send_message(
                    **target,
                    text=fit_lines([title], COVER_CAPTION_LIMIT),
                    attachments=[{"type": "image", "payload": {"url": first.thumbnail}}],
                )
        await self._api.send_message(
            **target,
            text=fit_lines(lines),
            keyboard=rows,
        )

    async def _send_recommendations(self, target: dict[str, int], session: Session) -> None:
        """«Похожие»: лента рекомендаций YouTube для текущего ролика."""
        video_id = session.info.video_id or youtube_video_id(session.info.webpage_url or session.url)
        if not video_id:
            await self._api.send_message(**target, text="Для этого источника рекомендаций нет.")
            return
        try:
            items = await self._ytdlp.recommendations(video_id, limit=RECOMMENDATIONS)
        except DownloadError as exc:
            items = []
            log.info("Рекомендации не получены: %s", exc.details or exc)
        title = f"🎬 Похожее на «{html.escape(session.info.title)}»" if items else (
            "😔 Похожие видео не нашлись. Попробуйте поиск по названию:"
        )
        await self._send_feed(target, items, title=title)

    async def _search(self, target: dict[str, int], query: str) -> None:
        """Поиск по названию: yt-dlp ytsearch, в ответ — та же лента."""
        query = " ".join(query.split())[:120]
        if not query:
            await self._api.send_message(
                **target,
                text="🔍 <b>Поиск</b>\n\nПришлите название: просто напишите его в чат.",
                keyboard=[[{"type": "callback", "text": "⬅️ Назад", "payload": "home"}]],
            )
            return
        try:
            items = await self._ytdlp.search(query, limit=SEARCH_RESULTS)
        except DownloadError as exc:
            log.info("Поиск не удался: %s", exc.details or exc)
            await self._api.send_message(**target, text=f"😔 Поиск не удался: {html.escape(exc.user_message)}")
            return
        title = (
            f"🔍 Результаты: <b>{html.escape(query)}</b>"
            if items
            else f"😔 По запросу «{html.escape(query)}» ничего не нашлось."
        )
        await self._send_feed(target, items, title=title, query=query)

    def _new_session(self, link: str, info: MediaInfo) -> Session:
        now = time.time()
        self._gc(now)
        session = Session(sid=uuid.uuid4().hex[:10], url=link, info=info, created=now)
        self._sessions[session.sid] = session
        return session

    def _gc(self, now: float) -> None:
        expired = [sid for sid, item in self._sessions.items() if now - item.created > SESSION_TTL]
        for sid in expired:
            self._sessions.pop(sid, None)
        while len(self._sessions) > SESSION_LIMIT:
            oldest = min(self._sessions.values(), key=lambda item: item.created)
            self._sessions.pop(oldest.sid, None)

    # --- цикл Long Polling -------------------------------------------------

    async def run_forever(self) -> None:
        marker: int | None = None
        backoff = 1.0
        log.info("Слушаю обновления через Long Polling")
        while True:
            try:
                data = await self._api.get_updates(
                    marker=marker,
                    timeout=30,
                    limit=100,
                    types=["message_created", "message_callback", "bot_started"],
                )
            except (MaxApiError, httpx.HTTPError) as exc:
                log.warning("Long polling: %s — переподключаюсь через %.0f c", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue
            backoff = 1.0
            if data.get("marker") is not None:
                marker = data["marker"]
            for update in data.get("updates") or []:
                self._spawn(self.handle_update(update))


# --- запуск ---------------------------------------------------------------


def build_api(settings: Settings) -> MaxClient:
    if settings.api_ca_bundle and not Path(settings.api_ca_bundle).is_file():
        raise SystemExit(f"MAX_API_CA_BUNDLE: файл {settings.api_ca_bundle} не найден")
    return MaxClient(
        settings.token,
        proxy=settings.api_proxy,
        verify=settings.api_ca_bundle or True,
    )


def build_ytdlp(settings: Settings) -> YtDlp:
    return YtDlp(
        settings.ytdlp,
        proxy=settings.proxy,
        proxy_pool=settings.proxy_pool,
        cookies=settings.cookies,
        cookies_from_browser=settings.cookies_from_browser,
    )


async def check(settings: Settings) -> None:
    async with build_api(settings) as api:
        me = await api.get_me()
    print(f"Токен рабочий: {me.get('name')} (@{me.get('username')}, id={me.get('user_id')})")


async def subscribe(settings: Settings, url: str) -> None:
    """Подписывает бота на вебхук по адресу url (для размещения на хостинге)."""
    async with build_api(settings) as api:
        me = await api.get_me()
        await api.subscribe(url)
        current = await api.subscriptions()
    print(f"Бот {me.get('name')} (@{me.get('username')}) слушает {url}")
    for item in current:
        print(f"  подписка: {item.get('url')}")


async def auto_subscribe(api: Any, settings: Settings) -> str | None:
    """Подписывает бота на свой вебхук, если адрес сервиса известен из окружения.

    На Render адрес выдаётся в RENDER_EXTERNAL_URL, поэтому после деплоя не нужно
    вручную запускать --subscribe. AUTO_SUBSCRIBE=0 отключает автоподписку.
    """
    base = (_env("PUBLIC_BASE_URL") or _env("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
    if not base or (_env("AUTO_SUBSCRIBE", "1") or "1") == "0":
        return None
    url = base + settings.webhook_path
    await api.subscribe(url)
    return url


async def run_polling(settings: Settings) -> None:
    settings.work_dir.mkdir(parents=True, exist_ok=True)
    async with build_api(settings) as api:
        me = await api.get_me()
        log.info("Бот %s (@%s) на связи", me.get("name"), me.get("username"))
        bot = VideoBot(api, build_ytdlp(settings), settings)
        bot._spawn(bot.watch_subscriptions())
        await bot.run_forever()


async def run_webhook(settings: Settings) -> None:
    from aiohttp import web

    settings.work_dir.mkdir(parents=True, exist_ok=True)
    # Без токена страница и API мини-аппа всё равно нужны — например, чтобы
    # проверить, что сервис на хостинге поднялся. Бот в этом случае молчит.
    api = build_api(settings) if settings.token else None
    bot = VideoBot(api, build_ytdlp(settings), settings) if api else None

    async def handle(request: web.Request) -> web.Response:
        if bot is None:
            return web.json_response({"ok": False, "error": "MAX_BOT_TOKEN не задан"}, status=503)
        try:
            update = await request.json()
        except ValueError:
            return web.json_response({"ok": False, "error": "invalid json"}, status=400)
        bot._spawn(bot.handle_update(update))
        return web.json_response({"ok": True})

    async def health(_: web.Request) -> web.Response:
        return web.json_response({"ok": True, "version": VERSION, "player": True})

    async def debug_yt(request: web.Request) -> web.Response:
        """Диагностика: подхватились ли cookies и отвечает ли YouTube.

        Показывает только факты (есть файл, сколько строк), но не сами cookies.
        Результат поиска кэшируется на 10 минут, чтобы страницу нельзя было
        использовать для нагрузки на YouTube.
        """
        ytdlp = bot._ytdlp if bot is not None else build_ytdlp(settings)
        cookies_path = getattr(ytdlp, "cookies", None)
        lines = 0
        cookie_names: set[str] = set()
        cookie_domains: set[str] = set()
        cookie_meta: list[dict[str, object]] = []
        bad_cookie_lines = 0
        cookies_expired = 0
        nearest_expiry: int | None = None
        if cookies_path and Path(cookies_path).exists():
            now = time.time()
            text = Path(cookies_path).read_text(encoding="utf-8", errors="replace")
            for raw in text.splitlines():
                line = raw.strip()
                if not line:
                    continue
                # Netscape-экспорт помечает HttpOnly-cookies префиксом
                # #HttpOnly_ — это настоящие cookies, а не комментарий.
                if line.startswith("#HttpOnly_"):
                    line = line[len("#HttpOnly_"):]
                elif line.startswith("#"):
                    continue
                parts = line.split("\t")
                if len(parts) < 7:
                    bad_cookie_lines += 1
                    continue
                lines += 1
                cookie_names.add(parts[5])
                cookie_domains.add(parts[0])
                try:
                    expires = int(parts[4])
                except ValueError:
                    expires = 0
                    bad_cookie_lines += 1
                if expires and expires < now:
                    cookies_expired += 1
                elif expires and (nearest_expiry is None or expires < nearest_expiry):
                    nearest_expiry = expires
                cookie_meta.append({
                    "domain": parts[0], "path": parts[2], "secure": parts[3],
                    "expires": parts[4], "name": parts[5],
                })
        try:
            from importlib.metadata import version as package_version
            ejs_version = package_version("yt-dlp-ejs")
        except Exception:
            ejs_version = None
        deno_path = shutil.which("deno")
        if not deno_path:
            for candidate in (
                Path(__file__).with_name(".deno") / "bin" / "deno",
                Path.home() / ".deno" / "bin" / "deno",
            ):
                if candidate.is_file():
                    deno_path = str(candidate)
                    break
        info: dict[str, object] = {
            "version": VERSION,
            "yt_dlp_ejs": ejs_version,
            "deno_path": deno_path,
            "ffmpeg_path": getattr(ytdlp, "ffmpeg", None),
            "cookies_file": bool(cookies_path and Path(cookies_path).exists()),
            "cookies_lines": lines,
            "cookies_expired": cookies_expired,
            "cookies_expiring_days": (
                round((nearest_expiry - time.time()) / 86400, 1) if nearest_expiry else None
            ),
            "auth_cookies": sorted(cookie_names & AUTH_COOKIE_NAMES),
            "cookie_names": sorted(cookie_names),
            "cookie_domains": sorted(cookie_domains),
            "bad_cookie_lines": bad_cookie_lines,
            "cookie_meta": cookie_meta,
            "cookies_env_set": bool(_env("COOKIES_BASE64")),
            "cookies_env_len": len(_env("COOKIES_BASE64") or ""),
            "cookies_bundle": COOKIES_BUNDLE.is_file(),
            "cookies_source": _COOKIES_SOURCE,
            "proxy_set": bool(getattr(ytdlp, "proxy", None)),
            "proxy_pool_len": len(getattr(ytdlp, "proxy_pool", ()) or ()),
        }
        probe = request.query.get("probe") or ""
        if probe:
            # Точечные пробы проблемных операций: ?probe=comments|shorts|download.
            cache_map = getattr(debug_yt, "_probe_cache", None)
            if cache_map is None:
                cache_map = {}
                debug_yt._probe_cache = cache_map
            cache_key = (
                probe
                + (":master" if request.query.get("master") == "1" else "")
                + (":" + (request.query.get("case") or "plain_skip") if probe == "diag" else "")
                + (":" + (request.query.get("vid") or "") + ":" + (request.query.get("pc") or "")
                   + ":" + (request.query.get("mc") or "") if probe == "diag" else "")
                + (":" + (request.query.get("vid") or "") if probe == "download" else "")
            )
            entry = cache_map.get(cache_key)
            if entry and entry[0] > time.monotonic() and request.query.get("fresh") != "1":
                return web.json_response({**info, **entry[1]})
            result: dict[str, object] = {"probe": probe}
            try:
                if probe == "comments":
                    items = await asyncio.wait_for(
                        ytdlp.comments("https://www.youtube.com/watch?v=dQw4w9WgXcQ", limit=3),
                        timeout=150,
                    )
                    result.update(
                        ok=bool(items), count=len(items),
                        sample=items[0]["text"][:80] if items else "",
                    )
                elif probe == "shorts":
                    items = await asyncio.wait_for(Catalog(ytdlp).shorts("", limit=3), timeout=90)
                    result.update(
                        ok=bool(items), count=len(items),
                        titles=[item.title[:50] for item in items[:3]],
                    )
                elif probe == "diag":
                    # Одна диагностическая команда yt-dlp без параллельных
                    # процессов (на Render Free это приводило к OOM).
                    case = request.query.get("case") or "plain_skip"
                    rick = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
                    jungle = "https://www.youtube.com/watch?v=jNQXAC9IVRw"
                    comment_args = "youtube:max_comments=3,all,0;comment_sort=top"
                    skip_args = "youtube:player_skip=webpage"
                    # (URL, аргументы, передавать ли cookies)
                    cases: dict[str, tuple[str, list[str], bool]] = {
                        "plain_skip": (
                            rick,
                            ["--dump-single-json", "--skip-download",
                             "--extractor-args", skip_args],
                            True,
                        ),
                        "plain_skip_nocookies": (
                            rick,
                            ["--dump-single-json", "--skip-download",
                             "--extractor-args", skip_args],
                            False,
                        ),
                        "jungle_skip": (
                            jungle,
                            ["--dump-single-json", "--skip-download",
                             "--extractor-args", skip_args],
                            True,
                        ),
                        "jungle_skip_nocookies": (
                            jungle,
                            ["--dump-single-json", "--skip-download",
                             "--extractor-args", skip_args],
                            False,
                        ),
                        "comments_skip": (
                            rick,
                            ["--dump-single-json", "--skip-download", "--write-comments",
                             "--extractor-args", comment_args + ";player_skip=webpage"],
                            True,
                        ),
                        "comments_skip_nocookies": (
                            rick,
                            ["--dump-single-json", "--skip-download", "--write-comments",
                             "--extractor-args", comment_args + ";player_skip=webpage"],
                            False,
                        ),
                        "comments_web_skip": (
                            rick,
                            ["--dump-single-json", "--skip-download", "--write-comments",
                             "--extractor-args", comment_args + ";player_client=web;player_skip=webpage"],
                            True,
                        ),
                    }
                    if case == "anyvideo":
                        import re as _re
                        vid = request.query.get("vid") or "jNQXAC9IVRw"
                        pc = request.query.get("pc") or ""
                        if not _re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                            result.update(ok=False, error="bad vid")
                            entry = None
                        elif pc and not _re.fullmatch(r"[a-z_,]+", pc):
                            result.update(ok=False, error="bad pc")
                            entry = None
                        else:
                            extracted = "youtube:player_skip=webpage"
                            if pc:
                                extracted += f";player_client={pc}"
                            cases["anyvideo"] = (
                                f"https://www.youtube.com/watch?v={vid}",
                                ["--dump-single-json", "--skip-download",
                                 "--extractor-args", extracted],
                                request.query.get("mc") == "1",
                            )
                            entry = cases["anyvideo"]
                    else:
                        entry = cases.get(case)
                    if entry is None:
                        result.update(ok=False, error="unknown case")
                    else:
                        url, extra, use_cookies = entry
                        copy = ytdlp._cookie_copy() if use_cookies else None
                        started = time.monotonic()
                        try:
                            base = [
                                arg for arg in ytdlp._base_args(
                                    cookies=str(copy) if copy else None,
                                    use_cookies=use_cookies,
                                )
                                if arg != "--no-warnings"
                            ]
                            proc = await asyncio.create_subprocess_exec(
                                *base, "--verbose", *extra, url,
                                stdout=asyncio.subprocess.PIPE,
                                stderr=asyncio.subprocess.PIPE,
                            )
                            timed_out = False
                            try:
                                out, err = await asyncio.wait_for(proc.communicate(), timeout=110)
                            except asyncio.TimeoutError:
                                timed_out = True
                                try:
                                    proc.kill()
                                except ProcessLookupError:
                                    pass
                                out, err = await proc.communicate()
                            text = (err or b"").decode("utf-8", "replace")
                            notes: list[str] = []
                            for line in text.splitlines():
                                low = line.lower()
                                if "set-cookie" in low or "cookie:" in low:
                                    continue
                                if any(k in low for k in (
                                    "found youtube", "no longer valid", "sign in",
                                    "no player", "player url", "player_client",
                                    "downloading ", "warning", "error",
                                    "429", "too many", "js runtimes", "extracting url",
                                )):
                                    notes.append(line.strip()[:220])
                            summary: dict[str, object] = {
                                "case": case,
                                "vid": request.query.get("vid") or "",
                                "pc": request.query.get("pc") or "",
                                "mc": request.query.get("mc") or "",
                                "elapsed": round(time.monotonic() - started, 1),
                                "returncode": proc.returncode,
                                "timed_out": timed_out,
                                "notes": notes[:60],
                            }
                            if proc.returncode == 0:
                                try:
                                    data = json.loads((out or b"").decode("utf-8", "replace"))
                                except ValueError:
                                    data = {}
                                summary.update(
                                    ok=True,
                                    comments=len(data.get("comments") or []),
                                    formats=len(data.get("formats") or []),
                                    title=(data.get("title") or "")[:60],
                                )
                            else:
                                summary["ok"] = False
                            result.update(summary)
                        finally:
                            ytdlp._drop_cookie_copy(copy)
                elif probe == "auth":
                    # Как сам yt-dlp видит cookies: загружает ли их и считает
                    # ли сессию авторизованной (от этого зависит выбор клиента).
                    from yt_dlp import YoutubeDL

                    copy = ytdlp._cookie_copy()
                    messages: list[str] = []

                    class _Logger:
                        def debug(self, msg: str) -> None:
                            pass

                        def info(self, msg: str) -> None:
                            pass

                        def warning(self, msg: str) -> None:
                            messages.append(str(msg)[:300])

                        def error(self, msg: str) -> None:
                            messages.append(str(msg)[:300])

                    try:
                        with YoutubeDL({
                            "cookiefile": str(copy) if copy else None,
                            "quiet": True,
                            "logger": _Logger(),
                            "socket_timeout": 5,
                        }) as ydl:
                            ie = ydl.get_info_extractor("Youtube")
                            yt_cookies = ie._youtube_cookies
                            jar_cookies = ydl.cookiejar.get_cookies_for_url(
                                "https://www.youtube.com"
                            )
                            result.update(
                                ok=bool(ie.is_authenticated),
                                auth_ok=bool(ie.is_authenticated),
                                yt_cookie_names=sorted(yt_cookies.keys()),
                                yt_cookie_domains=sorted({c.domain for c in jar_cookies}),
                                jar_names=sorted({c.name for c in ydl.cookiejar.get_cookies_for_url("https://www.youtube.com")}),
                                jar_domains=sorted({c.domain for c in ydl.cookiejar}),
                                messages=messages[:15],
                            )
                    finally:
                        ytdlp._drop_cookie_copy(copy)
                elif probe == "cliauth":
                    # Проверяем именно CLI-процесс yt-dlp: какую версию он
                    # запускает, видит ли cookies и какие player-клиенты выбирает.
                    copy = ytdlp._cookie_copy()
                    try:
                        ver_proc = await asyncio.create_subprocess_exec(
                            ytdlp.binary, "--version",
                            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                        )
                        ver_out, ver_err = await asyncio.wait_for(ver_proc.communicate(), timeout=20)
                        base = [
                            arg for arg in ytdlp._base_args(
                                cookies=str(copy) if copy else None,
                            )
                            if arg != "--no-warnings"
                        ]
                        cmd = [
                            *base, "--verbose", "--skip-download", "--simulate",
                            "https://www.youtube.com/watch?v=jNQXAC9IVRw",
                        ]
                        proc = await asyncio.create_subprocess_exec(
                            *cmd,
                            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                        )
                        out, err = await asyncio.wait_for(proc.communicate(), timeout=100)
                        text = (out + b"\n" + err).decode("utf-8", "replace")
                        kept: list[str] = []
                        for line in text.splitlines():
                            low = line.lower()
                            if "set-cookie" in low or "cookie:" in low:
                                continue
                            if any(
                                key in low
                                for key in (
                                    "downloading ", "player_client", "sign in",
                                    "error", "warning", "cookie", "js runtime",
                                )
                            ):
                                kept.append(line[:220])
                        result.update(
                            ok=proc.returncode == 0,
                            binary=ytdlp.binary,
                            which=shutil.which(ytdlp.binary),
                            cli_version=(ver_out or ver_err).decode("utf-8", "replace").strip(),
                            copy_exists=bool(copy and Path(copy).exists()),
                            lines=kept[:50],
                        )
                    finally:
                        ytdlp._drop_cookie_copy(copy)
                elif probe == "jar":
                    # Что происходит с cookie-jar после первого запроса к YouTube:
                    # какие cookies добавляются/исчезают и остаётся ли сессия
                    # авторизованной. Значения cookies не показываем.
                    import urllib.request

                    from yt_dlp import YoutubeDL

                    copy = ytdlp._cookie_copy()
                    if request.query.get("master") == "1" and ytdlp.cookies:
                        ytdlp._drop_cookie_copy(copy)
                        payload = Path(ytdlp.cookies).read_bytes()
                        fd, tmp_name = tempfile.mkstemp(prefix="youmax-raw-", suffix=".txt")
                        with os.fdopen(fd, "wb") as handle:
                            handle.write(payload)
                        copy = Path(tmp_name)
                    messages: list[str] = []

                    class _Logger2:
                        def debug(self, msg: str) -> None:
                            pass

                        def info(self, msg: str) -> None:
                            pass

                        def warning(self, msg: str) -> None:
                            messages.append(str(msg)[:300])

                        def error(self, msg: str) -> None:
                            messages.append(str(msg)[:300])

                    try:
                        with YoutubeDL({
                            "cookiefile": str(copy) if copy else None,
                            "quiet": True,
                            "logger": _Logger2(),
                            "socket_timeout": 15,
                        }) as ydl:
                            ie = ydl.get_info_extractor("Youtube")

                            def names_for_youtube() -> list[str]:
                                return sorted({
                                    c.name for c in ydl.cookiejar.get_cookies_for_url(
                                        "https://www.youtube.com"
                                    )
                                })

                            before = names_for_youtube()
                            auth_before = bool(ie._has_auth_cookies)
                            set_cookies: list[str] = []
                            try:
                                req = urllib.request.Request(
                                    "https://www.youtube.com/watch?v=jNQXAC9IVRw",
                                    headers={"User-Agent": (
                                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                                        "Chrome/131.0.0.0 Safari/537.36"
                                    )},
                                )
                                resp = ydl.urlopen(req)
                                for header in resp.headers.get_all("Set-Cookie") or []:
                                    name = header.split("=", 1)[0].strip()[:60]
                                    attrs = []
                                    for part in header.split(";"):
                                        low = part.strip().lower()
                                        if low.startswith(("domain=", "path=", "max-age=", "expires=")):
                                            attrs.append(low[:90])
                                    set_cookies.append(f"{name} [{'; '.join(attrs[:4])}]")
                                resp.read(2048)
                                resp.close()
                            except Exception as exc:  # noqa: BLE001
                                messages.append(f"request error: {type(exc).__name__}: {exc}")
                            after = names_for_youtube()
                            result.update(
                                ok=True,
                                auth_before=auth_before,
                                auth_after=bool(ie._has_auth_cookies),
                                before=before,
                                after=after,
                                removed=sorted(set(before) - set(after)),
                                added=sorted(set(after) - set(before)),
                                set_cookie_names=set_cookies[:30],
                                messages=messages[:20],
                            )
                    finally:
                        ytdlp._drop_cookie_copy(copy)
                elif probe == "clients":
                    # Перебираем player-клиенты YouTube с cookies и без них:
                    # некоторые клиенты проходят с IP Render, другие получают
                    # «Sign in to confirm you're not a bot».
                    raw_base = ytdlp._base_args()

                    def without_cookies(args: list[str]) -> list[str]:
                        out: list[str] = []
                        skip_next = False
                        for item in args:
                            if skip_next:
                                skip_next = False
                                continue
                            if item in ("--cookies", "--cookies-from-browser"):
                                skip_next = True
                                continue
                            out.append(item)
                        return out

                    copy = ytdlp._cookie_copy()
                    raw_copy: Path | None = None
                    try:
                        no_cookies = without_cookies(raw_base)
                        cookie_args = [
                            arg.replace(str(ytdlp.cookies), str(copy))
                            if copy and ytdlp.cookies else arg
                            for arg in raw_base
                        ]
                        if ytdlp.cookies:
                            payload = Path(ytdlp.cookies).read_bytes()
                            fd, raw_name = tempfile.mkstemp(prefix="youmax-raw-", suffix=".txt")
                            with os.fdopen(fd, "wb") as handle:
                                handle.write(payload)
                            raw_copy = Path(raw_name)
                        master_args = [
                            arg.replace(str(ytdlp.cookies), str(raw_copy))
                            if raw_copy and ytdlp.cookies else arg
                            for arg in raw_base
                        ]
                        url = "https://www.youtube.com/watch?v=jNQXAC9IVRw"
                        variants: list[tuple[str, list[str]]] = [
                            ("master_default", master_args),
                            ("master_web", [*master_args, "--extractor-args", "youtube:player_client=web"]),
                            ("master_mweb", [*master_args, "--extractor-args", "youtube:player_client=mweb"]),
                            ("master_tv_downgraded", [*master_args, "--extractor-args", "youtube:player_client=tv_downgraded"]),
                            ("master_tv", [*master_args, "--extractor-args", "youtube:player_client=tv"]),
                            ("master_android_vr", [*master_args, "--extractor-args", "youtube:player_client=android_vr"]),
                            ("master_ios", [*master_args, "--extractor-args", "youtube:player_client=ios"]),
                            ("master_web_embedded", [*master_args, "--extractor-args", "youtube:player_client=web_embedded"]),
                            ("master_web_safari", [*master_args, "--extractor-args", "youtube:player_client=web_safari"]),
                            ("aug_web", [*cookie_args, "--extractor-args", "youtube:player_client=web"]),
                            ("aug_tv_downgraded", [*cookie_args, "--extractor-args", "youtube:player_client=tv_downgraded"]),
                        ]

                        semaphore = asyncio.Semaphore(2)

                        async def run_variant(name: str, args: list[str]) -> dict[str, object]:
                            async with semaphore:
                                cmd = [*args, "--dump-single-json", "--skip-download", url]
                                try:
                                    proc = await asyncio.create_subprocess_exec(
                                        *cmd,
                                        stdout=asyncio.subprocess.PIPE,
                                        stderr=asyncio.subprocess.PIPE,
                                    )
                                    out, err = await asyncio.wait_for(proc.communicate(), timeout=35)
                                    if proc.returncode == 0:
                                        try:
                                            data = json.loads(out.decode("utf-8", "replace"))
                                        except ValueError:
                                            data = {}
                                        formats = data.get("formats") or []
                                        return {
                                            "variant": name,
                                            "ok": True,
                                            "formats": len(formats),
                                            "with_url": sum(1 for f in formats if f.get("url")),
                                            "title": (data.get("title") or "")[:60],
                                        }
                                    text = err.decode("utf-8", "replace")
                                    error = ""
                                    for line in text.splitlines():
                                        if "ERROR:" in line:
                                            error = line.strip()[:240]
                                    return {"variant": name, "ok": False, "error": error}
                                except asyncio.TimeoutError:
                                    return {"variant": name, "ok": False, "error": "timeout"}

                        results = await asyncio.gather(*[
                            run_variant(name, args) for name, args in variants
                        ])
                        result.update(
                            ok=True,
                            results=list(results),
                        )
                    finally:
                        ytdlp._drop_cookie_copy(copy)
                        ytdlp._drop_cookie_copy(raw_copy)
                elif probe == "download":
                    vid = request.query.get("vid") or "dQw4w9WgXcQ"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                        result.update(ok=False, error="bad vid")
                    else:
                        work = settings.work_dir / ("debug-" + uuid.uuid4().hex)
                        work.mkdir(parents=True, exist_ok=True)
                        try:
                            path = await asyncio.wait_for(
                                ytdlp.download(
                                    f"https://www.youtube.com/watch?v={vid}",
                                    work, height=240, max_bytes=50 * 1024 * 1024, audio_only=False,
                                ),
                                timeout=150,
                            )
                            result.update(ok=True, size=path.stat().st_size, name=path.name)
                        finally:
                            shutil.rmtree(work, ignore_errors=True)
                else:
                    result.update(ok=False, error="unknown probe")
            except Exception as exc:  # noqa: BLE001
                result.update(
                    ok=False,
                    error=f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)}",
                    raw=str(getattr(exc, "details", "") or "")[-800:],
                )
            cache_map[cache_key] = (time.monotonic() + 600, result)
            return web.json_response({**info, **result})
        if request.query.get("check") != "1":
            return web.json_response(info)
        cached = getattr(debug_yt, "_cached", None)
        if cached:
            return web.json_response({**info, **cached})
        try:
            items = await asyncio.wait_for(ytdlp.search("rick astley never gonna give you up", limit=1), timeout=90)
            info["yt_search"] = "ok" if items else "empty"
            if items:
                info["sample"] = items[0].title[:60]
        except Exception as exc:  # noqa: BLE001
            info["yt_search"] = f"fail: {type(exc).__name__}"
            info["yt_error"] = str(getattr(exc, "user_message", exc))[:200]
            # Сырой хвост stderr yt-dlp — без него не понять, что именно не так.
            info["yt_raw"] = str(getattr(exc, "details", "") or "")[-500:]
        # Проба именно видео (как при «Смотреть»/«Скачать»), а не только поиска.
        # Идём через ytdlp._run: он учитывает cookies, прокси и ffmpeg.
        try:
            out = await asyncio.wait_for(
                ytdlp._run(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    ["--dump-single-json", "--skip-download",
                     "https://www.youtube.com/watch?v=dQw4w9WgXcQ"],
                ),
                timeout=120,
            )
            data = json.loads(out.decode("utf-8", "replace")) if out else {}
            formats = data.get("formats") or []
            with_url = [f for f in formats if f.get("url")]
            video = [f for f in with_url if f.get("vcodec") not in (None, "none")]
            audio = [f for f in with_url if f.get("acodec") not in (None, "none")]
            info["yt_video"] = "ok" if with_url else "no_downloadable_formats"
            info["format_count"] = len(formats)
            info["format_url_count"] = len(with_url)
            info["video_format_count"] = len(video)
            info["audio_format_count"] = len(audio)
            info["video_heights"] = sorted(
                {f.get("height") for f in video if isinstance(f.get("height"), int)},
                reverse=True,
            )[:8]
            info["yt_video_raw"] = ""
        except Exception as exc2:  # noqa: BLE001
            info["yt_video"] = f"fail: {type(exc2).__name__}: {exc2}"
            info["yt_video_raw"] = str(getattr(exc2, "details", "") or "")[-500:]
        cache_keys = (
            "yt_search", "sample", "yt_error", "yt_raw", "yt_video", "yt_video_raw",
            "format_count", "format_url_count", "video_format_count",
            "audio_format_count", "video_heights",
        )
        debug_yt._cached = {k: info[k] for k in cache_keys if k in info}
        asyncio.get_event_loop().call_later(600, lambda: setattr(debug_yt, "_cached", None))
        return web.json_response(info)

    async def index(_: web.Request) -> web.Response:
        return web.Response(
            text="Youmax MAX Bot · "+VERSION,
            content_type="text/plain",
            headers={"Cache-Control": "no-store"},
        )

    async def on_startup(_: web.Application) -> None:
        # Любая ошибка на старте (неверный токен, сеть, подписка) не должна
        # останавливать сервер: Render убил бы сервис, и в логах был бы не
        # диагноз, а «application failed to boot».
        if api is None or bot is None:
            log.error("MAX_BOT_TOKEN не задан — работает только страница")
            return
        try:
            me = await api.get_me()
            log.info("Webhook-бот %s (@%s) на связи", me.get("name"), me.get("username"))
        except Exception as exc:  # noqa: BLE001
            log.error("API MAX недоступен (проверьте MAX_BOT_TOKEN): %s", exc)
        bot._spawn(bot.watch_subscriptions())
        try:
            url = await auto_subscribe(api, settings)
        except Exception as exc:  # noqa: BLE001
            log.warning("Не удалось подписаться на вебхук: %s", exc)
        else:
            if url:
                log.info("Подписка на вебхук обновлена: %s", url)

    async def on_cleanup(_: web.Application) -> None:
        if api is not None:
            await api.aclose()

    app = web.Application()
    app.router.add_post(settings.webhook_path, handle)
    app.router.add_get("/healthz", health)
    app.router.add_get("/debug/yt", debug_yt)
    # Диагностическая страница вместо удалённого мини-аппа.
    app.router.add_get("/", index)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    # run_app создаёт свой цикл событий, а main() уже запустил asyncio.run —
    # поэтому поднимаем сервер прямо в текущем цикле.
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, settings.webhook_host, settings.webhook_port)
    await site.start()
    log.info("Webhook слушает %s:%s%s", settings.webhook_host, settings.webhook_port, settings.webhook_path)
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


def main() -> None:
    load_dotenv(Path(__file__).with_name(".env"))
    parser = argparse.ArgumentParser(description="Бот MAX: видео из YouTube и VK")
    parser.add_argument("--webhook", action="store_true", help="работать через webhook вместо Long Polling")
    parser.add_argument("--check", action="store_true", help="проверить токен и выйти")
    parser.add_argument("--subscribe", metavar="URL", help="подписать бота на вебхук по адресу URL")
    args = parser.parse_args()
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    # Дублируем в файл: бот работает в фоне, и без лога не видно, что он делает.
    try:
        handlers.append(logging.FileHandler(Path(__file__).with_name("bot.log"), encoding="utf-8"))
    except OSError:
        pass
    logging.basicConfig(
        level=(_env("LOG_LEVEL", "INFO") or "INFO").upper(),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        handlers=handlers,
    )
    try:
        settings = Settings.from_env()
    except SystemExit as exc:
        # В режиме вебхука страница и API мини-аппа работают и без токена —
        # бот просто не принимает обновления. Так видно, что хостинг живой.
        if not args.webhook:
            raise
        log.error("%s — запускаюсь без бота, работает только мини-приложение", exc)
        settings = Settings(token="")
    try:
        if args.check:
            asyncio.run(check(settings))
        elif args.subscribe:
            asyncio.run(subscribe(settings, args.subscribe))
        elif args.webhook:
            asyncio.run(run_webhook(settings))
        else:
            asyncio.run(run_polling(settings))
    except KeyboardInterrupt:
        log.info("Остановлен")


if __name__ == "__main__":
    main()
