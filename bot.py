"""Бот для мессенджера MAX: присылает видео из YouTube, VK и Rutube прямо в чат.

Запуск:  python bot.py            # Long Polling (для разработки)
         python bot.py --webhook  # Webhook (для production)
         python bot.py --check    # проверить токен и выйти
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import html
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import parse_qs, quote, unquote, urlparse

import httpx

import cookie_bundle
import pot_provider
import warp_egress
from downloader import (
    CLIENT_CANDIDATES,
    DownloadError,
    DownloadProgress,
    MediaInfo,
    TooLarge,
    YtDlp,
    detect_source,
    extract_link,
    human_size,
)
from maxapi import VIDEO_READY_DELAYS, MaxApiError, MaxClient
from store import Store, default_db_path

from catalog import CATEGORY_TITLES, Catalog

import keepalive
from models import FeedContext, Session
from recommend import FEED_PAGE_SIZE, collect_personal, collect_similar
from ui import (
    COVER_CAPTION_LIMIT,
    TEXT_LIMIT,
    _mime_for,
    _short_button,
    build_caption,
    build_card,
    cover_attachment,
    cover_caption,
    cover_urls,
    download_plate,
    estimated_size_mb,
    find_keyboard,
    fit_lines,
    hint_keyboard,
    human_duration,
    human_views,
    library_summary,
    original_url,
    pick_heights,
    playlist_link,
    playlist_url,
    resolve_target,
    safe_url,
    start_text,
    watch_url,
    youtube_video_id,
)

log = logging.getLogger("maxbot")

# Последние действия с YouTube (до 12 записей) — только для диагностики
# /debug/yt?probe=recent: видно, что именно прислал пользователь и на чём
# упал yt-dlp. Секреты сюда не попадают.
RECENT: deque[dict[str, object]] = deque(maxlen=12)
# Последние строки лога для /debug/yt (без доступа к панели Render).
LOG_LINES: deque[str] = deque(maxlen=80)


class BufferHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            LOG_LINES.append(self.format(record)[:320])
        except Exception:  # noqa: BLE001
            pass


def record_event(kind: str, url: str = "", exc: BaseException | None = None, **extra: object) -> None:
    entry: dict[str, object] = {
        "at": time.strftime("%H:%M:%S"),
        "kind": kind,
        "url": str(url)[:160],
    }
    if exc is not None:
        entry["error"] = f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)}"[:300]
        entry["details"] = str(getattr(exc, "details", "") or "")[-600:]
    entry.update(extra)
    RECENT.append(entry)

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
    r"^(?P<start>\d{1,6}(?::\d{1,2}){0,2})\s*[-—–]\s*(?P<end>\d{1,6}(?::\d{1,2}){0,2})$"
)
# Предел длины подписи к обложке: в MAX это текст сообщения с картинкой.
COVER_CAPTION_LIMIT = 1024
# Плашка прогресса: одно сообщение, не чаще раза в PROGRESS_INTERVAL секунд.
PROGRESS_INTERVAL = 4.0
PROGRESS_STEP = 20.0
# Версия сборки — показывается в /healthz, чтобы видеть деплой нового кода.
VERSION = "2.4.1-youmax"
# Кэш уже скачанных файлов: повторный «Смотреть»/«Скачать» не качает заново.
CACHE_TTL = 45 * 60.0
CACHE_MAX_BYTES = 150 * 1024 * 1024
# Сколько названий роликов помним для «Похожих» и скрытых: без предела
# словарь рос бы всё время работы процесса на Render.
TITLES_LIMIT = 2000
# Сколько пользователей держим в персональных кэшах: без предела словари
# росли бы всё время работы процесса на Render.
PERSONAL_USERS_LIMIT = 300
# Метаданные ссылки (карточка) кэшируем ненадолго: 10 пользователей,
# открывших один ролик, не должны запускать 10 процессов yt-dlp.
PROBE_CACHE_TTL = 300.0
PROBE_CACHE_LIMIT = 300
# Сколько обработок обновлений выполняем одновременно.
UPDATE_CONCURRENCY = 32
# Сколько загрузок одновременно может быть в работе (включая ожидание
# слота): защита от лавины нажатий и сотен задач в памяти.
MAX_ACTIVE_JOBS = 20
# Не держим кэш, если на диске хостинга остаётся меньше этого запаса.
CACHE_DISK_RESERVE = 150 * 1024 * 1024

HINT_TEXT = (
    "Не вижу ссылки 🤔\n\n"
    "• пришлите <b>ссылку</b> — https://youtu.be/…, https://vk.com/video…, https://rutube.ru/video… — скачаю файлом\n"
    "• напишите <b>название</b> — найду ролики на YouTube и покажу лентой"
)

# --- дизайн-слой ------------------------------------------------------------
#
# Правила: красный — только главное действие, эмодзи-иконки постоянны,
# максимум три строки текста до кнопок, метаданные серым через точку.

WATCH_HEIGHT = 720  # качество быстрого просмотра «▶ Смотреть»
WATCH_FALLBACK = (480, 360)
FEED_PAGE_SIZE = 5
PERSONAL_TTL = 600.0
CATEGORY_ORDER = ("all", "music", "games", "news", "movies", "tech")
LIBRARY_ICONS = {"history": "🕘", "saved": "💾", "liked": "❤️"}
LIBRARY_TITLES = {
    "history": "🕘 История",
    "saved": "💾 Смотреть позже",
    "liked": "❤️ Понравившиеся",
    "subs": "📺 Подписки",
}


# --- настройки ------------------------------------------------------------


def load_dotenv(path: str | None = None) -> None:
    """Минимальный парсер .env, чтобы не тянуть python-dotenv."""
    file = Path(path) if path else Path(__file__).with_name(".env")
    if not file.is_file():
        return
    for raw in file.read_text(encoding="utf-8-sig").splitlines():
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
    upload_concurrency: int = 2
    meta_concurrency: int = 2
    update_concurrency: int = UPDATE_CONCURRENCY
    max_active_jobs: int = MAX_ACTIVE_JOBS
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
            upload_concurrency=max(1, _env_int("UPLOAD_CONCURRENCY", 2)),
            meta_concurrency=max(1, _env_int("META_CONCURRENCY", 2)),
            update_concurrency=max(1, _env_int("UPDATE_CONCURRENCY", UPDATE_CONCURRENCY)),
            max_active_jobs=max(1, _env_int("MAX_ACTIVE_JOBS", MAX_ACTIVE_JOBS)),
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
        # Загрузка в MAX и метаданные (yt-dlp probe/search) тоже ограничены:
        # иначе 10 одновременных пользователей запустят десяток процессов и
        # упрутся в 512 МБ / 0.1 CPU бесплатного Render.
        self._upload_semaphore = asyncio.Semaphore(settings.upload_concurrency)
        self._meta_semaphore = asyncio.Semaphore(settings.meta_concurrency)
        self._update_semaphore = asyncio.Semaphore(settings.update_concurrency)
        self._tasks: set[asyncio.Task[Any]] = set()
        # Одинаковые ссылки от разных пользователей: один скачивает, остальные
        # ждут готовый файл в кэше вместо повторной загрузки.
        self._inflight: dict[str, asyncio.Future[Path | None]] = {}
        self._probe_cache: dict[str, tuple[float, MediaInfo]] = {}
        self._probe_inflight: dict[str, asyncio.Future[tuple[MediaInfo | None, BaseException | None]]] = {}
        self._store = Store(default_db_path())
        self._catalog = Catalog(ytdlp, semaphore=self._meta_semaphore)
        # Последняя открытая карточка на пользователя — чтобы фрагмент «1:30-2:00»,
        # присланный текстом, знал, о каком ролике речь.
        self._last_session: dict[int, str] = {}
        # Сохранённые ленты и родительские экраны карточек для кнопки «Назад».
        self._feeds: dict[str, FeedContext] = {}
        self._parents: dict[str, str] = {}
        # Персональная лента: кэш на 10 минут, чтобы не грузить Render Free.
        self._personal_cache: dict[int, tuple[float, list[MediaInfo], list[str]]] = {}
        # Что уже показывали в «Для вас»: «Обновить» подбирает новое, а не
        # повторяет те же пять роликов.
        self._personal_seen: dict[int, list[str]] = {}
        self._personal_turn: dict[int, int] = {}
        # Защита от двойных нажатий: активные скачивания и запросы в работе.
        self._active_jobs: set[tuple[int, str, str]] = set()
        self._pending_links: set[tuple[int, str]] = set()
        self._pending_searches: set[tuple[int, str]] = set()
        # Защита от повторной доставки одного вебхука MAX: храним ключи
        # обновлений несколько минут, чтобы не скачать/не ответить дважды.
        self._seen_updates: dict[str, float] = {}
        self._seen_updates_cleanup = 0.0
        # Очередь загрузок: сколько человек ждут свободный слот.
        self._waiting = 0
        # Кэш готовых файлов (экономит трафик и время на медленном хостинге).
        self._cache_dir = settings.work_dir / "cache"
        self._cache_enabled = (_env("CACHE_ENABLED", "1") or "1") != "0"
        self._cache_ttl = CACHE_TTL
        self._cache_max_bytes = CACHE_MAX_BYTES
        # Файлы, которые прямо сейчас читает/отправляет задача: purge их не трогает.
        self._cache_pins: dict[str, int] = {}
        if self._cache_enabled:
            self._cache_purge()

    async def _notify_callback(self, callback_id: str, note: str) -> None:
        """Одно всплывающее уведомление на нажатие кнопки."""
        if callback_id:
            with contextlib.suppress(MaxApiError):
                await self._api.answer_callback(callback_id, notification=note)

    async def _loading(self, target: dict[str, int], text: str) -> str | None:
        """Сразу показать «Ищу…/Загружаю…» и вернуть id сообщения для правки."""
        try:
            message = await self._api.send_message(**target, text=text)
        except MaxApiError:
            return None
        mid = (message.get("body") or {}).get("mid") if isinstance(message, Mapping) else None
        return str(mid) if mid else None

    def _user_id(self, target: Mapping[str, int]) -> int:
        return int(target.get("user_id") or target.get("chat_id") or 0)

    def _remember(self, user_id: int, kind: str, session: Session | None = None, **extra: Any) -> None:
        """Записать действие пользователя и обновить его интересы."""
        if not user_id:
            return
        weights = {
            "view": 0.3,
            "watch": 1.5,
            "download": 2.0,
            "like": 3.0,
            "save": 2.5,
            "comment": 0.5,
            "channel": 1.0,
            "category": 1.0,
            "search": 0.0,
            "not_interested": -4.0,
        }
        info = session.info if session else None
        # «Не интересно» для одного ролика не должно занижать вес канала:
        # пользователь явно выбрал «скрыть только этот ролик».
        video_only = bool(extra.pop("video_only", False))
        payload: dict[str, Any] = {
            "video_id": (info.video_id if info else "") or str(extra.get("video_id") or ""),
            "title": (info.title if info else "") or str(extra.get("title") or ""),
            "channel": (info.uploader if info else "") or str(extra.get("channel") or ""),
            "query": str(extra.get("query") or ""),
            "category": str(extra.get("category") or ""),
        }
        weight = 0.0 if video_only else weights.get(kind, 0.0)
        self._store.add_event(user_id, kind, weight=weight, **payload)

    def _feed_token(self, context: FeedContext) -> str:
        feed_id = uuid.uuid4().hex[:10]
        self._feeds[feed_id] = context
        while len(self._feeds) > 100:
            self._feeds.pop(next(iter(self._feeds)), None)
        return f"feed|{feed_id}"

    def _record_view(self, user_id: int, session: Session) -> None:
        """Запомнить просмотр карточки: история + слабый интерес к каналу."""
        if not user_id:
            return
        if session.info.video_id:
            self._store.add_history(user_id, {
                "video_id": session.info.video_id, "title": session.info.title,
                "channel": session.info.uploader, "url": watch_url(session),
                "duration": session.info.duration or 0,
            })
        self._remember(user_id, "view", session)

    def _invalidate_personal(self, user_id: int) -> None:
        self._personal_cache.pop(user_id, None)

    def _trim_personal(self) -> None:
        """Не даём персональным словарям расти с числом пользователей."""
        for table in (
            self._personal_cache, self._personal_seen, self._personal_turn,
        ):
            while len(table) > PERSONAL_USERS_LIMIT:
                table.pop(next(iter(table)), None)

    def _remember_title(self, video_id: str, title: str) -> None:
        """Запомнить название для «Похожих», не давая словарю расти вечно."""
        if not video_id or not title:
            return
        self._titles.pop(video_id, None)
        self._titles[video_id] = title
        while len(self._titles) > TITLES_LIMIT:
            self._titles.pop(next(iter(self._titles)), None)

    async def _screen(self, target: dict[str, int], screen: str) -> None:
        """Единая навигация по кнопкам «goto|…»: Назад всегда ведёт на свой экран."""
        params = screen.split("|")
        name = params[0] if params else "home"
        arg = params[1] if len(params) > 1 else ""
        extra = params[2] if len(params) > 2 else ""
        user_id = self._user_id(target)
        if name == "home" or not name:
            await self._send_start(target)
        elif name == "find":
            await self._send_find(target)
        elif name == "foryou":
            loading = await self._loading(target, "⏳ Собираю ленту «Для вас»…")
            self._spawn(self._send_personal(target, edit_message_id=loading))
        elif name == "library":
            await self._send_library(target)
        elif name == "trend":
            category = arg or "all"
            page = int(extra) if extra.isdigit() else 1
            loading = await self._loading(target, "⏳ Загружаю тренды…")
            self._spawn(self._send_trending(
                target, category, page=page, edit_message_id=loading,
            ))
        elif name == "shorts":
            loading = await self._loading(target, "⏳ Загружаю Shorts…")
            self._spawn(self._send_shorts(target, edit_message_id=loading))
        elif name == "search":
            await self._send_search_prompt(target)
        elif name == "settings":
            await self._send_settings(target)
        elif name == "interests":
            await self._send_interests(target)
        elif name == "lib":
            kind = arg or "history"
            if kind == "subs":
                await self._send_subscriptions(target, user_id)
            else:
                self._spawn(self._send_library_list(target, user_id, kind))
        elif name == "stats":
            await self._send_stats(target)
        elif name == "feed":
            context = self._feeds.get(arg)
            if context is None:
                await self._send_start(target)
            else:
                await self._render_feed(target, context, arg)
        else:
            await self._send_start(target)

    @staticmethod
    def _update_key(update: Mapping[str, Any]) -> str:
        """Стабильный ключ обновления для защиты от дублей вебхука."""
        direct = update.get("update_id") or update.get("id")
        if direct:
            return f"id:{direct}"
        kind = update.get("update_type")
        if kind == "message_callback":
            callback = update.get("callback") or {}
            callback_id = callback.get("callback_id")
            if callback_id:
                return f"cb:{callback_id}"
            return ""
        message = update.get("message") or update
        body = message.get("body") if isinstance(message, Mapping) else None
        mid = (body or {}).get("mid") if isinstance(body, Mapping) else None
        ts = update.get("timestamp") if isinstance(update, Mapping) else None
        if mid:
            return f"msg:{mid}:{ts or ''}"
        return ""

    async def handle_update(self, update: Mapping[str, Any]) -> None:
        key = self._update_key(update)
        if key:
            now = time.monotonic()
            if now - self._seen_updates_cleanup > 60:
                self._seen_updates = {
                    item: ts for item, ts in self._seen_updates.items()
                    if now - ts < 300
                }
                self._seen_updates_cleanup = now
            if key in self._seen_updates:
                log.info("Пропускаю повторное обновление %s", key)
                return
            self._seen_updates[key] = now
        kind = update.get("update_type")
        async with self._update_semaphore:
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
        # Короткие команды — для тех, кто любит печатать, а не нажимать.
        user_id = self._user_id(target)
        if command == "/trends":
            loading = await self._loading(target, "⏳ Загружаю тренды…")
            self._spawn(self._send_trending(target, "all", page=1, edit_message_id=loading))
            return
        if command == "/shorts":
            loading = await self._loading(target, "⏳ Загружаю Shorts…")
            self._spawn(self._send_shorts(target, edit_message_id=loading))
            return
        if command in {"/later", "/liked"}:
            kind = "saved" if command == "/later" else "liked"
            self._spawn(self._send_library_list(target, user_id, kind))
            return
        if command == "/stats":
            self._spawn(self._send_stats(target))
            return
        if command in {"/settings", "/quality"}:
            await self._send_settings(target)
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
        playlist = playlist_url(link)
        if playlist:
            loading = await self._loading(target, "⏳ Загружаю плейлист…")
            self._spawn(self._send_playlist(target, playlist, page=1, edit_message_id=loading))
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
        parts = payload.split("|")
        action = parts[0]
        sid = parts[1] if len(parts) > 1 else ""
        value = parts[2] if len(parts) > 2 else None
        # Действия, которые сами показывают одно понятное уведомление,
        # не должны получать второе «Принято».
        self_answered = {
            "sub", "like", "later", "notintv", "notintc",
        }
        if callback_id and action not in self_answered:
            # Просто закрываем «крутилку» на кнопке, без текста.
            with contextlib.suppress(MaxApiError):
                await self._api.answer_callback(callback_id)
        user_id = self._user_id(target)
        if action == "goto":
            await self._screen(target, payload.split("|", 1)[1] if "|" in payload else "home")
            return
        if action == "home":
            await self._send_start(target)
            return
        if action == "help":
            await self._api.send_message(**target, text=HINT_TEXT, keyboard=hint_keyboard())
            return
        if action == "foryou":
            loading = await self._loading(target, "⏳ Собираю ленту «Для вас»…")
            self._spawn(self._send_personal(target, edit_message_id=loading))
            return
        if action == "refreshforyou":
            self._invalidate_personal(user_id)
            turn = self._personal_turn.pop(user_id, 0)
            self._personal_turn[user_id] = turn + 1
            self._trim_personal()
            loading = await self._loading(target, "⏳ Обновляю ленту…")
            self._spawn(self._send_personal(target, edit_message_id=loading))
            return
        if action == "find":
            await self._send_find(target)
            return
        if action == "search":
            await self._send_search_prompt(target)
            return
        if action == "rq":
            query = unquote(sid).strip()
            if query:
                await self._search(target, query)
            return
        if action in {"trend", "trendpage"}:
            category = sid or "all"
            page = int(value or 1) if action == "trendpage" else 1
            loading = await self._loading(target, "⏳ Загружаю тренды…")
            self._spawn(self._send_trending(
                target, category, page=page, edit_message_id=loading,
            ))
            return
        if action == "shorts":
            loading = await self._loading(target, "⏳ Загружаю Shorts…")
            self._spawn(self._send_shorts(target, edit_message_id=loading))
            return
        if action == "pl":
            url = unquote(sid).strip()
            page = int(value) if value and value.isdigit() else 1
            if url:
                await self._safe_render(target, message_id, "⏳ Загружаю плейлист…")
                self._spawn(self._send_playlist(
                    target, url, page=page, edit_message_id=message_id,
                ))
            return
        if action == "stats":
            await self._send_stats(target, edit_message_id=message_id)
            return
        if action == "library":
            self._spawn(self._send_library(target))
            return
        if action == "lib":
            kind = sid or "history"
            if kind == "subs":
                await self._send_subscriptions(target, user_id)
            else:
                self._spawn(self._send_library_list(target, user_id, kind))
            return
        if action == "settings":
            await self._send_settings(target)
            return
        if action == "interests":
            await self._send_interests(target)
            return
        if action == "notify":
            self._store.set_notify(user_id, not self._store.notify(user_id))
            await self._send_settings(target, edit_message_id=message_id)
            return
        if action == "setquality":
            if sid.isdigit():
                self._store.set_quality(user_id, int(sid))
            await self._send_settings(target, edit_message_id=message_id)
            return
        if action == "uninterest":
            self._store.remove_interest(user_id, sid, value or "")
            self._invalidate_personal(user_id)
            await self._send_interests(target, edit_message_id=message_id)
            return
        if action == "clearinterests":
            self._store.clear_interests(user_id)
            self._invalidate_personal(user_id)
            await self._send_interests(target, edit_message_id=message_id)
            return
        if action == "hiddenlist":
            await self._send_hidden(target, edit_message_id=message_id)
            return
        if action == "unhide":
            if sid and value:
                self._store.unhide(user_id, sid, value)
                self._invalidate_personal(user_id)
            await self._send_hidden(target, edit_message_id=message_id)
            return
        if action == "clearhidden":
            self._store.clear_hidden(user_id)
            self._invalidate_personal(user_id)
            await self._send_hidden(target, edit_message_id=message_id)
            return
        if action == "clearhistory":
            self._store.clear_history(user_id)
            self._invalidate_personal(user_id)
            await self._api.send_message(
                **target,
                text="🕘 История очищена.",
                keyboard=[[
                    {"type": "callback", "text": "← В «Моё»", "payload": "goto|library"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        if action == "chid":
            loading = await self._loading(target, "⏳ Открываю канал…")
            self._spawn(self._send_channel_id(
                target, sid, value or "", edit_message_id=loading,
            ))
            return
        if action == "sub":
            channel_id = sid
            subscribed = self._store.is_subscribed(user_id, channel_id)
            if subscribed:
                self._store.unsubscribe(user_id, channel_id)
                note = "Подписка отключена"
                subscribed = False
            else:
                self._store.subscribe(user_id, channel_id, value or "")
                note = "Подписка включена — буду присылать новые видео"
                subscribed = True
                if value:
                    self._store.bump_interest(user_id, "channel", value, 0.5)
            self._invalidate_personal(user_id)
            body = (message.get("body") or {}) if isinstance(message, Mapping) else {}
            body_text = str(body.get("text") or "")
            if body_text.startswith("📺 <b>Подписки</b>"):
                await self._notify_callback(callback_id, note)
                await self._send_subscriptions(target, user_id, edit_message_id=message_id)
            else:
                await self._edit_sub_callback(
                    callback_id, message, channel_id, subscribed, note,
                )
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
            "duration": session.info.duration or 0,
        }
        if action == "menu":
            # Открытие ролика из ленты — это тоже просмотр и сигнал интереса.
            if self._parents.get(session.sid, "").startswith("feed|"):
                self._record_view(user_id, session)
            await self._send_card(target, session)
        elif action == "more":
            await self._send_more(target, session)
        elif action == "quality":
            await self._send_quality(target, session)
        elif action == "rel":
            loading = await self._loading(target, "⏳ Подбираю похожие…")
            self._spawn(self._send_recommendations(
                target, session, edit_message_id=loading,
            ))
        elif action == "watch":
            key = self._job_key(target, session, audio=False)
            if not self._launch_job(
                key, target, None, session,
                height=self._pick_watch_height(session), audio=False,
            ):
                await self._notify_callback(callback_id, "⏳ Уже скачиваю этот ролик, подождите…")
                return
            self._remember(user_id, "watch", session)
        elif action == "cm":
            self._remember(user_id, "comment", session)
            self._spawn(self._send_comments(target, session))
        elif action == "chan":
            self._remember(user_id, "channel", session)
            loading = await self._loading(target, "⏳ Открываю канал…")
            self._spawn(self._send_channel(
                target, session, edit_message_id=loading,
            ))
        elif action == "notint":
            await self._send_notint_choice(target, session)
            return
        elif action in {"notintv", "notintc"}:
            if action == "notintv":
                if session.info.video_id:
                    self._store.hide(user_id, "video", session.info.video_id)
                note = "Скрыто — буду реже показывать этот ролик"
                what = "этот ролик и похожие"
                self._remember(user_id, "not_interested", session, video_only=True)
            else:
                if session.info.uploader:
                    self._store.hide(user_id, "channel", session.info.uploader)
                note = "Канал скрыт — буду реже его показывать"
                what = "этот канал и похожие ролики"
                self._remember(user_id, "not_interested", session)
            self._invalidate_personal(user_id)
            await self._notify_callback(callback_id, note)
            await self._safe_render(
                target, message_id,
                f"🚫 <b>Скрыто.</b> Буду реже показывать {what}.",
                keyboard=[[
                    {"type": "callback", "text": "▶ Для вас", "payload": "foryou"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        elif action == "later":
            if session.info.video_id:
                if self._store.in_saved(user_id, session.info.video_id):
                    self._store.remove_saved(user_id, session.info.video_id)
                    self._store.bump_interest(user_id, "channel", session.info.uploader, -1.0)
                    note = "Убрано из «Позже»"
                else:
                    self._store.add_saved(user_id, video_item)
                    self._remember(user_id, "save", session)
                    note = "Сохранено в «Позже»"
                self._invalidate_personal(user_id)
                await self._send_card(target, session, edit_message_id=message_id)
                await self._notify_callback(callback_id, note)
            else:
                await self._api.send_message(**target, text="💾 Этот ролик нельзя сохранить.")
            return
        elif action == "like":
            if session.info.video_id:
                if self._store.in_liked(user_id, session.info.video_id):
                    self._store.remove_liked(user_id, session.info.video_id)
                    self._store.bump_interest(user_id, "channel", session.info.uploader, -1.5)
                    note = "Убрано из избранного"
                else:
                    self._store.add_liked(user_id, video_item)
                    self._remember(user_id, "like", session)
                    note = "Добавлено в избранное"
                self._invalidate_personal(user_id)
                await self._send_card(target, session, edit_message_id=message_id)
                await self._notify_callback(callback_id, note)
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
            if height is not None:
                self._store.set_quality(user_id, height)
            else:
                height = self._store.quality(user_id)
            key = self._job_key(target, session, audio=False)
            if not self._launch_job(
                key, target, message_id, session, height=height, audio=False,
            ):
                await self._notify_callback(callback_id, "⏳ Уже скачиваю этот ролик, подождите…")
                return
            self._remember(user_id, "download", session)
        elif action == "au":
            key = self._job_key(target, session, audio=True)
            if not self._launch_job(
                key, target, message_id, session, height=None, audio=True,
            ):
                await self._notify_callback(callback_id, "⏳ Уже скачиваю аудио, подождите…")
                return
            self._remember(user_id, "download", session)
        elif action == "retry":
            want_audio = value == "audio"
            height = int(value) if value and value.isdigit() else None
            if not want_audio and height is None:
                height = self._store.quality(user_id)
            key = self._job_key(target, session, audio=want_audio)
            if not self._launch_job(
                key, target, message_id, session, height=height, audio=want_audio,
            ):
                await self._notify_callback(callback_id, "⏳ Уже скачиваю, подождите…")
                return
            self._remember(user_id, "download", session)
        else:
            log.info("Неизвестное действие кнопки: %s", payload)

    # --- карточка видео ----------------------------------------------------

    async def _show_card(self, target: dict[str, int], link: str) -> None:
        record_event("link", link)
        user_key = self._user_id(target)
        pending_key = (user_key, link)
        if pending_key in self._pending_links:
            with contextlib.suppress(MaxApiError):
                await self._api.send_message(
                    **target, text="⏳ Уже загружаю эту ссылку, подождите…",
                )
            return
        self._pending_links.add(pending_key)
        progress_id = await self._loading(target, "⏳ Загружаю информацию о ролике…")
        try:
            try:
                cached_probe = self._probe_cache.get(link)
                if cached_probe is not None and cached_probe[0] > time.monotonic():
                    info = cached_probe[1]
                else:
                    probe_future = self._probe_inflight.get(link)
                    probe_owner = probe_future is None
                    if probe_future is None:
                        probe_future = asyncio.get_running_loop().create_future()
                        self._probe_inflight[link] = probe_future
                    if probe_owner:
                        try:
                            async with self._meta_semaphore:
                                info = await asyncio.wait_for(
                                    self._ytdlp.probe(link), timeout=65,
                                )
                        except asyncio.CancelledError:
                            if not probe_future.done():
                                probe_future.set_result(
                                    (None, DownloadError("Загрузка карточки отменена")),
                                )
                            raise
                        except BaseException as exc:
                            if not probe_future.done():
                                probe_future.set_result((None, exc))
                            raise
                        else:
                            now = time.monotonic()
                            if len(self._probe_cache) >= PROBE_CACHE_LIMIT:
                                for old_key, (expires, _old) in list(
                                    self._probe_cache.items()
                                ):
                                    if expires <= now:
                                        self._probe_cache.pop(old_key, None)
                                while len(self._probe_cache) >= PROBE_CACHE_LIMIT:
                                    self._probe_cache.pop(
                                        next(iter(self._probe_cache)), None,
                                    )
                            self._probe_cache[link] = (now + PROBE_CACHE_TTL, info)
                            if not probe_future.done():
                                probe_future.set_result((info, None))
                        finally:
                            if not probe_future.done():
                                # Никогда не оставляем ожидающих без ответа,
                                # даже если после probe что-то пошло не так.
                                probe_future.set_result((
                                    None,
                                    DownloadError("Не удалось получить метаданные."),
                                ))
                            if self._probe_inflight.get(link) is probe_future:
                                self._probe_inflight.pop(link, None)
                    else:
                        shared_info, shared_error = await asyncio.shield(probe_future)
                        if shared_error is not None:
                            raise shared_error
                        if shared_info is None:
                            raise DownloadError("Не удалось получить метаданные.")
                        info = shared_info
            except asyncio.TimeoutError:
                await self._render(
                    target, progress_id,
                    "Источник слишком долго отвечает. Попробуйте позже.",
                    keyboard=[[{"type": "link", "text": "🔗 Открыть ссылку", "url": link}]],
                )
                return
            except DownloadError as exc:
                # Плейлист yt-dlp иногда не отдаёт как ролик — покажем его список.
                playlist = playlist_url(link)
                if playlist:
                    record_event("probe-playlist", link, exc)
                    await self._send_playlist(
                        target, playlist, page=1, edit_message_id=progress_id,
                    )
                    return
                # Приватное, удалённое, гео-заблокированное видео и т.п.: метаданных
                # нет, но ссылку показать можно — пользователь откроет её сам.
                log.info("Не удалось получить метаданные: %s", exc.details or exc)
                record_event("probe-fail", link, exc)
                await self._send_unavailable(
                    target, link, exc.user_message, edit_message_id=progress_id,
                )
                return
            record_event("probe-ok", link, mode=getattr(self._ytdlp, "last_mode", ""))
            if info.video_id and info.title:
                self._remember_title(info.video_id, info.title)
            session = self._new_session(link, info)
            user_id = target.get("user_id") or target.get("chat_id") or 0
            if user_id:
                self._record_view(int(user_id), session)
            await self._send_card(target, session, edit_message_id=progress_id)
        finally:
            self._pending_links.discard(pending_key)

    async def _send_unavailable(
        self, target: dict[str, int], link: str, reason: str,
        *, edit_message_id: str | None = None,
    ) -> None:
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
        await self._safe_render(
            target, edit_message_id, text[:TEXT_LIMIT], keyboard=keyboard,
        )

    async def _send_card(
        self,
        target: dict[str, int],
        session: Session,
        *,
        back: str | None = None,
        edit_message_id: str | None = None,
    ) -> str | None:
        """Карточка одним сообщением: обложка + текст + кнопки.

        Раньше обложка и карточка приходили двумя сообщениями и терялись в
        чате. Теперь это одно сообщение: если MAX не принял обложку, шлём
        следующий вариант, а в крайнем случае — текст с кнопками без картинки.
        Возвращает id сообщения карточки.
        """
        user_id = self._user_id(target)
        video_id = session.info.video_id or ""
        liked = bool(video_id and user_id and self._store.in_liked(user_id, video_id))
        saved = bool(video_id and user_id and self._store.in_saved(user_id, video_id))
        parent = back or self._parents.get(session.sid) or "home"
        text, keyboard = build_card(
            session, self._settings.max_video_mb,
            liked=liked, saved=saved, back=parent,
        )
        user_key = target.get("user_id") or target.get("chat_id") or 0
        if user_key:
            self._last_session[int(user_key)] = session.sid
        if edit_message_id:
            # Обновляем ту же карточку (лайк/«Позже»/результат поиска),
            # по возможности сохраняя обложку.
            for url in cover_urls(session.info):
                try:
                    await self._api.edit_message(
                        edit_message_id, text=text,
                        attachments=[cover_attachment(url)], keyboard=keyboard,
                    )
                    return edit_message_id
                except MaxApiError as exc:
                    log.info("Обложка при правке не принята (%s), пробую следующую", exc)
            try:
                await self._api.edit_message(edit_message_id, text=text, keyboard=keyboard)
                return edit_message_id
            except MaxApiError as exc:
                log.info("edit_message карточки не удался (%s), отправляю новую", exc)
        for url in cover_urls(session.info):
            try:
                message = await self._api.send_message(
                    **target, text=text, attachments=[cover_attachment(url)], keyboard=keyboard,
                )
                mid = (message.get("body") or {}).get("mid") if isinstance(message, Mapping) else None
                return str(mid) if mid else None
            except MaxApiError as exc:
                log.info("Обложка %s не принята (%s), пробую следующую", url, exc)
        try:
            message = await self._api.send_message(**target, text=text, keyboard=keyboard)
            mid = (message.get("body") or {}).get("mid") if isinstance(message, Mapping) else None
            return str(mid) if mid else None
        except MaxApiError as exc:
            log.warning("Карточка не отправилась: %s", exc)
            await self._api.send_message(
                **target,
                text=f"😔 Не удалось показать карточку. Откройте видео по ссылке: {html.escape(watch_url(session))}",
            )
            return None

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

    def _cache_name(self, session: Session, height: int | None, audio: bool) -> str:
        key = session.info.video_id or hashlib.sha1(
            (session.info.webpage_url or session.url).encode("utf-8", "replace")
        ).hexdigest()[:16]
        safe = re.sub(r"[^A-Za-z0-9_-]", "_", key)[:80]
        return f"{safe}_{'audio' if audio else (height or 'best')}"

    def _usable_cache_file(self, path: Path) -> bool:
        try:
            stat = path.stat()
        except OSError:
            return False
        return stat.st_size > 0 and time.time() - stat.st_mtime <= self._cache_ttl

    def _cache_pin(self, path: Path | None) -> None:
        """Пометить файл занятым: purge не удалит его во время отправки."""
        if path is None:
            return
        key = str(path)
        self._cache_pins[key] = self._cache_pins.get(key, 0) + 1

    def _cache_unpin(self, path: Path | None) -> None:
        if path is None:
            return
        key = str(path)
        left = self._cache_pins.get(key, 0) - 1
        if left > 0:
            self._cache_pins[key] = left
        else:
            self._cache_pins.pop(key, None)

    def _cache_protected(self, path: Path, protect: Path | None) -> bool:
        return (
            (protect is not None and (path == protect or str(path) == str(protect)))
            or self._cache_pins.get(str(path), 0) > 0
        )

    def _cache_lookup(self, session: Session, height: int | None, audio: bool) -> Path | None:
        """Свежий готовый файл: повторная отправка без скачивания."""
        if not self._cache_enabled or not self._cache_dir.is_dir():
            return None
        base = self._cache_name(session, height, audio)
        try:
            candidates = sorted(
                self._cache_dir.glob(base + ".*"),
                key=lambda item: item.stat().st_mtime,
                reverse=True,
            )
        except OSError:
            return None
        for path in candidates:
            if self._usable_cache_file(path):
                return path
        return None

    def _cache_store(
        self, session: Session, height: int | None, audio: bool, path: Path,
    ) -> Path:
        """Переносит готовый файл в кэш и возвращает путь для отправки."""
        if not self._cache_enabled:
            return path
        try:
            size = path.stat().st_size
        except OSError:
            return path
        # Файл больше всего кэша кэшировать нельзя: purge удалил бы его
        # сразу же, и отправка падала бы с FileNotFoundError. Такой файл
        # отправим прямо из рабочей папки задачи.
        if size <= 0 or size > self._cache_max_bytes:
            return path
        try:
            self._cache_dir.mkdir(parents=True, exist_ok=True)
            suffix = path.suffix.lower() or ".mp4"
            target = self._cache_dir / (self._cache_name(session, height, audio) + suffix)
            if target.exists():
                if self._usable_cache_file(target):
                    # Такой же свежий файл уже в кэше — второй экземпляр лишний.
                    with contextlib.suppress(OSError):
                        path.unlink()
                    return target
                if self._cache_protected(target, None):
                    # Старый файл ещё читает другая задача — не трогаем его.
                    return path
                with contextlib.suppress(OSError):
                    target.unlink()
            # Сначала освобождаем место под новый файл, затем переносим.
            self._cache_purge(protect=target)
            shutil.move(str(path), str(target))
        except OSError as exc:
            log.info("Не удалось положить файл в кэш: %s", exc)
            return path
        self._cache_purge(protect=target)
        return target

    def _cache_purge(self, protect: Path | None = None) -> None:
        """Убирает просроченное и лишнее, чтобы кэш не съел диск.

        protect и занятые (pinned) файлы не удаляются: их прямо сейчас
        читает загрузка или отправка.
        """
        if not self._cache_dir.is_dir():
            return
        now = time.time()
        entries: list[tuple[float, int, Path]] = []
        try:
            items = list(self._cache_dir.iterdir())
        except OSError:
            return
        for item in items:
            if not item.is_file():
                continue
            try:
                stat = item.stat()
            except OSError:
                continue
            expired = now - stat.st_mtime > self._cache_ttl
            if expired and not self._cache_protected(item, protect):
                with contextlib.suppress(OSError):
                    item.unlink()
                continue
            entries.append((stat.st_mtime, stat.st_size, item))
        total = sum(size for _, size, _ in entries)
        try:
            free = shutil.disk_usage(self._cache_dir).free
        except OSError:
            free = None
        for _, size, item in sorted(entries):
            if self._cache_protected(item, protect):
                continue
            over_limit = total > self._cache_max_bytes
            low_disk = free is not None and free < CACHE_DISK_RESERVE
            if not over_limit and not low_disk:
                break
            with contextlib.suppress(OSError):
                item.unlink()
            total -= size
            if free is not None:
                free += size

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
        upload_started = 0.0
        upload_spent = 0.0
        retry_value = "audio" if audio else str(height or "")
        pinned: Path | None = None
        cache_key = (
            self._cache_name(session, height, audio)
            if self._cache_enabled and not section else None
        )
        leader_future: asyncio.Future[Path | None] | None = None
        try:
            hint = ""
            if not audio and not section and height and session.info.duration:
                estimate = MediaInfo(
                    url=session.info.url, title=session.info.title,
                    duration=session.info.duration, heights=[height],
                    source=session.info.source,
                )
                if estimate.will_be_too_large(self._settings.max_video_mb):
                    hint = "\n📦 Ролик большой — пришлю его файлом, не в плеере."
            # Одна плашка на всю загрузку: если сообщения ещё нет — создаём
            # и запоминаем его id, чтобы потом заменить на «✅ Готово».
            cached = None if section else self._cache_lookup(session, height, audio)
            download_spent = 0.0
            path: Path | None = None
            if cached is not None:
                # Этот ролик уже скачивали недавно — отправляем готовый файл.
                self._cache_pin(cached)
                pinned = cached
                message_id = await self._safe_render(
                    target, message_id,
                    "⚡ Этот файл уже скачивали недавно — отправляю без ожидания.",
                ) or message_id
                path = cached
            else:
                if cache_key is not None:
                    while path is None:
                        existing = self._inflight.get(cache_key)
                        if existing is not None:
                            shared: Path | None = None
                            if existing.done():
                                if not existing.cancelled():
                                    with contextlib.suppress(Exception):
                                        shared = existing.result()
                            else:
                                message_id = await self._safe_render(
                                    target, message_id,
                                    "⏳ Этот ролик уже скачивается — дождусь готового файла и пришлю…",
                                ) or message_id
                                try:
                                    shared = await asyncio.shield(existing)
                                except asyncio.CancelledError:
                                    raise
                                except Exception:  # noqa: BLE001
                                    shared = None
                            if shared is not None and self._usable_cache_file(shared):
                                self._cache_pin(shared)
                                pinned = shared
                                path = shared
                                break
                            again = self._cache_lookup(session, height, audio)
                            if again is not None:
                                self._cache_pin(again)
                                pinned = again
                                path = again
                                break
                            # Лидер не справился. Возвращаемся к началу цикла:
                            # пока ждали, другой ожидающий мог уже стать
                            # лидером — тогда дождёмся его, а не качаем все разом.
                            if existing.done() and self._inflight.get(cache_key) is existing:
                                self._inflight.pop(cache_key, None)
                            continue
                        # Лидера нет — захватываем роль лидера.
                        leader_future = asyncio.get_running_loop().create_future()
                        self._inflight[cache_key] = leader_future
                        break
                if path is None:
                    queued = self._semaphore.locked()
                    if queued:
                        self._waiting += 1
                        start_text = download_plate(label, None, queued=self._waiting) + hint
                    else:
                        start_text = download_plate(label, None) + hint
                    message_id = await self._safe_render(target, message_id, start_text) or message_id
                    released = False
                    try:
                        async with self._semaphore:
                            if queued:
                                self._waiting = max(0, self._waiting - 1)
                                released = True
                                await self._safe_render(
                                    target, message_id, download_plate(label, None) + hint,
                                )
                            download_started = time.monotonic()
                            path = await self._fetch(
                                session, work, target, message_id, label,
                                height=height, audio=audio, section=section,
                            )
                            download_spent = time.monotonic() - download_started
                    finally:
                        if queued and not released:
                            self._waiting = max(0, self._waiting - 1)
                    if not section:
                        path = self._cache_store(session, height, audio, path)
                        self._cache_pin(path)
                        pinned = path
                    if leader_future is not None and cache_key is not None:
                        # Ждущие получают файл сразу после сохранения в кэш,
                        # не дожидаясь загрузки в MAX у лидера.
                        shared_path = (
                            path if path.parent == self._cache_dir else None
                        )
                        if not leader_future.done():
                            with contextlib.suppress(asyncio.InvalidStateError):
                                leader_future.set_result(shared_path)
                        if self._inflight.get(cache_key) is leader_future:
                            self._inflight.pop(cache_key, None)
                        leader_future = None
            size = path.stat().st_size
            record_event(
                "download-ok", session.url, size=size,
                mode=getattr(self._ytdlp, "last_mode", ""), height=height, audio=audio,
                seconds=round(download_spent, 1),
            )
            too_big = not audio and size > self._settings.max_video_mb * 1024 * 1024
            kind = "audio" if audio else ("file" if too_big else "video")
            await self._safe_render(
                target, message_id,
                f"📤 Отправляю {'файлом' if too_big else 'в MAX'} · {human_size(size)}…",
            )
            upload_started = time.monotonic()
            async with self._upload_semaphore:
                token = await self._api.upload(kind, path, _mime_for(path, audio))
            upload_spent = time.monotonic() - upload_started
            attachment = [{"type": kind, "payload": {"token": token, "name": path.name}}]
            keyboard = [[
                {"type": "callback", "text": "🔁 Другое качество", "payload": f"menu|{session.sid}"},
                {"type": "callback", "text": "🎬 Похожие", "payload": f"rel|{session.sid}"},
            ]]
            send_started = time.monotonic()
            await self._send_attachment_waiting(
                target, message_id, session, attachment, keyboard,
                path=path, audio=audio,
            )
            send_spent = time.monotonic() - send_started
            mb = size / 1024 / 1024
            log.info(
                "Тайминги %s: скачивание %.1f с, upload %.1f с (%.1f МБ, %.2f МБ/с), "
                "отправка %.1f с",
                session.info.title[:60], download_spent, upload_spent, mb,
                mb / upload_spent if upload_spent else 0.0, send_spent,
            )
            record_event(
                "timings", session.url, height=height, audio=audio, mb=round(mb, 1),
                download=round(download_spent, 1), upload=round(upload_spent, 1),
                send=round(send_spent, 1),
                upload_mbps=round(mb / upload_spent, 2) if upload_spent else 0.0,
            )
        except TooLarge as exc:
            log.info("Файл не влез: %s", exc)
            await self._safe_render(
                target, message_id,
                (
                    f"😔 Аудио больше {self._settings.max_audio_mb} МБ — столько MAX не принимает.\n"
                    "Попробуйте другой ролик или откройте его по ссылке."
                    if audio else
                    f"😔 Файл больше {self._settings.max_video_mb} МБ — столько MAX не принимает.\n"
                    "Выберите качество ниже или откройте видео по ссылке."
                ),
                keyboard=[[
                    {"type": "callback", "text": "⬇ Другое качество", "payload": f"quality|{session.sid}"},
                    {"type": "link", "text": "🔗 Открыть", "url": session.url},
                ]],
            )
        except DownloadError as exc:
            log.info("Ошибка скачивания: %s", exc.details or exc)
            record_event(
                "download-fail", session.url, exc,
                height=height, audio=audio,
                mode=getattr(self._ytdlp, "last_mode", ""),
            )
            await self._safe_render(
                target, message_id, f"❌ {html.escape(exc.user_message)}",
                keyboard=[[
                    {"type": "callback", "text": "🔁 Повторить", "payload": f"retry|{session.sid}|{retry_value}"},
                    {"type": "callback", "text": "⬇ Другое качество", "payload": f"quality|{session.sid}"},
                    {"type": "link", "text": "🔗 Открыть", "url": session.url},
                ]],
            )
        except MaxApiError as exc:
            log.warning("MAX не принял файл: %s", exc)
            await self._safe_render(
                target, message_id,
                "❌ MAX отклонил загрузку файла. Попробуйте другое качество или позже.",
                keyboard=[[
                    {"type": "callback", "text": "🔁 Повторить", "payload": f"retry|{session.sid}|{retry_value}"},
                    {"type": "callback", "text": "⬇ Другое качество", "payload": f"quality|{session.sid}"},
                    {"type": "link", "text": "🔗 Открыть", "url": session.url},
                ]],
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Неожиданная ошибка при скачивании")
            await self._safe_render(
                target, message_id, "❌ Что-то пошло не так. Попробуйте ещё раз.",
                keyboard=[[
                    {"type": "callback", "text": "🔁 Повторить", "payload": f"retry|{session.sid}|{retry_value}"},
                    {"type": "callback", "text": "⬇ Другое качество", "payload": f"quality|{session.sid}"},
                    {"type": "link", "text": "🔗 Открыть", "url": session.url},
                ]],
            )
        finally:
            if leader_future is not None:
                if not leader_future.done():
                    with contextlib.suppress(asyncio.InvalidStateError):
                        leader_future.set_result(None)
                if cache_key is not None and self._inflight.get(cache_key) is leader_future:
                    self._inflight.pop(cache_key, None)
            self._cache_unpin(pinned)
            shutil.rmtree(work, ignore_errors=True)

    async def _send_attachment_waiting(
        self,
        target: dict[str, int],
        message_id: str | None,
        session: Session,
        attachment: Sequence[Mapping[str, Any]],
        keyboard: Sequence[Sequence[Mapping[str, Any]]],
        *,
        path: Path | None = None,
        audio: bool = False,
    ) -> None:
        """Отправить вложение, дождавшись обработки файла на стороне MAX.

        MAX кладёт загруженный файл в очередь обработки и на сообщение с ещё
        не готовым вложением отвечает 400 attachment.not.ready. Для видео
        ждём недолго (~30 с): если конвейер MAX не успел, переотправляем тот
        же файл документом (type=file) — он приходит надёжно. Раньше бот ждал
        видео ~6.5 минут и при неудаче присылал только текст без файла.
        """
        kind = attachment[0]["type"]
        token = attachment[0]["payload"]["token"]
        text = build_caption(session)
        delays = VIDEO_READY_DELAYS if kind == "video" else None
        try:
            await self._api.send_attachment(
                kind, token, text=text, keyboard=keyboard,
                ready_delays=delays, **target,
            )
            if message_id:
                # Черновик с прогрессом больше не нужен — убираем подпись.
                with contextlib.suppress(MaxApiError):
                    await self._api.edit_message(message_id, text="✅ Готово")
            return
        except MaxApiError as exc:
            if exc.code != "attachment.not.ready":
                raise
            if path is None or kind == "file":
                log.info("Файл так и не обработался, отправляю текст без вложения")
            else:
                log.info(
                    "Вложение %s не готово за отведённое время — "
                    "переотправляю файл документом",
                    kind,
                )
                try:
                    async with self._upload_semaphore:
                        file_token = await self._api.upload(
                            "file", path, _mime_for(path, audio),
                        )
                    await self._render(
                        target, message_id,
                        "📤 MAX не успел обработать вложение — отправляю файлом…",
                    )
                    await self._api.send_attachment(
                        "file", file_token, text=text, keyboard=keyboard, **target,
                    )
                    if message_id:
                        with contextlib.suppress(MaxApiError):
                            await self._api.edit_message(message_id, text="✅ Готово")
                    return
                except MaxApiError as fallback_exc:
                    log.warning("Отправка файлом тоже не удалась: %s", fallback_exc)
                    await self._render(
                        target, message_id,
                        text + "\n\n⚠️ Файл не удалось отправить в MAX. "
                        "Попробуйте качество ниже.",
                        keyboard=keyboard,
                    )
                    return
        await self._render(
            target, message_id,
            text + "\n\n⚠️ Файл не успел обработаться в MAX. Попробуйте качество ниже.",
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
        if session.info.is_live:
            raise DownloadError(
                "Это прямой эфир — файлом он не скачается. "
                "Откройте ролик по ссылке или подождите окончания трансляции."
            )
        if audio and session.info.duration and session.info.duration > 3600:
            raise DownloadError("Видео длиннее 60 минут — MAX не примет такой аудиофайл.")
        # Не начинаем загрузку, если на диске заведомо не хватит места:
        # сначала освобождаем кэш, затем честно говорим пользователю.
        needed = min(max_bytes, 100 * 1024 * 1024)
        try:
            free = shutil.disk_usage(work).free
        except OSError:
            free = None
        if free is not None and free < needed * 3:
            self._cache_purge()
            try:
                free = shutil.disk_usage(work).free
            except OSError:
                free = None
        if free is not None and free < needed:
            raise DownloadError(
                "На сервере не хватает свободного места для загрузки. "
                "Попробуйте качество ниже или повторите позже."
            )

        # Видео сверх лимита больше не ошибка — оно уйдёт файлом. Поэтому
        # намеренно не пересобираем в меньшем качестве: качаем то, что просили.
        # Аудио сверх лимита бросает TooLarge — его обрабатывает _run_job.
        progress = self._progress_reporter(target, message_id, label)
        return await self._ytdlp.download(
            session.url, work, height=height, max_bytes=max_bytes,
            audio_only=audio, progress=progress, section=section,
        )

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
        key = self._job_key(target, session, audio=False, section=(start, end))
        if not self._launch_job(
            key, target, None, session, height=None, audio=False, section=(start, end),
        ):
            await self._api.send_message(
                **target, text="⏳ Этот фрагмент уже скачивается, подождите…",
            )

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
        # Даже 360p по оценке не влезает — берём его как минимальный
        # разумный вариант: возможно, реальный файл всё же влезет в плеер.
        return WATCH_FALLBACK[-1]

    def _job_key(
        self, target: Mapping[str, int], session: Session, *, audio: bool,
        section: tuple[str, str] | None = None,
    ) -> tuple[int, str, str]:
        user_key = self._user_id(target)
        video_key = session.info.video_id or session.sid
        if audio:
            kind = "audio"
        elif section:
            kind = f"section:{section[0]}-{section[1]}"
        else:
            kind = "video"
        return (user_key, video_key, kind)

    def _launch_job(
        self,
        key: tuple[int, str, str],
        target: dict[str, int],
        message_id: str | None,
        session: Session,
        *,
        height: int | None,
        audio: bool,
        section: tuple[str, str] | None = None,
    ) -> bool:
        """Запустить загрузку, если такая же уже не идёт. False — уже занято."""
        if key in self._active_jobs:
            return False
        # Общий предел активных загрузок: при лавине задач не копим сотни
        # файлов на диске и не выбиваем 512 МБ Render.
        if len(self._active_jobs) >= self._settings.max_active_jobs:
            return False
        # Занимаем ключ синхронно, до создания задачи, чтобы два быстрых
        # нажатия подряд не запустили две загрузки.
        self._active_jobs.add(key)

        async def runner() -> None:
            try:
                await self._run_job(
                    target, message_id, session,
                    height=height, audio=audio, section=section,
                )
            finally:
                self._active_jobs.discard(key)

        self._spawn(runner())
        return True

    def _spawn(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)

        def _done(finished: asyncio.Task[Any]) -> None:
            self._tasks.discard(finished)
            if finished.cancelled():
                return
            try:
                error = finished.exception()
            except asyncio.CancelledError:
                return
            if error is not None and not isinstance(error, DownloadError):
                log.error(
                    "Фоновая задача завершилась с ошибкой: %s",
                    error, exc_info=error,
                )

        task.add_done_callback(_done)

    @staticmethod
    def _clear(directory: Path) -> None:
        for item in directory.iterdir():
            with contextlib.suppress(OSError):
                item.unlink()

    def _progress_reporter(self, target: dict[str, int], message_id: str | None, label: str) -> Any:
        """Обновляет одно и то же сообщение, не чаще раза в PROGRESS_INTERVAL.

        Раньше каждые 7% уходило новое сообщение — чат забивался десятком
        строк. Теперь это одна плашка, которая просто меняет текст.
        Отрицательное значение — сигнал «началась новая попытка»: сбрасываем
        шкалу и показываем, что бот пробует другой источник, а не завис.
        """
        state: dict[str, Any] = {
            "percent": -1.0, "at": 0.0, "message_id": message_id, "attempt": 0,
            "started": time.monotonic(), "total": 0, "speed": 0.0, "eta": 0,
            "lock": asyncio.Lock(),
        }

        def plate(
            percent: float | None, *, attempt: int, stage: str = "",
        ) -> str:
            return download_plate(
                label, percent, elapsed=time.monotonic() - state["started"],
                attempt=attempt, total_bytes=int(state["total"]),
                speed_bps=float(state["speed"]), eta=int(state["eta"]),
                stage=stage,
            )

        def force(text: str) -> None:
            state["at"] = time.monotonic()
            self._spawn(self._render_progress(target, state, text))

        def report(value: Any) -> None:
            stage = ""
            if isinstance(value, DownloadProgress):
                percent = float(value.percent)
                if value.total_bytes:
                    state["total"] = value.total_bytes
                if value.speed_bps:
                    state["speed"] = value.speed_bps
                if value.eta:
                    state["eta"] = value.eta
                stage = value.stage
            else:
                percent = float(value)
            if percent < 0:
                state["attempt"] += 1
                state["percent"] = -1.0
                state["started"] = time.monotonic()
                state["total"] = 0
                state["speed"] = 0.0
                state["eta"] = 0
                if state["attempt"] == 1:
                    return  # первая попытка и так показана в стартовом сообщении
                force(
                    f"🔄 Скачиваю {label}: пробую другой источник…"
                    f" · попытка {state['attempt']}"
                )
                return
            now = time.monotonic()
            if stage == "postprocess":
                force(plate(100.0, attempt=state["attempt"], stage="postprocess"))
                return
            if percent + 1.0 < state["percent"]:
                # Прогресс пошёл назад (новый файл/фрагмент) — показываем сразу.
                state["percent"] = percent
                force(plate(percent, attempt=state["attempt"]))
                return
            if now - state["at"] < PROGRESS_INTERVAL:
                return
            if percent < 99.5 and percent - state["percent"] < PROGRESS_STEP:
                return
            state["percent"] = percent
            state["at"] = now
            self._spawn(
                self._render_progress(
                    target, state, plate(percent, attempt=state["attempt"]),
                )
            )

        return report

    async def _render_progress(
        self, target: dict[str, int], state: dict[str, Any], text: str,
    ) -> None:
        """Правит плашку прогресса на месте, а не плодит сообщения."""
        lock = state.get("lock")
        if lock is None:
            lock = asyncio.Lock()
            state["lock"] = lock
        async with lock:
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
    ) -> str | None:
        """Правит сообщение на месте или шлёт новое. Возвращает id сообщения."""
        if message_id:
            try:
                await self._api.edit_message(message_id, text=text, attachments=attachments, keyboard=keyboard)
                return message_id
            except MaxApiError as exc:
                log.info("edit_message не удался (%s), отправляю новое сообщение", exc)
        message = await self._api.send_message(
            **target, text=text, attachments=attachments, keyboard=keyboard,
        )
        mid = (message.get("body") or {}).get("mid") if isinstance(message, Mapping) else None
        return str(mid) if mid else None

    async def _safe_render(
        self, target: dict[str, int], message_id: str | None, text: str, **kwargs: Any,
    ) -> str | None:
        try:
            return await self._render(target, message_id, text, **kwargs)
        except MaxApiError as exc:
            log.info("Не удалось обновить сообщение: %s", exc)
            return message_id

    async def _send_start(self, target: dict[str, int]) -> None:
        await self._api.send_message(
            **target,
            text=start_text(self._settings.max_video_mb),
            keyboard=hint_keyboard(),
        )

    async def _send_find(self, target: dict[str, int]) -> None:
        user_id = self._user_id(target)
        recent = self._store.recent_searches(user_id, limit=4)
        lines = [
            "🔎 <b>Найти</b>",
            "",
            "Тренды по категориям, Shorts или поиск по названию. "
            "Пришлите ссылку на <b>плейлист</b> YouTube — покажу его ролики лентой.",
        ]
        rows = find_keyboard()
        if recent:
            lines.extend(["", "Недавние запросы: " + ", ".join(f"«{html.escape(q)}»" for q in recent)])
            # Недавние запросы — сразу кнопками: повторный поиск в один тап.
            query_rows = [
                [{
                    "type": "callback",
                    "text": f"🔍 {_short_button(q, 30)}",
                    "payload": f"rq|{quote(q, safe='')}",
                }]
                for q in recent
            ]
            rows = rows[:-1] + query_rows + rows[-1:]
        await self._api.send_message(
            **target,
            text=fit_lines(lines, TEXT_LIMIT),
            keyboard=rows,
        )

    async def _send_search_prompt(self, target: dict[str, int]) -> None:
        await self._api.send_message(
            **target,
            text="🔍 <b>Поиск</b>\n\nНапишите название видео — покажу ленту результатов.",
            keyboard=[[
                {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ]],
        )

    async def _send_settings(self, target: dict[str, int], *, edit_message_id: str | None = None) -> None:
        user_id = self._user_id(target)
        quality = self._store.quality(user_id)
        notify = self._store.notify(user_id)
        lines = [
            "⚙️ <b>Настройки</b>",
            "",
            f"Качество по умолчанию: <b>{quality}p</b>",
            "Оно подставляется в «⬇ Скачать» и запоминается после выбора.",
            "",
            f"Уведомления о новых видео: <b>{'включены' if notify else 'выключены'}</b>",
        ]
        rows: list[list[dict[str, Any]]] = []
        buttons = [
            {"type": "callback", "text": ("✓ " if value == quality else "") + f"{value}p",
             "payload": f"setquality|{value}"}
            for value in QUALITIES
        ]
        rows.extend(buttons[index:index + 3] for index in range(0, len(buttons), 3))
        rows.append([{
            "type": "callback",
            "text": f"🔔 Уведомления: {'вкл' if notify else 'выкл'}",
            "payload": "notify",
        }])
        rows.append([{"type": "callback", "text": "🧠 Мои интересы", "payload": "interests"}])
        rows.append([
            {"type": "callback", "text": "← Назад", "payload": "goto|library"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._render(
            target, edit_message_id, fit_lines(lines, TEXT_LIMIT), keyboard=rows,
        )

    async def _send_interests(self, target: dict[str, int], *, edit_message_id: str | None = None) -> None:
        user_id = self._user_id(target)
        interests = self._store.interests(user_id, limit=20)
        lines = [
            "🧠 <b>Мои интересы</b>",
            "",
            "Я запоминаю каналы и темы по лайкам, сохранениям, просмотрам и поиску. "
            "Нажмите ❌, чтобы убрать.",
        ]
        rows: list[list[dict[str, Any]]] = []
        if interests:
            lines.append("")
            for kind, value, _weight in interests:
                icon = "📺" if kind == "channel" else "🏷"
                lines.append(f"{icon} {html.escape(value)}")
                rows.append([{
                    "type": "callback",
                    "text": f"❌ {_short_button(value, 28)}",
                    "payload": f"uninterest|{kind}|{value}",
                }])
            rows.append([{"type": "callback", "text": "🗑 Сбросить интересы", "payload": "clearinterests"}])
        else:
            lines.extend(["", "Пока пусто — лайкайте и сохраняйте видео, я запомню."])
        hidden_count = len(self._store.hidden(user_id, limit=30))
        hidden_label = f"👁 Скрытые ({hidden_count})" if hidden_count else "👁 Скрытые"
        rows.append([{"type": "callback", "text": hidden_label, "payload": "hiddenlist"}])
        rows.append([
            {"type": "callback", "text": "← Назад", "payload": "goto|settings"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._render(
            target, edit_message_id, fit_lines(lines, TEXT_LIMIT), keyboard=rows,
        )

    async def _send_hidden(
        self, target: dict[str, int], *, edit_message_id: str | None = None,
    ) -> None:
        """Список скрытых роликов и каналов с кнопкой «Вернуть»."""
        user_id = self._user_id(target)
        hidden = self._store.hidden(user_id, limit=30)
        lines = [
            "🙈 <b>Скрытые</b>",
            "",
            "Эти ролики и каналы реже показываются в ленте. "
            "Нажмите «↩ Вернуть», чтобы вернуть их обратно.",
        ]
        rows: list[list[dict[str, Any]]] = []
        if hidden:
            lines.append("")
            for kind, value in hidden:
                if kind == "video":
                    shown = self._titles.get(value) or f"Ролик {value}"
                    icon = "🎬"
                else:
                    shown = value
                    icon = "📺"
                lines.append(f"{icon} {html.escape(shown)}")
                rows.append([{
                    "type": "callback",
                    "text": f"↩ Вернуть: {_short_button(shown, 28)}",
                    "payload": f"unhide|{kind}|{value}",
                }])
            rows.append([{
                "type": "callback", "text": "🗑 Сбросить все скрытые",
                "payload": "clearhidden",
            }])
        else:
            lines.extend(["", "Пока ничего не скрыто."])
        rows.append([
            {"type": "callback", "text": "← Мои интересы", "payload": "interests"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._safe_render(
            target, edit_message_id, fit_lines(lines, TEXT_LIMIT), keyboard=rows,
        )

    async def _send_notint_choice(self, target: dict[str, int], session: Session) -> None:
        """«Не интересно»: сначала спросить, что скрыть — ролик или канал."""
        title = _short_button(session.info.title, 40)
        channel = _short_button(session.info.uploader or "канал", 28)
        rows: list[list[dict[str, Any]]] = [
            [{
                "type": "callback",
                "text": "🎬 Скрыть только этот ролик",
                "payload": f"notintv|{session.sid}",
            }],
        ]
        if session.info.uploader:
            rows.append([{
                "type": "callback",
                "text": f"📺 Скрыть канал «{channel}»",
                "payload": f"notintc|{session.sid}",
            }])
        rows.append([
            {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._api.send_message(
            **target,
            text=(
                "🚫 <b>Не интересно</b>\n\n"
                f"Что скрыть?\n\n<b>{html.escape(title)}</b>"
            ),
            keyboard=rows,
        )

    async def _edit_sub_callback(
        self,
        callback_id: str,
        message: Mapping[str, Any],
        channel_id: str,
        subscribed: bool,
        note: str,
    ) -> None:
        """Одно уведомление + сразу меняет кнопку подписки в том же сообщении."""
        body = (message.get("body") or {}) if isinstance(message, Mapping) else {}
        text = str(body.get("text") or "")
        format_name = str(body.get("format") or "html")
        other: list[dict[str, Any]] = []
        keyboard: list[list[dict[str, Any]]] | None = None
        for att in body.get("attachments") or []:
            if not isinstance(att, Mapping):
                continue
            if att.get("type") == "inline_keyboard":
                payload = att.get("payload") or {}
                rows = payload.get("buttons") if isinstance(payload, Mapping) else None
                if isinstance(rows, list):
                    new_rows: list[list[dict[str, Any]]] = []
                    for row in rows:
                        new_row = []
                        for button in row if isinstance(row, list) else []:
                            if not isinstance(button, Mapping):
                                continue
                            item = dict(button)
                            if str(item.get("payload") or "").startswith(f"sub|{channel_id}"):
                                item["text"] = "✅ Вы подписаны" if subscribed else "➕ Подписаться"
                            new_row.append(item)
                        if new_row:
                            new_rows.append(new_row)
                    keyboard = new_rows
            else:
                other.append(dict(att))
        if callback_id and keyboard is not None and text:
            try:
                await self._api.answer_callback(
                    callback_id,
                    text=text, attachments=other, keyboard=keyboard,
                    notification=note, fmt=format_name,
                )
                return
            except MaxApiError as exc:
                log.info("Не удалось обновить кнопку подписки (%s)", exc)
        await self._notify_callback(callback_id, note)

    async def _send_more(self, target: dict[str, int], session: Session) -> None:
        source = session.info.source or detect_source(session.url)
        youtube = source == "youtube"
        links: list[dict[str, Any]] = []
        url = safe_url(watch_url(session)) or safe_url(session.url)
        if url:
            links.append({"type": "link", "text": "🔗 Открыть ссылку", "url": url})
        rows: list[list[dict[str, Any]]] = []
        if youtube:
            # Комментарии, канал и похожие есть только у YouTube; у VK/Rutube
            # эти кнопки вели бы в пустые экраны, поэтому не показываем их.
            rows.append([
                {"type": "callback", "text": "💬 Комментарии", "payload": f"cm|{session.sid}"},
                {"type": "callback", "text": "📺 Канал", "payload": f"chan|{session.sid}"},
            ])
        second = [{"type": "callback", "text": "✂ Фрагмент", "payload": f"cut|{session.sid}"}]
        if youtube:
            second.append(
                {"type": "callback", "text": "🎬 Похожие", "payload": f"rel|{session.sid}"},
            )
        rows.append(second)
        third = list(links) + [{"type": "callback", "text": "🚫 Не интересно", "payload": f"notint|{session.sid}"}]
        rows.append(third)
        playlist = playlist_link(session.url)
        if playlist:
            rows.append([{
                "type": "callback", "text": "📃 Весь плейлист",
                "payload": f"pl|{quote(playlist, safe='')}|1",
            }])
        rows.append([
            {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._api.send_message(
            **target,
            text=f"⋯ <b>Ещё</b>\n\n{html.escape(session.info.title)}",
            keyboard=rows,
        )

    async def _send_quality(self, target: dict[str, int], session: Session) -> None:
        info = session.info
        user_id = self._user_id(target)
        current = self._store.quality(user_id)
        limit_mb = self._settings.max_video_mb
        heights = pick_heights(info.heights) or list(QUALITIES[:4])
        lines = [
            "⬇ <b>Выберите качество</b>",
            "",
            f"✓ — качество по умолчанию ({current}p). Размер примерный, лимит MAX — {limit_mb} МБ.",
        ]
        rows: list[list[dict[str, Any]]] = []
        buttons: list[dict[str, Any]] = []
        for height in heights:
            size = estimated_size_mb(info, height)
            note = f" · ~{size} МБ" if size else ""
            buttons.append({
                "type": "callback",
                "text": ("✓ " if height == current else "") + f"{height}p{note}",
                "payload": f"dl|{session.sid}|{height}",
            })
        rows.extend(buttons[index:index + 2] for index in range(0, len(buttons), 2))
        rows.append([{"type": "callback", "text": "🎵 Скачать MP3", "payload": f"au|{session.sid}"}])
        rows.append([
            {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._api.send_message(
            **target,
            text=fit_lines(lines, TEXT_LIMIT),
            keyboard=rows,
        )

    # --- тренды, shorts, библиотека, комментарии, канал -----------------------

    async def _send_trending(
        self, target: dict[str, int], category: str, *, page: int,
        edit_message_id: str | None = None,
    ) -> None:
        """Тренды/категория: чипы категорий + карточная лента с пагинацией."""
        self._remember(self._user_id(target), "category", category=category)
        title = CATEGORY_TITLES.get(category) or CATEGORY_TITLES["all"]
        items = await self._catalog.trending(category, limit=FEED_PAGE_SIZE, page=page)
        if not items:
            await self._safe_render(
                target, edit_message_id,
                f"😔 {title}: не удалось получить ленту. Попробуйте позже.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        header = title if page == 1 else f"{title} · стр. {page}"
        await self._send_feed(
            target, items, title=f"<b>{header}</b>",
            footer=self._trend_footer(category, page, bool(items)),
            chips=CATEGORY_ORDER, active_chip=category, back="find",
            edit_message_id=edit_message_id,
        )

    def _trend_footer(self, category: str, page: int, has_items: bool) -> list[list[dict[str, Any]]]:
        back_payload = f"trendpage|{category}|{page - 1}" if page > 1 else "goto|find"
        return [[
            {"type": "callback", "text": "← Назад", "payload": back_payload},
            {"type": "callback", "text": "Ещё →", "payload": f"trendpage|{category}|{page + 1}"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ]]

    async def _send_shorts(
        self, target: dict[str, int], *, edit_message_id: str | None = None,
    ) -> None:
        items = await self._catalog.shorts("", limit=FEED_PAGE_SIZE)
        if not items:
            await self._safe_render(
                target, edit_message_id,
                "⚡ Shorts сейчас не отвечают — попробуйте позже.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        await self._send_feed(
            target, items, title="<b>⚡ Shorts</b>", back="find",
            footer=[[
                {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ]],
            edit_message_id=edit_message_id,
        )

    async def _send_library(self, target: dict[str, int]) -> None:
        user_id = self._user_id(target)
        stats = self._store.stats(user_id)
        lines = [
            "📚 <b>Моё</b>",
            "",
            "История, сохранённое, подписки, статистика и настройки — всё в одном месте.",
        ]
        counters = []
        if stats["history"]:
            counters.append(f"🕘 {stats['history']}")
        if stats["saved"]:
            counters.append(f"💾 {stats['saved']}")
        if stats["liked"]:
            counters.append(f"❤️ {stats['liked']}")
        if stats["subs"]:
            counters.append(f"📺 {stats['subs']}")
        if counters:
            lines.append("Сейчас: " + " · ".join(counters))
        await self._api.send_message(
            **target,
            text=fit_lines(lines, TEXT_LIMIT),
            keyboard=[
                [{"type": "callback", "text": "🕘 История", "payload": "lib|history"},
                 {"type": "callback", "text": "💾 Позже", "payload": "lib|saved"}],
                [{"type": "callback", "text": "❤ Понравившиеся", "payload": "lib|liked"},
                 {"type": "callback", "text": "📺 Подписки", "payload": "lib|subs"}],
                [{"type": "callback", "text": "📊 Статистика", "payload": "stats"},
                 {"type": "callback", "text": "⚙️ Настройки", "payload": "settings"}],
                [{"type": "callback", "text": "🧠 Мои интересы", "payload": "interests"}],
                [{"type": "callback", "text": "🏠 Меню", "payload": "home"}],
            ],
        )

    async def _send_stats(
        self, target: dict[str, int], *, edit_message_id: str | None = None,
    ) -> None:
        """Личная статистика: сколько смотрено, сохранено и что нравится."""
        user_id = self._user_id(target)
        stats = self._store.stats(user_id)
        channels = self._store.top_channels(user_id, limit=3)
        categories = self._store.top_categories(user_id, limit=3)
        lines = ["📊 <b>Ваша статистика</b>", ""]
        has_data = any(
            stats[key] for key in ("history", "saved", "liked", "subs", "searches")
        )
        if not has_data:
            lines.append(
                "Пока пусто. Посмотрите пару роликов и лайкните то, что понравилось, — "
                "здесь появится ваша картина вкусов."
            )
        else:
            watched = human_duration(stats["seconds"])
            history_line = f"🕘 В истории: <b>{stats['history']}</b>"
            if watched:
                history_line += f" · {watched}"
            lines.append(history_line)
            lines.append(
                f"💾 В «Позже»: <b>{stats['saved']}</b> · "
                f"❤️ Понравилось: <b>{stats['liked']}</b>"
            )
            lines.append(
                f"📺 Подписок: <b>{stats['subs']}</b> · 🔍 Поисков: {stats['searches']}"
            )
            if stats["downloads"]:
                lines.append(f"⬇️ Скачиваний и просмотров: {stats['downloads']}")
            if channels:
                lines.extend(["", "<b>Любимые каналы</b>"])
                for name, _weight in channels:
                    lines.append(f"📺 {html.escape(name)}")
            if categories:
                titles = [
                    CATEGORY_TITLES.get(value, value) for value, _weight in categories
                ]
                lines.extend([
                    "",
                    "<b>Любимые темы:</b> " + ", ".join(html.escape(item) for item in titles),
                ])
        rows = [
            [
                {"type": "callback", "text": "🕘 История", "payload": "lib|history"},
                {"type": "callback", "text": "❤ Понравившиеся", "payload": "lib|liked"},
            ],
            [
                {"type": "callback", "text": "← Назад", "payload": "goto|library"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ],
        ]
        await self._safe_render(
            target, edit_message_id, fit_lines(lines, TEXT_LIMIT), keyboard=rows,
        )

    async def _send_playlist(
        self, target: dict[str, int], url: str, *, page: int = 1,
        edit_message_id: str | None = None,
    ) -> None:
        """Плейлист YouTube лентой с листанием: «Ещё →» показывает продолжение."""
        page = max(1, page)
        items = await self._catalog.playlist(url, limit=FEED_PAGE_SIZE, page=page)
        if not items:
            await self._safe_render(
                target, edit_message_id,
                "😔 Не удалось открыть плейлист — возможно, он приватный или пустой.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|home"},
                    {"type": "link", "text": "🔗 Открыть", "url": url},
                ]],
            )
            return
        encoded = quote(url, safe="")
        title = "📃 <b>Плейлист</b>" if page == 1 else f"📃 <b>Плейлист</b> · стр. {page}"
        footer = [[
            {
                "type": "callback",
                "text": "← Назад" if page == 1 else "← Пред.",
                "payload": "goto|home" if page == 1 else f"pl|{encoded}|{page - 1}",
            },
            {
                "type": "callback", "text": "Ещё →",
                "payload": f"pl|{encoded}|{page + 1}",
            },
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ]]
        await self._send_feed(
            target, items, title=title, back="home", footer=footer,
            edit_message_id=edit_message_id,
        )

    async def _send_subscriptions(
        self, target: dict[str, int], user_id: int, *,
        edit_message_id: str | None = None,
    ) -> None:
        subs = self._store.subscriptions(user_id)
        if not subs:
            await self._safe_render(
                target, edit_message_id,
                "📺 <b>Подписки</b>\n\nПока пусто — откройте канал на карточке видео и нажмите «Подписаться».",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|library"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        lines = ["📺 <b>Подписки</b>", "", "Нажмите на канал, чтобы открыть его видео. ❌ — отписаться."]
        rows: list[list[dict[str, Any]]] = []
        for channel_id, title in subs[:10]:
            shown = title or channel_id
            rows.append([
                {"type": "callback", "text": f"📺 {_short_button(shown, 30)}", "payload": f"chid|{channel_id}"},
                {"type": "callback", "text": "❌", "payload": f"sub|{channel_id}|{title}"},
            ])
        rows.append([
            {"type": "callback", "text": "← Назад", "payload": "goto|library"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ])
        await self._safe_render(
            target, edit_message_id, fit_lines(lines, TEXT_LIMIT), keyboard=rows,
        )

    async def _send_channel_id(
        self, target: dict[str, int], channel_id: str, title: str = "",
        *, edit_message_id: str | None = None,
    ) -> None:
        user_id = self._user_id(target)
        items = await self._catalog.channel(channel_id, limit=FEED_PAGE_SIZE)
        if not items:
            await self._safe_render(
                target, edit_message_id,
                f"📺 Не удалось открыть канал {html.escape(title or channel_id)}.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|lib|subs"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        shown = title or (items[0].uploader if items else "") or channel_id
        subscribed = self._store.is_subscribed(user_id, channel_id)
        footer: list[list[dict[str, Any]]] = [
            [{
                "type": "callback",
                "text": "✅ Вы подписаны" if subscribed else "➕ Подписаться",
                "payload": f"sub|{channel_id}|{shown}",
            }],
            [
                {"type": "callback", "text": "← Назад", "payload": "goto|lib|subs"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ],
        ]
        await self._send_feed(
            target, items, title=f"<b>📺 {html.escape(shown)}</b>",
            footer=footer, back="lib|subs", edit_message_id=edit_message_id,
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
                text=f"<b>{title}</b>\n\nПока пусто — откройте любое видео.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|library"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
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
        summary = library_summary(rows)
        heading = f"<b>{title}</b>"
        if summary:
            heading += f"\n<i>{html.escape(summary)}</i>"
        footer: list[list[dict[str, Any]]] = [
            [
                {"type": "callback", "text": "← Назад", "payload": "goto|library"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ]
        ]
        if kind == "history":
            footer.insert(0, [{"type": "callback", "text": "🗑 Очистить историю", "payload": "clearhistory"}])
        await self._send_feed(
            target, items, title=heading, footer=footer, back="library",
        )

    async def _send_comments(self, target: dict[str, int], session: Session) -> None:
        source = session.info.source or detect_source(session.url)
        video_id = (
            session.info.video_id or youtube_video_id(session.url)
            if source == "youtube" else None
        )
        if source != "youtube" or not video_id:
            await self._api.send_message(**target, text="💬 Для этого источника комментариев нет.")
            return
        try:
            items = await self._catalog.comments(f"https://www.youtube.com/watch?v={video_id}")
        except DownloadError as exc:
            record_event("comments-fail", session.url, exc)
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

    async def _send_channel(
        self, target: dict[str, int], session: Session, *,
        edit_message_id: str | None = None,
    ) -> None:
        """Свежие видео канала карточки + кнопка подписки."""
        info = session.info
        channel_id = info.channel_id or ("@" + re.sub(r"\s+", "", info.uploader) if info.uploader else "")
        items = await self._catalog.channel(channel_id, limit=FEED_PAGE_SIZE) if channel_id else []
        if not items:
            await self._safe_render(
                target, edit_message_id,
                f"📺 Не удалось открыть канал {html.escape(info.uploader or '')}.",
                keyboard=[[
                    {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        channel_key = info.channel_id or channel_id
        user_id = self._user_id(target)
        subscribed = self._store.is_subscribed(user_id, channel_key)
        await self._send_feed(
            target, items, title=f"<b>📺 {html.escape(info.uploader or 'Канал')}</b>",
            footer=[
                [{
                    "type": "callback",
                    "text": "✅ Вы подписаны" if subscribed else "➕ Подписаться",
                    "payload": f"sub|{channel_key}|{info.uploader or ''}",
                }],
                [
                    {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ],
            ],
            edit_message_id=edit_message_id,
        )

    # --- персональная лента -------------------------------------------------

    async def _personal_items(self, user_id: int) -> tuple[list[MediaInfo], list[str]]:
        cached = self._personal_cache.get(user_id)
        if cached and cached[0] > time.monotonic():
            return cached[1], cached[2]
        seen_list = self._personal_seen.setdefault(user_id, [])
        self._trim_personal()
        seen = set(seen_list)
        variation = self._personal_turn.get(user_id, 0)
        items, reasons = await collect_personal(
            self._store, self._catalog, self._ytdlp, user_id,
            limit=FEED_PAGE_SIZE, exclude=seen, variation=variation,
        )
        if not items and seen:
            # Показали уже всё, что есть: начинаем круг заново.
            seen_list.clear()
            items, reasons = await collect_personal(
                self._store, self._catalog, self._ytdlp, user_id,
                limit=FEED_PAGE_SIZE, variation=variation,
            )
        for item in items:
            key = item.video_id or item.url
            if key and key not in seen_list:
                seen_list.append(key)
        del seen_list[:-200]
        self._personal_cache.pop(user_id, None)
        self._personal_cache[user_id] = (
            time.monotonic() + PERSONAL_TTL, items, reasons,
        )
        self._trim_personal()
        return items, reasons

    async def _send_personal(
        self, target: dict[str, int], *, edit_message_id: str | None = None,
    ) -> None:
        user_id = self._user_id(target)
        try:
            items, reasons = await self._personal_items(user_id)
        except Exception:  # noqa: BLE001
            log.exception("Не удалось собрать персональную ленту")
            items, reasons = [], []
        if not items:
            await self._safe_render(
                target, edit_message_id,
                "😔 Не удалось собрать ленту. Попробуйте позже или откройте тренды.",
                keyboard=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|home"},
                    {"type": "callback", "text": "🔥 Тренды", "payload": "trend|all"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        has_signals = bool(
            self._store.interests(user_id)
            or self._store.subscriptions(user_id)
            or self._store.recent_searches(user_id)
        )
        title = "<b>▶ Для вас</b>"
        if not has_signals:
            title += (
                "\n<i>Показываю популярное. Смотрите, лайкайте и сохраняйте — "
                "запомню, что вам нравится.</i>"
            )
        await self._send_feed(
            target, items, title=title, back="home", reasons=reasons,
            footer=[[
                {"type": "callback", "text": "← Назад", "payload": "goto|home"},
                {"type": "callback", "text": "🔄 Обновить", "payload": "refreshforyou"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ]],
            edit_message_id=edit_message_id,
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
        back: str = "home",
        reasons: list[str] | None = None,
        edit_message_id: str | None = None,
    ) -> None:
        """Лента: обложка первого ролика + список + кнопки с названиями роликов.

        Вместо безликих «1», «2», «3» у каждой кнопки есть название и
        длительность, а снизу — единые «← Назад · Ещё → · 🏠 Меню».
        Если передан edit_message_id, лента заменяет сообщение «Загружаю…».
        """
        if not items:
            await self._safe_render(
                target, edit_message_id, title,
                keyboard=[[
                    {"type": "callback", "text": "🔍 Поиск", "payload": "search"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
            )
            return
        feed_id = uuid.uuid4().hex[:10]
        context = FeedContext(
            items=list(items), title=title, back=back, footer=footer,
            chips=chips, active_chip=active_chip, reasons=list(reasons or []),
        )
        self._feeds[feed_id] = context
        while len(self._feeds) > 100:
            self._feeds.pop(next(iter(self._feeds)), None)
        await self._render_feed(target, context, feed_id, edit_message_id=edit_message_id)

    async def _render_feed(
        self, target: dict[str, int], context: FeedContext, feed_id: str,
        *, edit_message_id: str | None = None,
    ) -> None:
        items = context.items
        if not items:
            await self._safe_render(
                target, edit_message_id, context.title,
                keyboard=[[{"type": "callback", "text": "🏠 Меню", "payload": "home"}]],
            )
            return
        first = items[0]
        now = time.time()
        self._gc(now)
        for index, item in enumerate(items, start=1):
            key = f"{feed_id}{index:02d}"
            self._sessions[key] = Session(sid=key, url=item.url, info=item, created=now)
            self._parents[key] = f"feed|{feed_id}"
            if item.video_id and item.title:
                self._remember_title(item.video_id, item.title)

        lines = [context.title, ""]
        for index, item in enumerate(items, start=1):
            meta = " · ".join(
                value
                for value in (human_duration(item.duration), human_views(item.view_count))
                if value
            )
            channel = f" — {html.escape(item.uploader)}" if item.uploader else ""
            suffix = f"  <i>{meta}</i>" if meta else ""
            lines.append(f"<b>{index}.</b> {html.escape(item.title)}{channel}{suffix}")
            if index - 1 < len(context.reasons) and context.reasons[index - 1]:
                lines.append(f"<i>{html.escape(context.reasons[index - 1])}</i>")
            link = safe_url(item.url)
            label = html.escape(f"youtube.com/watch?v={item.video_id}" if item.video_id else item.url)
            if link:
                lines.append(f'<a href="{link}">{label}</a>')
            lines.append("")

        rows: list[list[dict[str, Any]]] = []
        if context.chips:
            for chunk_start in range(0, len(context.chips), 3):
                chunk = context.chips[chunk_start:chunk_start + 3]
                rows.append([
                    {
                        "type": "callback",
                        "text": ("✓ " if chip == context.active_chip else "")
                                + CATEGORY_TITLES.get(chip, chip),
                        "payload": f"trend|{chip}",
                    }
                    for chip in chunk
                ])
        for index, item in enumerate(items, start=1):
            duration = human_duration(item.duration)
            label = f"{index} · {_short_button(item.title, 26)}"
            if duration:
                label += f" · {duration}"
            rows.append([{
                "type": "callback",
                "text": _short_button(label, 44),
                "payload": f"menu|{feed_id}{index:02d}",
            }])
        if context.footer is not None:
            rows.extend([list(row) for row in context.footer])
        else:
            rows.append([
                {"type": "callback", "text": "← Назад", "payload": f"goto|{context.back}"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ])
        if first.thumbnail and not edit_message_id:
            with contextlib.suppress(MaxApiError):
                await self._api.send_message(
                    **target,
                    text=fit_lines([context.title], COVER_CAPTION_LIMIT),
                    attachments=[{"type": "image", "payload": {"url": first.thumbnail}}],
                )
        await self._safe_render(
            target, edit_message_id, fit_lines(lines), keyboard=rows,
        )

    async def _send_recommendations(
        self, target: dict[str, int], session: Session, *,
        edit_message_id: str | None = None,
    ) -> None:
        """«Похожие»: лента рекомендаций YouTube для текущего ролика."""
        source = session.info.source or detect_source(session.url)
        video_id = (
            youtube_video_id(session.info.webpage_url or session.url)
            if source == "youtube" else None
        )
        if source != "youtube" or not video_id:
            await self._safe_render(
                target, edit_message_id, "Для этого источника рекомендаций нет.",
            )
            return
        try:
            items = await collect_similar(
                self._store, self._catalog, self._ytdlp,
                self._user_id(target),
                video_id=video_id,
                title=session.info.title,
                uploader=session.info.uploader,
                limit=FEED_PAGE_SIZE,
            )
        except DownloadError as exc:
            items = []
            log.info("Рекомендации не получены: %s", exc.details or exc)
        except Exception:  # noqa: BLE001
            items = []
            log.exception("Не удалось собрать похожие видео")
        title = f"🎬 Похожее на «{html.escape(session.info.title)}»" if items else (
            "😔 Похожие видео не нашлись. Попробуйте поиск по названию:"
        )
        await self._send_feed(
            target, items, title=title,
            footer=[[
                {"type": "callback", "text": "← Карточка", "payload": f"menu|{session.sid}"},
                {"type": "callback", "text": "🏠 Меню", "payload": "home"},
            ]],
            edit_message_id=edit_message_id,
        )

    async def _search(self, target: dict[str, int], query: str) -> None:
        """Поиск по названию: yt-dlp ytsearch, в ответ — та же лента."""
        query = " ".join(query.split())[:120]
        if not query:
            await self._send_search_prompt(target)
            return
        user_id = self._user_id(target)
        pending_key = (user_id, query.lower())
        if pending_key in self._pending_searches:
            with contextlib.suppress(MaxApiError):
                await self._api.send_message(
                    **target,
                    text=f"⏳ Уже ищу «{html.escape(query)}», подождите…",
                )
            return
        self._pending_searches.add(pending_key)
        progress_id = await self._loading(target, f"⏳ Ищу «{html.escape(query)}»…")
        try:
            if user_id:
                self._remember(user_id, "search", query=query)
            try:
                items = await self._catalog.search(query, limit=FEED_PAGE_SIZE)
            except DownloadError as exc:
                log.info("Поиск не удался: %s", exc.details or exc)
                await self._safe_render(
                    target, progress_id,
                    f"😔 Поиск не удался: {html.escape(exc.user_message)}",
                    keyboard=[[
                        {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                        {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                    ]],
                )
                return
            title = (
                f"🔍 Результаты: <b>{html.escape(query)}</b>"
                if items
                else f"😔 По запросу «{html.escape(query)}» ничего не нашлось."
            )
            await self._send_feed(
                target, items, title=title, query=query, back="find",
                footer=[[
                    {"type": "callback", "text": "← Назад", "payload": "goto|find"},
                    {"type": "callback", "text": "🏠 Меню", "payload": "home"},
                ]],
                edit_message_id=progress_id,
            )
        finally:
            self._pending_searches.discard(pending_key)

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
            self._parents.pop(sid, None)
        while len(self._sessions) > SESSION_LIMIT:
            oldest = min(self._sessions.values(), key=lambda item: item.created)
            self._sessions.pop(oldest.sid, None)
            self._parents.pop(oldest.sid, None)
        # Ссылки «Назад» и последняя карточка не должны переживать сессии.
        if len(self._parents) > len(self._sessions):
            self._parents = {
                sid: parent for sid, parent in self._parents.items() if sid in self._sessions
            }
        if len(self._last_session) > 500:
            self._last_session = {
                uid: sid for uid, sid in self._last_session.items() if sid in self._sessions
            }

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
    proxy = settings.proxy
    # На Render адрес хостинга часто упирается в «Sign in to confirm you're
    # not a bot». Поднимаем локальный WARP-прокси (usque), как в популярных
    # ботах, и пускаем трафик YouTube через него. Если не вышло — напрямую.
    if not proxy and not settings.proxy_pool and warp_egress.enabled():
        try:
            proxy = warp_egress.ensure_proxy(settings.work_dir)
        except Exception as exc:  # noqa: BLE001
            log.warning("WARP-прокси не поднялся: %s", exc)
            proxy = None
    # PO Token (bgutil): без Node.js, один бинарник + плагин для yt-dlp.
    # Как у других ботов (reclip, waqqad): WARP + PO Token + Deno/EJS.
    pot_url: str | None = None
    pot_plugin_dir = None
    if pot_provider.enabled():
        try:
            pot_url, pot_plugin_dir = pot_provider.ensure_provider(settings.work_dir)
        except Exception as exc:  # noqa: BLE001
            log.warning("PO Token провайдер не поднялся: %s", exc)
    return YtDlp(
        settings.ytdlp,
        proxy=proxy,
        proxy_pool=settings.proxy_pool,
        cookies=settings.cookies,
        cookies_from_browser=settings.cookies_from_browser,
        pot_url=pot_url,
        pot_plugin_dir=pot_plugin_dir,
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
        ka = keepalive.configured()
        if ka:
            url, interval = ka
            bot._spawn(keepalive.keep_alive_loop(url, interval))
            log.info("Keep-alive включён: %s каждые %.0f с", url, interval)
        await bot.run_forever()


def main() -> None:
    load_dotenv(Path(__file__).with_name(".env"))
    parser = argparse.ArgumentParser(description="Бот MAX: видео из YouTube и VK")
    parser.add_argument("--webhook", action="store_true", help="работать через webhook вместо Long Polling")
    parser.add_argument("--check", action="store_true", help="проверить токен и выйти")
    parser.add_argument("--subscribe", metavar="URL", help="подписать бота на вебхук по адресу URL")
    args = parser.parse_args()
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    try:
        buffer_handler = BufferHandler()
        buffer_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        handlers.append(buffer_handler)
    except Exception:  # noqa: BLE001
        pass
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
            # server.py делает `import bot`: подменяем модуль на запущенный
            # __main__, иначе у него будут свои LOG_LINES/RECENT и /debug/yt
            # останется пустым, а настройки логирования — в другом месте.
            sys.modules.setdefault("bot", sys.modules[__name__])
            from server import run_webhook

            asyncio.run(run_webhook(settings))
        else:
            asyncio.run(run_polling(settings))
    except KeyboardInterrupt:
        log.info("Остановлен")


if __name__ == "__main__":
    main()
