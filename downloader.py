"""Работа с yt-dlp: метаданные ролика и скачивание файла.

yt-dlp вызывается как отдельный процесс — так бот не зависит от версии
Python-пакета yt-dlp и подхватывает обновления CLI.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Sequence
from urllib.parse import urlparse

log = logging.getLogger(__name__)

LINK_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
PERCENT_RE = re.compile(r"\[download\]\s+(\d+(?:[.,]\d+)?)%")
MEDIA_SUFFIXES = {".mp4", ".mkv", ".webm", ".mov", ".m4a", ".mp3", ".opus", ".ogg", ".wav"}
MAX_VIDEO_MB = 240

# Cookies, по которым YouTube/yt-dlp понимают, что сессия авторизована.
YOUTUBE_AUTH_COOKIES = frozenset({
    "SID", "SSID", "HSID", "APISID", "SAPISID", "LOGIN_INFO",
    "__Secure-1PSID", "__Secure-3PSID",
    "__Secure-1PAPISID", "__Secure-3PAPISID",
    "__Secure-1PSIDTS", "__Secure-3PSIDTS",
    "SIDCC", "__Secure-1PSIDCC", "__Secure-3PSIDCC",
})


def augment_youtube_cookies(payload: bytes) -> bytes:
    """Добавляет YouTube-копии auth-cookies, выгруженных только для google.com.

    Браузерные экспорты нередко содержат SID/SAPISID/… только на домене
    .google.com, а на .youtube.com — лишь LOGIN_INFO и *PSIDTS. Браузер при
    этом работает, но yt-dlp проверяет SAPISID именно среди cookies
    youtube.com и без него считает сессию анонимной, выбирает клиенты
    tv_samsung/visionos и получает «Sign in to confirm you're not a bot».
    Поэтому для копии cookie-файла дублируем недостающие auth-cookies
    google.com на .youtube.com.
    """
    text = payload.decode("utf-8", "replace")
    has_bom = text.startswith("\ufeff")
    if has_bom:
        text = text[1:]

    def is_domain(domain: str, base: str) -> bool:
        value = domain.lower().lstrip(".")
        return value == base or value.endswith("." + base)

    entries: list[tuple[str, list[str], str]] = []
    youtube_names: set[str] = set()
    google_auth: dict[str, tuple[str, list[str], str]] = {}
    for raw_line in text.splitlines():
        line = raw_line.rstrip("\r")
        if not line.strip():
            entries.append(("", [], line))
            continue
        if line.startswith("#HttpOnly_"):
            prefix, body = "#HttpOnly_", line[len("#HttpOnly_"):]
        elif line.startswith("#"):
            entries.append(("", [], line))
            continue
        else:
            prefix, body = "", line
        parts = body.split("\t")
        if len(parts) < 7:
            entries.append((prefix, parts, line))
            continue
        entries.append((prefix, parts, line))
        domain, name = parts[0], parts[5]
        if is_domain(domain, "youtube.com"):
            youtube_names.add(name)
        elif is_domain(domain, "google.com") and name in YOUTUBE_AUTH_COOKIES:
            google_auth.setdefault(name, (prefix, parts, line))

    additions: list[str] = []
    for name, (prefix, parts, _line) in google_auth.items():
        if name in youtube_names:
            continue
        new_parts = [".youtube.com", "TRUE", parts[2] or "/", parts[3] or "TRUE", *parts[4:]]
        additions.append(prefix + "\t".join(new_parts))
    if not additions:
        return payload

    lines = [line for _prefix, _parts, line in entries]
    if lines and lines[-1] == "":
        lines.pop()
    lines.extend(additions)
    result = "\n".join(lines) + "\n"
    if has_bom:
        result = "\ufeff" + result
    return result.encode("utf-8")

_SOURCE_RE = {
    "youtube": re.compile(r"(?:^|\.)(?:youtube\.com|youtu\.be|youtube-nocookie\.com)$", re.I),
    "vk": re.compile(r"(?:^|\.)(?:vk\.com|vk\.ru|vkvideo\.ru|vkvideo\.com)$", re.I),
}


def find_ffmpeg() -> str | None:
    """Путь к ffmpeg: системный или из пакета imageio-ffmpeg.

    На хостинге (Render) системного ffmpeg обычно нет, а yt-dlp без него не
    умеет склеивать видео+аудио и конвертировать в MP3. Пакет imageio-ffmpeg
    привозит готовый бинарник вместе с pip-зависимостями.
    """
    path = shutil.which("ffmpeg")
    if path:
        return path
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # noqa: BLE001
        return None


def human_size(num: int | float) -> str:
    value = float(num)
    for unit in ("Б", "КБ", "МБ"):
        if value < 1024:
            return f"{int(value)} Б" if unit == "Б" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} ГБ"


class DownloadError(RuntimeError):
    """Ошибка скачивания; user_message можно показать пользователю."""

    def __init__(self, user_message: str, details: str = "") -> None:
        self.user_message = user_message
        self.details = details
        super().__init__(user_message or details)


class SourceUnavailable(DownloadError):
    """Источник недоступен: блокировка, приватное видео, гео-ограничение."""


class BlockedError(SourceUnavailable):
    """YouTube требует вход/капчу именно с этого IP — есть смысл менять маршрут."""


class NetworkError(SourceUnavailable):
    """Адрес недоступен: таймаут, обрыв TLS. Тоже повод сменить маршрут."""


class TooLarge(DownloadError):
    """Готовый файл превысил лимит платформы."""

    def __init__(self, size: int, limit: int, *, kind: str = "файл") -> None:
        self.size = size
        self.limit = limit
        super().__init__(f"{kind} {human_size(size)} больше лимита {human_size(limit)}")


@dataclass
class MediaInfo:
    url: str
    title: str
    uploader: str = ""
    duration: int = 0
    thumbnail: str | None = None
    heights: list[int] = field(default_factory=list)
    view_count: int | None = None
    is_live: bool = False
    source: str = "other"
    predicts_bytes: bool = True
    video_id: str = ""
    # Страница просмотра (для YouTube — watch?v=…): кнопка «Смотреть» ведёт туда,
    # а не на youtu.be/… с меткой времени, которую прислал пользователь.
    webpage_url: str | None = None
    # Площадь обложки в пикселях — чтобы выбрать самый крупный вариант.
    thumbnail_area: int = 0
    # Идентификатор канала (UC…) — по нему работают подписки, имя канала для
    # этого не годится: оно может меняться или совпадать у разных каналов.
    channel_id: str = ""

    def __post_init__(self) -> None:
        if not self.source or self.source == "other":
            self.source = detect_source(self.url)

    @property
    def is_known(self) -> bool:
        """Источник из списка YouTube/VK (для него есть отдельный UI)."""
        return self.source in _SOURCE_RE

    def estimated_bytes(self) -> int:
        """Грубая оценка размера: опытная битрейтность по качеству и длительности."""
        if not self.duration:
            return 0
        height = self.heights[0] if self.heights else 0
        bitrate = 1.5 if height >= 1080 else 1.0 if height >= 720 else 0.6 if height >= 480 else 0.35
        return int(self.duration * bitrate * 1024 * 1024 / 8)

    def will_be_too_large(self, limit_mb: int = MAX_VIDEO_MB) -> bool:
        return bool(self.duration) and self.estimated_bytes() > limit_mb * 1024 * 1024


def _flat_entries(stdout: bytes) -> list[MediaInfo]:
    """Разбирает flat-выдачу yt-dlp (поиск, микс) в список MediaInfo."""
    try:
        data = json.loads(stdout.decode("utf-8", "replace"))
    except json.JSONDecodeError:
        return []
    items: list[MediaInfo] = []
    for entry in data.get("entries") or []:
        if not isinstance(entry, dict) or not entry.get("id"):
            continue
        video_id = str(entry["id"])
        thumbs = entry.get("thumbnails") or []
        best = max(
            (t for t in thumbs if t.get("url")),
            key=lambda t: (t.get("width") or 0) * (t.get("height") or 0),
            default=None,
        )
        thumb = (best or {}).get("url") or entry.get("thumbnail")
        uploader = entry.get("channel") or entry.get("uploader") or ""
        items.append(
            MediaInfo(
                url=f"https://www.youtube.com/watch?v={video_id}",
                title=(entry.get("title") or "Без названия").strip(),
                uploader=str(uploader).strip(),
                duration=int(entry.get("duration") or 0),
                thumbnail=thumb,
                thumbnail_area=int((best or {}).get("width") or 0) * int((best or {}).get("height") or 0),
                view_count=entry.get("view_count"),
                is_live=bool(entry.get("is_live")),
                source="youtube",
                webpage_url=f"https://www.youtube.com/watch?v={video_id}",
                video_id=video_id,
                predicts_bytes=False,
            )
        )
    return items


def pick_thumbnail(data: dict) -> tuple[str | None, int]:
    """Самый крупный вариант обложки из ответа yt-dlp.

    yt-dlp отдаёт в thumbnail один вариант, а полный список — в thumbnails
    (у YouTube это 120×90 … 1280×720 … 1920×1080). Берём вариант с наибольшей
    площадью; при равенстве — тот, что стоит позже в списке (обычно это
    «оригинальный» кадр). Возвращает (url, площадь в пикселях).
    """
    best_url: str | None = None
    best_area = 0
    for item in data.get("thumbnails") or []:
        if not isinstance(item, dict):
            continue
        url = item.get("url")
        if not url:
            continue
        width = int(item.get("width") or 0)
        height = int(item.get("height") or 0)
        area = width * height or 1  # без размеров — считаем самым маленьким
        if area >= best_area:
            best_url, best_area = str(url), area
    if best_url is None and data.get("thumbnail"):
        best_url = str(data["thumbnail"])
    return best_url, (best_area if best_url else 0)


def extract_link(text: str) -> str | None:
    """Первая http(s)-ссылка из текста сообщения."""
    match = LINK_RE.search(text or "")
    if not match:
        return None
    return match.group(0).rstrip(".,;:!?)]»\"'")


def detect_source(url: str) -> str:
    host = (urlparse(url if "://" in url else f"https://{url}").hostname or "").lower()
    for prefix in ("www.", "m.", "mobile."):
        if host.startswith(prefix):
            host = host[len(prefix):]
    for name, pattern in _SOURCE_RE.items():
        if pattern.search(host):
            return name
    return "other"


def format_selector(height: int | None, audio_only: bool = False) -> str:
    """Селектор yt-dlp: сначала h264 (его MAX воспроизводит стабильнее), потом что угодно."""
    if audio_only:
        return "bestaudio/best"
    if height:
        return (
            f"bv*[height<={height}][vcodec^=avc1]+ba[ext=m4a]/"
            f"bv*[height<={height}]+ba/b[height<={height}]/b"
        )
    return "bv*[vcodec^=avc1]+ba[ext=m4a]/bv*+ba/b"


class YtDlp:
    """Обёртка над CLI yt-dlp."""

    def __init__(
        self,
        binary: str = "yt-dlp",
        *,
        proxy: str | None = None,
        proxy_pool: Sequence[str] | None = None,
        cookies: str | None = None,
        cookies_from_browser: str | None = None,
        socket_timeout: int = 30,
        ffmpeg: str | None = None,
    ) -> None:
        self.binary = binary
        self.proxy = proxy
        # Запасные маршруты на случай, когда YouTube блокирует основной адрес.
        self.proxy_pool = [item for item in (proxy_pool or ()) if item]
        self.cookies = cookies
        self.cookies_from_browser = cookies_from_browser
        self.socket_timeout = socket_timeout
        # Явный путь (в том числе пустая строка в тестах) или автоопределение.
        self.ffmpeg = find_ffmpeg() if ffmpeg is None else ffmpeg
        # Функция video_id -> название: нужна, чтобы найти похожие, когда
        # YouTube не отдаёт микс. Ставит bot.py при создании клиента.
        self.search_fallback: Callable[[str], str | None] | None = None
        # Маршрут, который сработал последним, и время его «поверки».
        self._good_route: str | None = None
        self._good_route_at: float = 0.0

    def _routes(self) -> list[str | None]:
        """Маршруты по порядку: основной прокси, запасные, затем прямой доступ.

        YouTube блокирует IP выборочно и время от времени снимает блок, поэтому
        одного адреса мало: первый прошедший маршрут запоминаем на 10 минут,
        чтобы не перебирать заново на каждом ролике.
        """
        routes: list[str | None] = [self.proxy, *self.proxy_pool, None]
        ordered: list[str | None] = []
        for item in routes:
            if item not in ordered:
                ordered.append(item)
        if self._good_route is not None and self._good_route in ordered:
            ordered.remove(self._good_route)
            ordered.insert(0, self._good_route)
        return ordered

    def _cookie_copy(self) -> Path | None:
        """Отдельная копия cookies.txt для одного запуска yt-dlp.

        yt-dlp с --cookies сохраняет cookie jar обратно в файл. Если несколько
        процессов (поиск, карточка, скачивание, комментарии) делают это
        одновременно, файл перезаписывается и может оказаться пустым или
        неполным — YouTube начинает просить войти. Поэтому каждый запуск
        получает свою временную копию, а исходный файл не меняется.
        """
        if not self.cookies:
            return None
        try:
            payload = Path(self.cookies).read_bytes()
        except OSError as exc:
            log.warning("Не удалось прочитать cookies %s: %s", self.cookies, exc)
            return None
        payload = augment_youtube_cookies(payload)
        fd, name = tempfile.mkstemp(prefix="youmax-cookies-", suffix=".txt")
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
        except Exception:
            Path(name).unlink(missing_ok=True)
            raise
        return Path(name)

    @staticmethod
    def _drop_cookie_copy(path: Path | None) -> None:
        if path is not None:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass

    def _base_args(
        self, *, no_playlist: bool = True, proxy: str | None = None,
        cookies: str | None = None,
    ) -> list[str]:
        """Общие аргументы CLI.

        no_playlist=False нужен для целей, где URL сам является плейлистом
        (микс RD<id> рекомендаций): с --no-playlist yt-dlp не раскрывает
        плейлист и отдаёт пустую выдачу.
        """
        args = [
            self.binary,
            "--ignore-config",
            "--no-color",
            "--no-warnings",
            "--socket-timeout",
            str(self.socket_timeout),
            "--retries",
            "3",
        ]
        if no_playlist:
            args.append("--no-playlist")
        if proxy is None:
            proxy = self.proxy
        if proxy:
            args += ["--proxy", proxy]
        if self.ffmpeg:
            args += ["--ffmpeg-location", self.ffmpeg]
        cookie_file = cookies or self.cookies
        if cookie_file:
            args += ["--cookies", cookie_file]
        elif self.cookies_from_browser:
            # YouTube требует войти («Sign in to confirm you're not a bot»);
            # cookies авторизованного браузера снимают это требование.
            args += ["--cookies-from-browser", self.cookies_from_browser]
        return args

    async def _run(self, url: str, extra: list[str], *, no_playlist: bool = True) -> bytes:
        """Запуск yt-dlp с перебором маршрутов до первого успешного.

        YouTube блокирует IP выборочно, поэтому «просит войти» — это повод
        попробовать другой адрес, а не окончательный отказ. Ошибку отдаём
        только когда не прошёл ни один маршрут, причём последнюю, самую
        содержательную.
        """
        last: DownloadError | None = None
        for route in self._routes():
            cookie_copy = self._cookie_copy()
            try:
                args = [
                    *self._base_args(
                        no_playlist=no_playlist, proxy=route,
                        cookies=str(cookie_copy) if cookie_copy else None,
                    ),
                    *extra,
                ]
                process = await asyncio.create_subprocess_exec(
                    *args,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await process.communicate()
            finally:
                self._drop_cookie_copy(cookie_copy)
            if process.returncode == 0:
                if route != self._good_route:
                    log.info("Маршрут yt-dlp: %s", route or "прямое подключение")
                    self._good_route = route
                    self._good_route_at = time.monotonic()
                return stdout
            last = self._error(stderr.decode("utf-8", "replace"))
            # Блок или сетевой сбой именно на этом адресе — повод попробовать
            # следующий маршрут. Приватное видео и прочее смысла повторять нет.
            if isinstance(last, (BlockedError, NetworkError)):
                continue
            raise last
        raise last or SourceUnavailable("yt-dlp не смог получить данные.")

    async def probe(self, url: str) -> MediaInfo:
        """Метаданные без скачивания."""
        stdout = await self._run(url, ["--dump-single-json", "--skip-download", url])
        try:
            data = json.loads(stdout.decode("utf-8", "replace"))
        except json.JSONDecodeError as exc:
            raise SourceUnavailable("Не удалось разобрать ответ yt-dlp", str(exc)) from exc

        heights = sorted(
            {
                int(item["height"])
                for item in data.get("formats") or []
                if item.get("height") and item.get("vcodec") not in (None, "none")
            },
            reverse=True,
        )
        thumb_url, thumb_area = pick_thumbnail(data)
        return MediaInfo(
            url=url,
            title=(data.get("title") or "Без названия").strip(),
            uploader=(data.get("uploader") or data.get("channel") or "").strip(),
            duration=int(data.get("duration") or 0),
            thumbnail=thumb_url,
            heights=heights,
            view_count=data.get("view_count"),
            is_live=bool(data.get("is_live") or data.get("live_status") == "is_live"),
            source=detect_source(url),
            video_id=str(data.get("id") or ""),
            webpage_url=data.get("webpage_url") or None,
            thumbnail_area=thumb_area,
            channel_id=str(data.get("channel_id") or data.get("uploader_id") or ""),
        )

    async def search(self, query: str, limit: int = 6, *, page: int = 1) -> list[MediaInfo]:
        """Поиск на YouTube через yt-dlp (flat: без полной загрузки форматов).

        Страницы имитируются увеличением выборки: yt-dlp не умеет смещение,
        поэтому для страницы N берём limit*page и отрезаем начало.
        """
        query = " ".join((query or "").split())[:120]
        if not query:
            return []
        page = max(1, page)
        fetch = min(limit * page + limit, 60)
        target = f"ytsearch{fetch}:{query}"
        try:
            stdout = await asyncio.wait_for(
                self._run(target, ["--flat-playlist", "--dump-single-json", "--skip-download", target]),
                timeout=90,
            )
        except asyncio.TimeoutError:
            raise SourceUnavailable("Поиск не успел ответить. Попробуйте позже.") from None
        items = _flat_entries(stdout)
        if page > 1:
            items = items[(page - 1) * limit:]
        return items[:limit]

    async def list_url(self, url: str, limit: int = 10, *, page: int = 1,
                       extra: list[str] | None = None) -> list[MediaInfo]:
        """Плоская лента любого списка: тренды, канал, плейлист, shorts.

        Страницы — тем же приёмом, что и в поиске: больше выборки, отрезать
        начало. Плейлисты без флага --no-playlist не раскрываются.
        """
        page = max(1, page)
        fetch = min(limit * page + limit, 120)
        args = [
            "--flat-playlist", "--dump-single-json", "--skip-download",
            "--playlist-end", str(fetch), *(extra or []), url,
        ]
        try:
            stdout = await asyncio.wait_for(
                self._run(url, args, no_playlist=False), timeout=90,
            )
        except asyncio.TimeoutError:
            raise SourceUnavailable("Список не успел ответить. Попробуйте позже.") from None
        items = _flat_entries(stdout)
        if page > 1:
            items = items[(page - 1) * limit:]
        return items[:limit]

    async def channel(self, channel: str, limit: int = 10, *, page: int = 1) -> list[MediaInfo]:
        """Свежие видео канала по имени (@handle), id или ссылке."""
        channel = (channel or "").strip()
        if not channel:
            return []
        if channel.startswith(("http://", "https://")):
            url = channel
        elif channel.startswith("@") or channel.startswith("UC"):
            url = f"https://www.youtube.com/{channel if channel.startswith('@') else 'channel/' + channel}"
        else:
            url = f"https://www.youtube.com/@{channel}"
        return await self.list_url(url, limit, page=page)

    async def comments(self, video_url: str, limit: int = 8) -> list[dict[str, str]]:
        """Топ-комментарии: yt-dlp умеет их доставать вместе с метаданными.

        Комментарии — тяжёлый запрос, поэтому ограничиваем выборку на стороне
        YouTube (--extractor-args) и не отдаём больше limit.
        """
        # max_comments = (сколько всего, сколько корневых, сколько ответов,
        # сколько ответов на ветку). Второй ноль раньше отключал корневые
        # комментарии, а --no-write-comments отменял --write-comments.
        args = [
            "--dump-single-json", "--skip-download", "--write-comments",
            "--extractor-args", f"youtube:max_comments={limit},all,0;comment_sort=top",
            video_url,
        ]
        try:
            stdout = await asyncio.wait_for(self._run(video_url, args), timeout=120)
        except asyncio.TimeoutError:
            raise SourceUnavailable("Комментарии не успели загрузиться.") from None
        try:
            data = json.loads(stdout.decode("utf-8", "replace"))
        except json.JSONDecodeError as exc:
            raise SourceUnavailable("Не удалось разобрать комментарии") from exc
        result: list[dict[str, str]] = []
        for item in data.get("comments") or []:
            text = (item.get("text") or "").strip()
            if not text:
                continue
            result.append({
                "author": str(item.get("author") or ""),
                "text": text,
                "likes": str(item.get("like_count") or 0),
            })
            if len(result) >= limit:
                break
        return result

    async def recommendations(self, video_id: str, limit: int = 8) -> list[MediaInfo]:
        """Похожие видео: YouTube-микс RD<id> отдаёт ленту рекомендаций.

        Микс отдаёт не каждый ролик (YouTube подмешивает «Sign in to confirm
        you're not a bot»), поэтому если он пуст — подбираем по словам из
        названия ролика: для пользователя это всё равно лента рекомендаций.
        """
        if not video_id:
            return []
        items = await self._mix(video_id, limit)
        if items or self.search_fallback is None:
            return items
        return await self._similar_by_title(video_id, limit)

    async def _similar_by_title(self, video_id: str, limit: int) -> list[MediaInfo]:
        """Резерв для «Похожих»: обычный поиск по словам названия ролика."""
        title = self.search_fallback(video_id) or ""
        words = [word.strip(".,!?()[]\"'") for word in title.split()]
        words = [word for word in words if len(word) > 2][:6]
        if not words:
            return []
        try:
            return await self.search(" ".join(words), limit=limit)
        except DownloadError:
            return []

    async def _mix(self, video_id: str, limit: int) -> list[MediaInfo]:
        target = f"https://www.youtube.com/watch?v={video_id}&list=RD{video_id}"
        try:
            # Микс RD* — это плейлист: с --no-playlist yt-dlp его не раскрывает
            # и отдаёт пустую выдачу.
            stdout = await asyncio.wait_for(
                self._run(
                    target,
                    ["--flat-playlist", "--dump-single-json", "--skip-download",
                     "--playlist-end", str(limit + 1), target],
                    no_playlist=False,
                ),
                timeout=90,
            )
        except asyncio.TimeoutError:
            return []
        except DownloadError as exc:
            log.info("Рекомендации недоступны: %s", str(exc)[:120])
            return []
        items = _flat_entries(stdout)
        # Микс начинается с самого ролика — его в ленте не показываем.
        return [item for item in items if item.video_id != video_id][:limit]

    async def download(
        self,
        url: str,
        dest: Path,
        *,
        height: int | None = None,
        max_bytes: int,
        audio_only: bool = False,
        progress: Callable[[float], None] | None = None,
        section: tuple[str, str] | None = None,
    ) -> Path:
        """Скачать файл в dest и вернуть путь. Бросает TooLarge при превышении max_bytes.

        section — («1:30», «2:00»): качаем только этот кусок (--download-sections),
        фрагменты обычно в 10–100 раз меньше целого ролика.
        """
        dest.mkdir(parents=True, exist_ok=True)
        last: DownloadError | None = None
        for route in self._routes():
            try:
                return await self._download_via(
                    url, dest, route,
                    height=height, max_bytes=max_bytes, audio_only=audio_only, progress=progress,
                    section=section,
                )
            except BlockedError as exc:
                # Этот IP YouTube отказывается обслуживать — пробуем следующий.
                last = exc
                log.info("Маршрут %s заблокирован, пробую запасной", route or "прямое подключение")
                for leftover in dest.glob("*"):
                    leftover.unlink(missing_ok=True)
        raise last or SourceUnavailable("Не удалось скачать видео.")

    async def _download_via(
        self,
        url: str,
        dest: Path,
        route: str | None,
        *,
        height: int | None,
        max_bytes: int,
        audio_only: bool,
        progress: Callable[[float], None] | None,
        section: tuple[str, str] | None = None,
    ) -> Path:
        cookie_copy = self._cookie_copy()
        process = None
        try:
            args = [
                *self._base_args(
                    proxy=route,
                    cookies=str(cookie_copy) if cookie_copy else None,
                ),
                "--newline",
                "--no-part",
                "-f",
                format_selector(height, audio_only),
                "-o",
                str(dest / "%(id)s.%(ext)s"),
            ]
            if section:
                args += ["--download-sections", f"*{section[0]}-{section[1]}", "--force-keyframes-at-cuts"]
            if audio_only:
                args += ["-x", "--audio-format", "mp3", "--audio-quality", "128K"]
            else:
                args += ["--merge-output-format", "mp4", "--remux-video", "mp4"]
            args.append(url)

            process = await asyncio.create_subprocess_exec(
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            assert process.stdout is not None
            tail: list[str] = []
            while True:
                raw = await process.stdout.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", "replace").strip()
                if line:
                    tail.append(line)
                    del tail[:-20]
                match = PERCENT_RE.search(line)
                if match and progress:
                    progress(float(match.group(1).replace(",", ".")))
            code = await process.wait()
        except asyncio.CancelledError:
            if process is not None:
                process.kill()
                await process.wait()
            raise
        finally:
            self._drop_cookie_copy(cookie_copy)

        if code != 0:
            raise self._error("\n".join(tail))

        files = [
            item for item in dest.iterdir()
            if item.is_file() and item.suffix.lower() in MEDIA_SUFFIXES
        ]
        if not files:
            raise SourceUnavailable("yt-dlp не создал файл")
        path = max(files, key=lambda item: item.stat().st_mtime)
        size = path.stat().st_size
        if size == 0:
            raise SourceUnavailable("Получился пустой файл")
        if max_bytes and size > max_bytes:
            if audio_only:
                # Аудио всегда уходит как аудио-вложение: больше лимита MAX не примет.
                raise TooLarge(size, max_bytes, kind="аудио")
            # Видео сверх лимита не ошибка: бот отправит его обычным файлом.
            log.info("Видео больше лимита (%s > %s) — отправим файлом", human_size(size), human_size(max_bytes))
        log.info("Скачано %s (%s)", path.name, human_size(size))
        return path

    def _error(self, output: str) -> DownloadError:
        """Переводит типовые ошибки yt-dlp в понятный пользователю текст.

        Порядок проверок важен: приватное видео тоже просит «войти», а
        гео-блокировка часто приходит вместе с текстом про страну — поэтому
        более конкретные случаи разбираем раньше общих.
        """
        text = (output or "").lower()
        if (
            "ssl" in text and ("unexpected_eof" in text or "handshake" in text)
            or "timed out" in text
            or "connection reset" in text
            or "temporary failure in name resolution" in text
            or "unable to download api page" in text
            or "failed to resolve" in text
        ):
            return NetworkError(
                "Не удалось подключиться к YouTube. Попробуйте позже — бот сам "
                "перебирает прокси, и соединение может восстановиться.",
                output,
            )
        if "sign in to confirm" in text or "not a bot" in text or "cookies" in text and "confirm" in text:
            return BlockedError(
                "YouTube просит войти в аккаунт. Лечение: экспортируйте cookies.txt "
                "из своего браузера (расширение «Get cookies.txt LOCALLY» на открытой "
                "странице youtube.com), закодируйте в base64 и добавьте на хостинге "
                "переменную COOKIES_BASE64. Подробно — в README.",
                output,
            )
        if "requested format is not available" in text:
            return SourceUnavailable("Выбранное качество недоступно — попробуйте другое.", output)
        if "ffmpeg" in text and ("not installed" in text or "not found" in text or "no such file" in text):
            return SourceUnavailable(
                "На сервере бота не найден ffmpeg — без него нельзя склеить видео со звуком. "
                "Сообщите администратору: нужен пакет imageio-ffmpeg.",
                output,
            )
        if "private video" in text or "is private" in text:
            return SourceUnavailable(
                "Видео приватное: его видит только автор и приглашённые. "
                "Файлом прислать не получится — попросите у автора доступ или другую ссылку.",
                output,
            )
        if "members-only" in text or "join this channel" in text:
            return SourceUnavailable(
                "Видео доступно только участникам канала (спонсорам). Файлом прислать не получится.",
                output,
            )
        if "age" in text and ("restricted" in text or "confirm your age" in text):
            return SourceUnavailable(
                "Видео с возрастным ограничением — YouTube требует вход в аккаунт. "
                "Нужны cookies (COOKIES_FILE) или откройте видео по ссылке.",
                output,
            )
        if (
            "available in your country" in text
            or "not available in this country" in text
            or "geo" in text and "restrict" in text
            or "geo-restricted" in text
        ):
            return SourceUnavailable(
                "Видео заблокировано в регионе сервера бота (гео-ограничение). "
                "Откройте его по ссылке — в вашем регионе оно может работать.",
                output,
            )
        if "live event will begin" in text or "premieres in" in text:
            return SourceUnavailable("Премьера или эфир ещё не начались — попробуйте позже.", output)
        if "login" in text or "sign in" in text:
            return SourceUnavailable("Видео требует входа в аккаунт — без cookies доступно только по ссылке.", output)
        if "unsupported" in text and "url" in text:
            return SourceUnavailable("Для этой ссылки нет видео или это не поддерживаемый сайт.", output)
        if "is not a valid url" in text:
            return SourceUnavailable("Это не похоже на ссылку на видео.", output)
        if "video unavailable" in text or "not found" in text or "does not exist" in text:
            return SourceUnavailable("Видео недоступно: удалено, скрыто или ссылка неверна.", output)
        if "unsupported url" in text:
            return SourceUnavailable("Этот сайт не поддерживается.", output)
        if "timed out" in text or "timeout" in text:
            return SourceUnavailable("Источник не ответил вовремя — попробуйте ещё раз.", output)
        log.warning("yt-dlp: %s", output[-1500:])
        return SourceUnavailable("Не удалось скачать видео. Попробуйте позже.", output)

