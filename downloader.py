"""Работа с yt-dlp: метаданные ролика и скачивание файла.

yt-dlp вызывается как отдельный процесс — так бот не зависит от версии
Python-пакета yt-dlp и подхватывает обновления CLI.
"""

from __future__ import annotations

import asyncio
import contextlib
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

import httpx

log = logging.getLogger(__name__)

# Player-клиенты YouTube для диагностики и запасных попыток.
# На IP Render клиенты по умолчанию (web/tv) часто отвечают «Sign in to
# confirm you're not a bot» или «The page needs to be reloaded», а android и
# android_vr в тот же момент отдают ролик без cookies и PO-token.
CLIENT_CANDIDATES = (
    "web", "tv", "tv_simply", "web_safari", "tv_samsung", "visionos",
    "tv_downgraded", "web_embedded",
    "mweb", "ios", "android", "android_vr",
)
# Рабочая лестница клиентов у ботов с WARP + PO Token (reclip-installer):
# клиенты по умолчанию уже включают tv_samsung/visionos, а здесь — запасные,
# которые yt-dlp умеет проходить с PO Token без cookies.
FALLBACK_CLIENTS = ("tv_downgraded", "web_embedded", "mweb", "android_vr")

# Резервный источник для YouTube, когда IP хостинга упёрся в проверку «не бот»
# для всех клиентов: публичный Invidious API (другой IP) отдаёт метаданные,
# комментарии и прямые ссылки на потоки. Cookies туда не передаются.
INVIDIOUS_FALLBACK_BASE = "https://yt.chocolatemoo53.com"
INVIDIOUS_INSTANCES_URL = "https://api.invidious.io/instances.json?sort_by=health"
INVIDIOUS_TTL = 1800
INVIDIOUS_HEADERS = {"Accept": "application/json", "User-Agent": "Mozilla/5.0"}

_YT_ID_RE = re.compile(
    r"(?:[?&]v=|youtu\.be/|/shorts/|/embed/|/live/|/v/)([A-Za-z0-9_-]{11})"
)


def youtube_id(url: str) -> str | None:
    """ID ролика YouTube из ссылки (watch, youtu.be, shorts, embed, live)."""
    match = _YT_ID_RE.search(url or "")
    if match:
        return match.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", url or ""):
        return url
    return None


def _parse_seconds(value: str) -> float:
    """«1:30» / «2:00» → секунды."""
    total = 0.0
    for part in str(value).split(":"):
        try:
            total = total * 60 + float(part)
        except ValueError:
            return 0.0
    return total


@dataclass
class DownloadProgress:
    """Строка прогресса yt-dlp: процент, размер, скорость и остаток."""

    percent: float
    total_bytes: int = 0
    speed_bps: float = 0.0
    eta: int = 0
    stage: str = ""


ProgressCallback = Callable[[float | DownloadProgress], None]


def _size_in_bytes(value: str, unit: str) -> int:
    multiplier = _SIZE_UNITS.get(unit.upper().replace("I", ""), 0)
    try:
        return int(float(value) * multiplier)
    except ValueError:
        return 0


def parse_progress_line(line: str) -> DownloadProgress | None:
    """Разбирает строку yt-dlp вида «[download] 42% of 12.3MiB at 1.2MiB/s ETA 00:10»."""
    match = _PROGRESS_PERCENT_RE.search(line or "")
    if not match:
        return None
    try:
        percent = float(match.group("percent").replace(",", "."))
    except ValueError:
        return None
    total = 0
    total_match = _PROGRESS_TOTAL_RE.search(line)
    if total_match:
        total = _size_in_bytes(total_match.group("value"), total_match.group("unit"))
    speed = 0.0
    speed_match = _PROGRESS_SPEED_RE.search(line)
    if speed_match:
        try:
            speed = float(speed_match.group("value")) * _SIZE_UNITS.get(
                speed_match.group("unit").upper().replace("I", ""), 0,
            )
        except ValueError:
            speed = 0.0
    eta = 0
    eta_match = _PROGRESS_ETA_RE.search(line)
    if eta_match:
        eta = int(_parse_seconds(eta_match.group("eta")))
    return DownloadProgress(percent=percent, total_bytes=total, speed_bps=speed, eta=eta)

LINK_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
PERCENT_RE = re.compile(r"\[download\]\s+(\d+(?:[.,]\d+)?)%")
_PROGRESS_PERCENT_RE = re.compile(r"\[download\]\s+(?P<percent>\d+(?:[.,]\d+)?)%")
_PROGRESS_TOTAL_RE = re.compile(r"\bof\s+~?\s*(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>[KMGTP]?i?B)\b")
_PROGRESS_SPEED_RE = re.compile(r"\bat\s+(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>[KMGTP]?i?B)/s\b")
_PROGRESS_ETA_RE = re.compile(r"\bETA\s+(?P<eta>\d+(?::\d+){1,2})\b")

_SIZE_UNITS = {
    "B": 1,
    "KB": 1024, "KIB": 1024,
    "MB": 1024 ** 2, "MIB": 1024 ** 2,
    "GB": 1024 ** 3, "GIB": 1024 ** 3,
    "TB": 1024 ** 4, "TIB": 1024 ** 4,
}

# Если процент не меняется дольше этого времени — считаем загрузку зависшей.
STALL_TIMEOUT = 90.0
MEDIA_SUFFIXES = {".mp4", ".mkv", ".webm", ".mov", ".m4a", ".mp3", ".opus", ".ogg", ".wav"}
MAX_VIDEO_MB = 240

_SOURCE_RE = {
    "youtube": re.compile(r"(?:^|\.)(?:youtube\.com|youtu\.be|youtube-nocookie\.com)$", re.I),
    "vk": re.compile(r"(?:^|\.)(?:vk\.com|vk\.ru|vkvideo\.ru|vkvideo\.com)$", re.I),
    "rutube": re.compile(r"(?:^|\.)rutube\.ru$", re.I),
}
# Если YouTube на IP хостинга отверг yt-dlp, не дёргаем его на каждом ролике:
# сразу берём метаданные/поток через Invidious, пока действует пауза.
YOUTUBE_YTDLP_COOLDOWN = 1800.0
# Отдельный маркер: proxy=None у _base_args означает именно прямой маршрут,
# а не «подставить self.proxy по умолчанию».
_UNSET_PROXY = object()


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


class FinalError(SourceUnavailable):
    """Окончательная ошибка (приватное видео, гео-блок и т.п.).

    Повторять другими клиентами или cookies бессмысленно — сразу отдаём
    пользователю понятный текст.
    """


class TooLarge(DownloadError):
    """Готовый файл превысил лимит платформы."""

    def __init__(self, size: int, limit: int, *, kind: str = "файл") -> None:
        self.size = size
        self.limit = limit
        super().__init__(f"{kind} {human_size(size)} больше лимита {human_size(limit)}")


def bitrate_for_height(height: int) -> float:
    """Опытная битрейтность (Мбит/с) для оценки размера и выбора качества."""
    if height >= 2160:
        return 12.0
    if height >= 1440:
        return 7.0
    if height >= 1080:
        return 4.0
    if height >= 720:
        return 2.5
    if height >= 480:
        return 1.2
    return 0.5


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
        """Грубая оценка размера: опытная битрейтность по качеству и длительности.

        Для 720p берём 2.5 Мбит/с: прежняя оценка в 1 Мбит/с занижала
        реальный размер в 2–3 раза, и длинный ролик неожиданно приходил
        файлом вместо видео в плеере.
        """
        if not self.duration:
            return 0
        height = self.heights[0] if self.heights else 0
        return int(self.duration * bitrate_for_height(height) * 1024 * 1024 / 8)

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


def _url_source(url: str) -> str:
    """Источник цели yt-dlp: обычная ссылка или поисковый префикс ytsearch."""
    text = (url or "").strip()
    if text.startswith("ytsearch"):
        return "youtube"
    return detect_source(text)


def format_selector(height: int | None, audio_only: bool = False) -> str:
    """Селектор yt-dlp: сначала h264 (его MAX воспроизводит стабильнее), потом что угодно.

    Для видео и аудио предпочитаем русскоязычную дорожку (language=ru),
    если её нет — откатываемся к прежнему выбору без языкового фильтра.
    """
    if audio_only:
        return "bestaudio[language^=ru]/best"
    if height:
        # Если есть русская дорожка — берём видео + её (или готовый mp4 с ней).
        # Иначе — прежняя логика: progressive mp4 ровно в нужном качестве,
        # затем h264 + аудио, затем что угодно.
        return (
            f"bv*[height<={height}][vcodec^=avc1]+ba[language^=ru][ext=m4a]/"
            f"bv*[height<={height}][vcodec^=avc1]+ba[language^=ru]/"
            f"bv*[height<={height}]+ba[language^=ru]/"
            f"b[height={height}][ext=mp4][language^=ru]/"
            f"b[height={height}][ext=mp4]/"
            f"bv*[height<={height}][vcodec^=avc1]+ba[ext=m4a]/"
            f"bv*[height<={height}]+ba/b[height<={height}]/b"
        )
    return (
        "bv*[vcodec^=avc1]+ba[language^=ru][ext=m4a]/"
        "bv*[vcodec^=avc1]+ba[language^=ru]/"
        "bv*+ba[language^=ru]/"
        "b[language^=ru]/"
        "bv*[vcodec^=avc1]+ba[ext=m4a]/bv*+ba/b"
    )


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
        pot_url: str | None = None,
        pot_plugin_dir: str | Path | None = None,
    ) -> None:
        self.binary = binary
        self.proxy = proxy
        # Запасные маршруты на случай, когда YouTube блокирует основной адрес.
        self.proxy_pool = [item for item in (proxy_pool or ()) if item]
        self.cookies = cookies
        self.cookies_from_browser = cookies_from_browser
        self.socket_timeout = socket_timeout
        # Локальный поставщик PO Token (bgutil) и его плагин для yt-dlp.
        self.pot_url = pot_url
        self.pot_plugin_dir = str(pot_plugin_dir) if pot_plugin_dir else None
        # Явный путь (в том числе пустая строка в тестах) или автоопределение.
        self.ffmpeg = find_ffmpeg() if ffmpeg is None else ffmpeg
        # Функция video_id -> название: нужна, чтобы найти похожие, когда
        # YouTube не отдаёт микс. Ставит bot.py при создании клиента.
        self.last_fallback_error = ""
        self.search_fallback: Callable[[str], str | None] | None = None
        # Последний успешный маршрут и время его «поверки» — отдельно для
        # каждого источника: блокировка YouTube не должна переключать VK
        # или Rutube на медленный WARP.
        self._good_routes: dict[str, str | None] = {}
        self._good_route_at: float = 0.0
        # Автовыбор быстрого маршрута: замеряем скорость direct vs proxy раз в 30 минут.
        self._prefer_direct = False
        self._speed_checked_at = 0.0
        self._direct_blocked: dict[str, float] = {}
        self._speed_lock = asyncio.Lock()
        # Режим последнего успешного запуска — для диагностики /debug/yt.
        self.last_mode = ""
        # Адрес Invidious, который сработал последним, и время проверки.
        self._invidious_base: str | None = None
        self._invidious_at = 0.0
        # До какого времени YouTube через yt-dlp не пробуем (сразу Invidious).
        self._video_blocked_until = 0.0

    @staticmethod
    def _route_key(source: str) -> str:
        return source if source in _SOURCE_RE else "other"

    def _routes(self, source: str = "youtube") -> list[str | None]:
        """Маршруты по порядку: основной прокси, запасные, затем прямой доступ.

        YouTube блокирует IP выборочно и время от времени снимает блок, поэтому
        одного адреса мало: первый прошедший маршрут запоминаем на 10 минут,
        чтобы не перебирать заново на каждом ролике. Состояние маршрутов
        хранится отдельно по источникам.
        """
        if self.proxy and self.proxy_pool:
            routes = [self.proxy, *self.proxy_pool, None]
        elif self.proxy:
            routes = [self.proxy, None]
        else:
            routes = [None]
        key = self._route_key(source)
        direct_blocked = time.monotonic() < self._direct_blocked.get(key, 0.0)
        if self._prefer_direct and not direct_blocked:
            routes = [None, *[item for item in routes if item is not None]]
        elif direct_blocked:
            routes = [item for item in routes if item is not None] + [None]
        ordered: list[str | None] = []
        for item in routes:
            if item not in ordered:
                ordered.append(item)
        if key in self._good_routes:
            good = self._good_routes[key]
            # Заблокированный прямой маршрут (None) не поднимаем обратно наверх.
            blocked_direct = good is None and direct_blocked
            if good in ordered and not blocked_direct:
                ordered.remove(good)
                ordered.insert(0, good)
        return ordered

    async def _ensure_route_pref(self) -> None:
        """Раз в 30 минут замерить скорость прямого маршрута и WARP."""
        if not self.proxy or time.monotonic() - self._speed_checked_at < 1800:
            return
        async with self._speed_lock:
            if time.monotonic() - self._speed_checked_at < 1800:
                return
            self._speed_checked_at = time.monotonic()
            try:
                results = await self.speed_probe()
            except Exception:  # noqa: BLE001
                return
            by_route = {str(item.get("route")): item for item in results}
            direct = by_route.get("direct") or {}
            proxy = by_route.get("proxy") or {}
            direct_mbps = float(direct.get("mbps") or 0)
            proxy_mbps = float(proxy.get("mbps") or 0)
            if direct.get("ok") and (not proxy.get("ok") or direct_mbps >= proxy_mbps * 1.15):
                self._prefer_direct = True
            else:
                self._prefer_direct = False
            log.info(
                "Скорость маршрутов: direct %.2f МБ/с, proxy %.2f МБ/с — выбираю %s",
                direct_mbps, proxy_mbps,
                "прямой" if self._prefer_direct else "прокси",
            )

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
        # Cookies передаём ровно как в исходном экспорте: значения SID/PSID
        # на .google.com и .youtube.com различаются, подмена домена ломает
        # сессию (YouTube удаляет такие cookies после первого запроса).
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

    def cookies_authenticated(self) -> bool:
        """Есть ли в cookies.txt признак входа в аккаунт (LOGIN_INFO).

        Анонимные (logged-out) cookies не только не помогают против
        «Sign in to confirm you're not a bot», но и провоцируют проверку,
        поэтому без LOGIN_INFO попытку с cookies пропускаем.
        """
        if self.cookies_from_browser:
            return True
        if not self.cookies:
            return False
        try:
            text = Path(self.cookies).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return False
        return "\tLOGIN_INFO\t" in text or "\nLOGIN_INFO\t" in text

    def _attempts(self) -> list[tuple[bool, str | None]]:
        """Порядок попыток: (использовать cookies, player_client).

        Если в cookies есть вход (LOGIN_INFO), сначала пробуем их: на IP
        хостинга анонимные клиенты почти всегда упираются в проверку «не бот»,
        поэтому тратить на них время незачем. Без авторизованных cookies
        остаётся анонимный клиент по умолчанию и запасные клиенты YouTube.
        """
        attempts: list[tuple[bool, str | None]] = []
        if self.cookies_authenticated():
            attempts.append((True, None))
        attempts.append((False, None))
        attempts += [(False, client) for client in FALLBACK_CLIENTS]
        return attempts

    def _fast_attempts(self) -> list[tuple[bool, str | None]]:
        """Не больше двух быстрых вариантов: cookies (если есть) + один анонимный.

        Перебор всех запасных player-клиентов на слабом Render Free может
        растянуть ожидание до минут, поэтому после первой ошибки проверки
        «не бот» остаётся только другой тип попытки (cookies или анонимный
        клиент), а затем — следующий маршрут или резервный Invidious.
        """
        attempts = self._attempts()
        auth = [item for item in attempts if item[0]]
        anonymous = [item for item in attempts if not item[0]][:1]
        return auth + anonymous

    def _attempts_for(self, source: str) -> list[tuple[bool, str | None]]:
        """Попытки для источника: YouTube-клиенты и cookies — только для YouTube.

        VK и Rutube не знают player-клиентов YouTube, а cookies YouTube им
        не нужны: один анонимный запуск yt-dlp на маршрут.
        """
        if source == "youtube":
            return self._fast_attempts()
        return [(False, None)]

    @staticmethod
    def _mode_name(use_cookies: bool, player_client: str | None) -> str:
        if use_cookies:
            return "cookies" + (f"+{player_client}" if player_client else "")
        return "anonymous" + (f"+{player_client}" if player_client else "")

    def _base_args(
        self, *, no_playlist: bool = True, proxy: str | None | object = _UNSET_PROXY,
        cookies: str | None = None, use_cookies: bool = True,
        player_client: str | None = None,
        socket_timeout: int | None = None, retries: int | None = None,
        source: str = "youtube",
    ) -> list[str]:
        """Общие аргументы CLI.

        no_playlist=False нужен для целей, где URL сам является плейлистом
        (микс RD<id> рекомендаций): с --no-playlist yt-dlp не раскрывает
        плейлист и отдаёт пустую выдачу.

        use_cookies=False — принудительно анонимный запуск (без файла cookies
        и без cookies из браузера). player_client — конкретный клиент YouTube
        для запасной попытки. Для не-YouTube источников (VK, Rutube, прочие)
        аргументы YouTube (player_skip, PO Token, cookies) не добавляются.
        """
        is_youtube = source == "youtube"
        args = [
            self.binary,
            "--ignore-config",
            "--no-color",
            "--no-warnings",
            "--socket-timeout",
            str(socket_timeout if socket_timeout is not None else self.socket_timeout),
            "--retries",
            str(retries if retries is not None else 2),
            "--fragment-retries",
            "5",
        ]
        if is_youtube:
            # На Render IP YouTube отвечает 429 на HTML-страницу watch,
            # после чего cookies считаются невалидными и включается
            # «Sign in to confirm you're not a bot». API-запросы (initial
            # data + player) при этом работают, поэтому не тянем webpage.
            args += [
                "--extractor-args",
                "youtube:player_skip=webpage"
                + (f";player_client={player_client}" if player_client else ""),
            ]
            if self.pot_plugin_dir:
                args += ["--plugin-dirs", self.pot_plugin_dir]
            if self.pot_url:
                args += [
                    "--extractor-args",
                    f"youtubepot-bgutilhttp:base_url={self.pot_url}",
                ]
        if no_playlist:
            args.append("--no-playlist")
        if proxy is _UNSET_PROXY:
            proxy = self.proxy
        if proxy:
            args += ["--proxy", proxy]
        if self.ffmpeg:
            args += ["--ffmpeg-location", self.ffmpeg]
        if use_cookies and is_youtube:
            cookie_file = cookies or self.cookies
            if cookie_file:
                args += ["--cookies", cookie_file]
            elif self.cookies_from_browser:
                # Запасной вариант, если анонимный запрос упёрся в проверку
                # «Sign in to confirm you're not a bot».
                args += ["--cookies-from-browser", self.cookies_from_browser]
        return args

    async def _run(
        self, url: str, extra: list[str], *, no_playlist: bool = True,
        budget: float = 60.0, source: str | None = None,
    ) -> bytes:
        """Запуск yt-dlp с перебором маршрутов до первого успешного.

        YouTube блокирует IP выборочно, поэтому «просит войти» — это повод
        попробовать другой адрес, а не окончательный отказ. Ошибку отдаём
        только когда не прошёл ни один маршрут, причём последнюю, самую
        содержательную. Общий бюджет времени (budget, по умолчанию 60 с)
        не даёт пользователю ждать две минуты на неудачной попытке.

        source — тип источника (youtube/vk/rutube/other); для не-YouTube
        YouTube-клиенты, cookies и PO Token не применяются.
        """
        source = source or _url_source(url)
        key = self._route_key(source)
        attempts = self._attempts_for(source)
        await self._ensure_route_pref()
        deadline = time.monotonic() + budget
        last: DownloadError | None = None
        for route in self._routes(source):
            if time.monotonic() >= deadline:
                break
            blocked_types: set[bool] = set()
            for use_cookies, player_client in attempts:
                if use_cookies in blocked_types:
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 2:
                    break
                cookie_copy = (
                    self._cookie_copy() if use_cookies and source == "youtube" else None
                )
                mode = self._mode_name(use_cookies, player_client)
                process = None
                try:
                    args = [
                        *self._base_args(
                            no_playlist=no_playlist, proxy=route,
                            cookies=str(cookie_copy) if cookie_copy else None,
                            use_cookies=use_cookies, player_client=player_client,
                            source=source,
                        ),
                        *extra,
                    ]
                    try:
                        process = await asyncio.create_subprocess_exec(
                            *args,
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                    except OSError as exc:
                        raise FinalError(
                            "На сервере не установлен yt-dlp — бот не может получить данные.",
                            f"{type(exc).__name__}: {exc}",
                        ) from exc
                    attempt_timeout = min(45.0, max(5.0, remaining))
                    try:
                        stdout, stderr = await asyncio.wait_for(
                            process.communicate(), timeout=attempt_timeout,
                        )
                    except asyncio.TimeoutError:
                        process.kill()
                        await process.communicate()
                        last = SourceUnavailable("yt-dlp не ответил вовремя")
                        log.info(
                            "yt-dlp завис (%s, %s) — пробую дальше",
                            route or "прямо", mode,
                        )
                        break
                    except asyncio.CancelledError:
                        if process.returncode is None:
                            process.kill()
                            with contextlib.suppress(Exception):
                                await process.wait()
                        raise
                finally:
                    self._drop_cookie_copy(cookie_copy)
                if process.returncode == 0:
                    self.last_mode = mode
                    if key not in self._good_routes or self._good_routes[key] != route:
                        log.info(
                            "Маршрут yt-dlp (%s): %s", source,
                            route or "прямое подключение",
                        )
                        self._good_routes[key] = route
                        self._good_route_at = time.monotonic()
                    if route is None:
                        self._direct_blocked.pop(key, None)
                    return stdout
                last = self._error(stderr.decode("utf-8", "replace"), source=source)
                if route is None and not isinstance(last, FinalError):
                    # Прямой маршрут не прошёл (блок/сеть) — 30 минут не пробуем
                    # его первым, но внутри этого маршрута ещё успеем попробовать cookies.
                    self._direct_blocked[key] = time.monotonic() + 1800
                if isinstance(last, NetworkError):
                    # Сеть не работает на этом маршруте — другие режимы
                    # не помогут, сразу переходим к следующему адресу.
                    break
                if isinstance(last, FinalError):
                    # Приватное видео, гео-блок и т.п. — повторять незачем.
                    raise last
                if isinstance(last, BlockedError):
                    # Проверка «не бот»: этот тип попытки (cookies/анонимный)
                    # на данном IP уже не поможет, но другой тип (например,
                    # авторизованные cookies) ещё стоит попробовать.
                    blocked_types.add(use_cookies)
                    log.info(
                        "%s не отдал данные (%s, %s), пробую дальше",
                        "YouTube" if source == "youtube" else "Источник",
                        route or "прямое подключение", mode,
                    )
                    continue
                # Временная странность клиента — пробуем cookies (если есть)
                # или следующий маршрут.
                log.info(
                    "%s не отдал данные (%s, %s), пробую дальше",
                    "YouTube" if source == "youtube" else "Источник",
                    route or "прямое подключение", mode,
                )
            if (
                route is not None and route == self.proxy
                and isinstance(last, BlockedError)
                and source == "youtube"
                and time.monotonic() < self._direct_blocked.get(key, 0.0)
            ):
                # WARP уже упёрся в проверку «не бот», а прямой адрес недавно
                # тоже не прошёл — не тратим время, сразу к Invidious.
                break
        raise last or SourceUnavailable("yt-dlp не смог получить данные.")

    # --- резервный путь через Invidious (когда IP хостинга заблокирован) ---

    def _http_proxies(self) -> list[str | None]:
        """Порядок маршрутов для обычных HTTP-запросов (Invidious, CDN).

        Прямой канал Render обычно в 2–4 раза быстрее WARP, а блокировка
        YouTube не распространяется на сторонние домены. Поэтому если замер
        показал, что direct быстрее, сначала идём напрямую, а через прокси —
        только как запасной вариант.
        """
        if not self.proxy:
            return [None]
        if self._prefer_direct:
            return [None, self.proxy]
        return [self.proxy, None]

    async def _invidious_bases(self) -> list[str]:
        bases: list[str] = []
        for proxy in self._http_proxies():
            try:
                async with httpx.AsyncClient(
                    timeout=6.0, follow_redirects=True, trust_env=False,
                    proxy=proxy,
                ) as client:
                    response = await client.get(INVIDIOUS_INSTANCES_URL)
                if response.status_code == 200:
                    for item in response.json():
                        if not (
                            isinstance(item, list) and len(item) >= 2
                            and isinstance(item[1], dict)
                        ):
                            continue
                        meta = item[1]
                        uri = meta.get("uri")
                        if meta.get("api") and meta.get("type") == "https" and uri:
                            bases.append(str(uri).rstrip("/"))
                if bases:
                    break
            except Exception as exc:  # noqa: BLE001
                log.info(
                    "Список Invidious недоступен (%s): %s: %s",
                    "напрямую" if proxy is None else "через прокси",
                    type(exc).__name__, str(exc)[:160],
                )
        if not bases:
            bases.append(INVIDIOUS_FALLBACK_BASE)
        # Список отсортирован по health; проверять все инстансы подряд
        # слишком долго, первые несколько — заведомо достаточный запас.
        return bases[:8]

    async def _invidious_fetch_from(
        self, base: str, path: str, params: dict[str, str] | None = None,
    ) -> dict:
        """Запрос к одному конкретному инстансу Invidious (без перебора)."""
        last_exc: Exception | None = None
        for proxy in self._http_proxies():
            try:
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(5.0, read=10.0),
                    follow_redirects=True, trust_env=False, verify=False,
                    headers=INVIDIOUS_HEADERS, proxy=proxy,
                ) as client:
                    response = await client.get(base + path, params=params or {})
                break
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
        else:
            raise SourceUnavailable(
                "Инстанс Invidious недоступен.",
                f"{type(last_exc).__name__}: {str(last_exc)[:100]}",
            )
        if response.status_code != 200:
            raise SourceUnavailable(f"Инстанс Invidious ответил HTTP {response.status_code}.")
        try:
            data = response.json()
        except ValueError:
            raise SourceUnavailable("Инстанс Invidious вернул не JSON.")
        if not isinstance(data, dict) or data.get("error"):
            raise SourceUnavailable(
                "Инстанс Invidious вернул ошибку.",
                str((data or {}).get("error") if isinstance(data, dict) else "")[:150],
            )
        return data

    async def _invidious_get(
        self, path: str, params: dict[str, str] | None = None,
    ) -> dict:
        if self._invidious_base and time.monotonic() - self._invidious_at < INVIDIOUS_TTL:
            bases = [self._invidious_base]
        else:
            bases = await self._invidious_bases()
        last_error: object = None
        for base in bases[:6]:
            try:
                data: dict | None = None
                for proxy in self._http_proxies():
                    try:
                        async with httpx.AsyncClient(
                            timeout=httpx.Timeout(6.0, read=12.0),
                            follow_redirects=True, trust_env=False, verify=False,
                            headers=INVIDIOUS_HEADERS, proxy=proxy,
                        ) as client:
                            response = await client.get(base + path, params=params or {})
                    except Exception as exc:  # noqa: BLE001
                        last_error = f"{type(exc).__name__}: {str(exc)[:120]}"
                        continue
                    if response.status_code != 200:
                        last_error = f"HTTP {response.status_code}"
                        continue
                    try:
                        candidate = response.json()
                    except ValueError:
                        last_error = "не JSON"
                        continue
                    if not isinstance(candidate, dict) or candidate.get("error"):
                        last_error = str((candidate or {}).get("error"))[:200]
                        continue
                    data = candidate
                    break
                if data is None:
                    continue
                self._invidious_base = base
                self._invidious_at = time.monotonic()
                return data
            except Exception as exc:  # noqa: BLE001
                last_error = f"{type(exc).__name__}: {str(exc)[:120]}"
                continue
        self._invidious_base = None
        raise SourceUnavailable("Резервный источник YouTube недоступен.", str(last_error or ""))

    # itag YouTube, у которых API не всегда присылает height/qualityLabel.
    _ITAG_HEIGHTS = {
        160: 144, 278: 144, 133: 240, 242: 240, 134: 360, 243: 360,
        135: 480, 244: 480, 136: 720, 247: 720, 137: 1080, 248: 1080,
        299: 1080, 264: 1440, 271: 1440, 266: 2160, 313: 2160,
        17: 144, 36: 240, 18: 360, 22: 720,
    }

    @classmethod
    def _invidious_height(cls, item: dict) -> int:
        label = str(item.get("qualityLabel") or "")
        match = re.match(r"(\d+)p", label)
        if match:
            return int(match.group(1))
        if item.get("height"):
            return int(item.get("height") or 0)
        try:
            return cls._ITAG_HEIGHTS.get(int(item.get("itag") or 0), 0)
        except (TypeError, ValueError):
            return 0

    @classmethod
    def _invidious_heights(cls, data: dict) -> list[int]:
        heights: set[int] = set()
        for item in list(data.get("adaptiveFormats") or []) + list(data.get("formatStreams") or []):
            value = cls._invidious_height(item)
            if value and str(item.get("type") or "").startswith("video/"):
                heights.add(value)
        return sorted(heights, reverse=True)

    @classmethod
    def _pick_invidious_formats(
        cls, data: dict, height: int | None, audio_only: bool,
    ) -> dict[str, dict]:
        adaptive = [f for f in (data.get("adaptiveFormats") or []) if f.get("url")]
        muxed = [f for f in (data.get("formatStreams") or []) if f.get("url")]

        def audio_lang(item: dict) -> str:
            return str(
                item.get("language") or item.get("audioTrack")
                or item.get("audio_track") or "",
            ).strip().lower()

        def is_ru_audio(item: dict) -> bool:
            return audio_lang(item).startswith("ru")

        def audio_rank(item: dict) -> tuple:
            typ = str(item.get("type") or "")
            return (
                1 if is_ru_audio(item) else 0,
                1 if typ.startswith("audio/mp4") else 0,
                int(item.get("bitrate") or 0),
            )

        audios = [f for f in adaptive if str(f.get("type") or "").startswith("audio/")]
        best_audio = max(audios, key=audio_rank) if audios else None
        if audio_only:
            return {"audio": best_audio} if best_audio else {}
        # Для видео со звуком берём самый лёгкий mp4-audio (обычно itag 139,
        # ~53 кбит/с): экономит десятки мегабайт и минуты на медленном WARP.
        # Русскую дорожку предпочитаем, если она есть.
        compact_audio = min(
            audios, key=lambda f: (
                0 if is_ru_audio(f) else 1,
                0 if str(f.get("type") or "").startswith("audio/mp4") else 1,
                int(f.get("bitrate") or 0),
            ),
        ) if audios else None

        def video_rank(item: dict) -> tuple:
            typ = str(item.get("type") or "")
            return (
                cls._invidious_height(item),
                1 if typ.startswith("video/mp4") else 0,
                1 if "avc1" in typ else 0,
                int(item.get("bitrate") or 0),
            )

        limit = height or 1080
        videos = [f for f in adaptive if str(f.get("type") or "").startswith("video/")]
        chosen = [v for v in videos if cls._invidious_height(v) and cls._invidious_height(v) <= limit]
        if not chosen and videos:
            chosen = videos  # у части роликов нет меток качества
        best_video = max(chosen, key=video_rank) if chosen else None
        if best_video and compact_audio:
            return {"video": best_video, "audio": compact_audio}
        muxed_ok = [f for f in muxed if not cls._invidious_height(f) or cls._invidious_height(f) <= limit] or muxed
        if muxed_ok:
            return {"muxed": max(muxed_ok, key=video_rank)}
        return {}

    async def _invidious_info(self, url: str) -> MediaInfo:
        video_id = youtube_id(url)
        if not video_id:
            raise SourceUnavailable("Не удалось определить ID ролика YouTube.")
        data = await self._invidious_get(f"/api/v1/videos/{video_id}")
        if not data.get("title"):
            raise SourceUnavailable("Резервный источник не отдал метаданные.")
        thumb: str | None = None
        area = 0
        for item in data.get("videoThumbnails") or []:
            if not isinstance(item, dict) or not item.get("url"):
                continue
            item_area = int(item.get("width") or 0) * int(item.get("height") or 0) or 1
            if item_area >= area:
                thumb, area = str(item["url"]), item_area
        if thumb and thumb.startswith("/"):
            thumb = (self._invidious_base or INVIDIOUS_FALLBACK_BASE).rstrip("/") + thumb
        return MediaInfo(
            url=url,
            title=str(data.get("title") or "Без названия").strip(),
            uploader=str(data.get("author") or "").strip(),
            duration=int(data.get("lengthSeconds") or 0),
            thumbnail=thumb,
            heights=self._invidious_heights(data),
            view_count=data.get("viewCount"),
            is_live=bool(data.get("liveNow")),
            source="youtube",
            video_id=str(data.get("videoId") or video_id),
            webpage_url=f"https://www.youtube.com/watch?v={video_id}",
            channel_id=str(data.get("authorId") or ""),
            thumbnail_area=area,
        )

    async def _fetch_invidious_formats(
        self,
        video_id: str,
        formats: dict[str, dict],
        dest: Path,
        *,
        max_bytes: int,
        audio_only: bool,
        progress: ProgressCallback | None,
        section: tuple[str, str] | None,
    ) -> Path:
        total_expected = sum(int(f.get("clen") or 0) for f in formats.values())
        completed = 0
        paths: dict[str, Path] = {}
        # Потоки local=true живут на самом инстансе; идём быстрым маршрутом
        # (обычно напрямую с Render), а через WARP — только если не вышло.
        proxies: list[str | None] = self._http_proxies()
        for label, fmt in formats.items():
            suffix = ".m4a" if label == "audio" else ".mp4"
            path = dest / f"{video_id}-{label}{suffix}"
            last_exc: Exception | None = None
            for proxy in proxies:
                written = 0
                try:
                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(10.0, read=15.0), follow_redirects=True,
                        trust_env=False, headers={"User-Agent": "Mozilla/5.0"},
                        proxy=proxy,
                    ) as client:
                        async with client.stream("GET", str(fmt["url"])) as response:
                            if response.status_code not in (200, 206):
                                raise SourceUnavailable(
                                    f"CDN отклонил поток ({response.status_code}).",
                                )
                            limit = (
                                max_bytes if audio_only
                                else max(max_bytes * 2, max_bytes + 64 * 1024 * 1024)
                            )
                            with path.open("wb") as handle:
                                async for chunk in response.aiter_bytes(256 * 1024):
                                    handle.write(chunk)
                                    written += len(chunk)
                                    if max_bytes and written > limit:
                                        raise TooLarge(
                                            written, limit,
                                            kind="аудио" if audio_only else "видео",
                                        )
                                    if progress and total_expected:
                                        progress(min(
                                            99.0,
                                            (completed + written) * 100.0 / total_expected,
                                        ))
                    if written <= 0:
                        raise SourceUnavailable("CDN отдал пустой поток.")
                    break
                except TooLarge:
                    path.unlink(missing_ok=True)
                    raise
                except Exception as exc:  # noqa: BLE001
                    path.unlink(missing_ok=True)
                    last_exc = exc
                    log.info(
                        "Поток Invidious (%s, %s) не скачался: %s",
                        label, "через прокси" if proxy else "напрямую",
                        f"{type(exc).__name__}: {str(exc)[:120]}",
                    )
            else:
                raise SourceUnavailable(
                    "Резервный источник не смог скачать поток.",
                    f"{type(last_exc).__name__}: {str(last_exc)[:250]}",
                )
            paths[label] = path
            completed += path.stat().st_size

        total_size = sum(item.stat().st_size for item in paths.values())
        if audio_only and max_bytes and total_size > max_bytes:
            raise TooLarge(total_size, max_bytes, kind="аудио")
        out = dest / (f"{video_id}.mp3" if audio_only else f"{video_id}.mp4")
        ffmpeg = self.ffmpeg
        if not ffmpeg:
            single = paths.get("muxed") or (paths.get("audio") if audio_only else None)
            if single is None:
                raise SourceUnavailable("Нужен ffmpeg, чтобы склеить видео со звуком.")
            single.replace(out)
            return out
        args = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error"]
        if section:
            start = _parse_seconds(section[0])
            end = _parse_seconds(section[1])
            if start:
                args += ["-ss", str(start)]
            if end and end > start:
                args += ["-t", str(end - start)]
        args += ["-i", str(paths.get("muxed") or paths.get("video") or paths.get("audio"))]
        if not audio_only and "muxed" not in paths:
            args += ["-i", str(paths["audio"])]
        if audio_only:
            args += ["-vn", "-c:a", "libmp3lame", "-b:a", "128k"]
        else:
            args += ["-c", "copy", "-movflags", "+faststart"]
        args.append(str(out))
        process = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await process.communicate()
        if process.returncode != 0 or not out.exists() or out.stat().st_size == 0:
            raise SourceUnavailable(
                "Не удалось склеить видео.", stderr.decode("utf-8", "replace")[-300:],
            )
        for path in paths.values():
            path.unlink(missing_ok=True)
        if progress:
            progress(100.0)
        return out

    async def _invidious_download(
        self,
        url: str,
        dest: Path,
        *,
        height: int | None,
        max_bytes: int,
        audio_only: bool,
        progress: ProgressCallback | None,
        section: tuple[str, str] | None,
    ) -> Path:
        video_id = youtube_id(url)
        if not video_id:
            raise SourceUnavailable("Не удалось определить ID ролика YouTube.")
        last_exc: Exception | None = None
        errors: list[str] = []
        # Сначала самый проверенный инстанс и закэшированный рабочий — без
        # долгого запроса списка инстансов (он сам по себе иногда висит).
        first: list[str] = []
        if self._invidious_base and time.monotonic() - self._invidious_at < INVIDIOUS_TTL:
            first.append(self._invidious_base)
        if INVIDIOUS_FALLBACK_BASE not in first:
            first.append(INVIDIOUS_FALLBACK_BASE)
        started = time.monotonic()
        tried: list[str] = []

        async def attempt(base: str) -> Path:
            try:
                data = await self._invidious_fetch_from(
                    base, f"/api/v1/videos/{video_id}", {"local": "true"},
                )
                formats = self._pick_invidious_formats(data, height, audio_only)
                if not formats:
                    raise SourceUnavailable("Резервный источник не отдал форматы.")
                return await self._fetch_invidious_formats(
                    video_id, formats, dest, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress, section=section,
                )
            except asyncio.CancelledError:
                raise
            except TooLarge:
                for leftover in dest.glob("*"):
                    leftover.unlink(missing_ok=True)
                raise
            except Exception:
                for leftover in dest.glob("*"):
                    leftover.unlink(missing_ok=True)
                raise

        async def run(base: str) -> Path | None:
            nonlocal last_exc
            if base in tried:
                return None
            tried.append(base)
            try:
                result = await attempt(base)
            except TooLarge:
                raise
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                detail = str(getattr(exc, "details", "") or getattr(exc, "user_message", exc))
                errors.append(f"{base.split('//', 1)[-1]}: {detail[:90]}")
                log.info("Invidious (%s) не сработал: %s", base, detail[:140])
                return None
            self._invidious_base = base
            self._invidious_at = time.monotonic()
            self.last_mode = "invidious+proxy"
            log.info("Скачано %s (режим %s, %s)", result.name, self.last_mode, base)
            return result

        # local=true отдаёт потоки через сам инстанс — только они стабильно
        # качаются с чужих IP; local=false (ссылки на googlevideo) часто 403.
        for base in first:
            result = await run(base)
            if result is not None:
                return result
        if time.monotonic() - started < 60:
            try:
                extra = await asyncio.wait_for(self._invidious_bases(), timeout=8)
            except Exception:  # noqa: BLE001
                extra = []
            for base in extra:
                if time.monotonic() - started > 150:
                    errors.append("таймаут перебора инстансов")
                    break
                result = await run(base)
                if result is not None:
                    return result
        if isinstance(last_exc, TooLarge):
            raise last_exc
        raise SourceUnavailable(
            "Резервный источник не смог скачать видео.",
            "; ".join(errors[:5])[:500] or "нет доступных инстансов",
        )

    async def _invidious_comments(self, video_id: str, limit: int) -> list[dict[str, str]]:
        data = await self._invidious_get(f"/api/v1/comments/{video_id}", {"sort_by": "top"})
        result: list[dict[str, str]] = []
        for item in data.get("comments") or []:
            text = str(item.get("content") or "").strip()
            if not text:
                continue
            result.append({
                "author": str(item.get("author") or ""),
                "text": text,
                "likes": str(item.get("likeCount") or 0),
            })
            if len(result) >= limit:
                break
        return result

    async def invidious_probe(self, video_id: str) -> dict:
        """Диагностика резервного источника: метаданные и доступность потоков."""
        report: dict[str, object] = {"video_id": video_id}
        try:
            data = await self._invidious_get(f"/api/v1/videos/{video_id}", {"local": "false"})
            report["meta"] = "ok"
            report["base"] = self._invidious_base or ""
            report["title"] = str(data.get("title") or "")[:60]
            report["heights"] = self._invidious_heights(data)
        except Exception as exc:  # noqa: BLE001
            report["meta"] = f"fail: {str(exc)[:120]}"
            report["details"] = str(getattr(exc, "details", "") or "")[:300]
            report["base"] = self._invidious_base or ""
            return report
        for local in ("false", "true"):
            try:
                payload = await self._invidious_get(f"/api/v1/videos/{video_id}", {"local": local})
            except Exception as exc:  # noqa: BLE001
                report[f"local_{local}"] = f"json fail: {str(exc)[:90]}"
                continue
            formats = self._pick_invidious_formats(payload, 240, False)
            for label, fmt in formats.items():
                started = time.monotonic()
                try:
                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(8.0, read=12.0), follow_redirects=True,
                        trust_env=False, headers={"User-Agent": "Mozilla/5.0"},
                        proxy=self.proxy,
                    ) as client:
                        async with client.stream(
                            "GET", str(fmt["url"]), headers={"Range": "bytes=0-65535"},
                        ) as response:
                            chunk = b""
                            async for part in response.aiter_bytes():
                                chunk += part
                                if len(chunk) >= 65536:
                                    break
                            report[f"local_{local}_{label}"] = {
                                "status": response.status_code,
                                "bytes": len(chunk),
                                "sec": round(time.monotonic() - started, 2),
                            }
                except Exception as exc:  # noqa: BLE001
                    report[f"local_{local}_{label}"] = f"fail: {type(exc).__name__}"
        return report

    async def probe(self, url: str) -> MediaInfo:
        """Метаданные без скачивания."""
        source = detect_source(url)
        # После недавней блокировки YouTube не тратим время на заведомо
        # падающий yt-dlp: метаданные быстро отдаёт Invidious.
        if (
            source == "youtube" and youtube_id(url)
            and time.monotonic() < self._video_blocked_until
        ):
            try:
                self.last_mode = "invidious"
                return await self._invidious_info(url)
            except Exception as exc:  # noqa: BLE001
                log.info(
                    "Invidious не отдал метаданные (%s) — пробую yt-dlp",
                    str(exc)[:120],
                )
        try:
            stdout = await self._run(
                url, ["--dump-single-json", "--skip-download", url], source=source,
            )
        except SourceUnavailable as exc:
            if source != "youtube" or isinstance(exc, FinalError):
                raise
            if isinstance(exc, BlockedError):
                self._video_blocked_until = time.monotonic() + YOUTUBE_YTDLP_COOLDOWN
            log.info(
                "YouTube недоступен через yt-dlp (%s) — беру метаданные через Invidious",
                type(exc).__name__,
            )
            self.last_mode = "invidious"
            return await self._invidious_info(url)
        if source == "youtube":
            self._video_blocked_until = 0.0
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
            source=source,
            video_id=str(data.get("id") or ""),
            webpage_url=data.get("webpage_url") or None,
            thumbnail_area=thumb_area,
            channel_id=str(data.get("channel_id") or data.get("uploader_id") or ""),
        )

    async def clients_report(
        self, url: str, clients: Sequence[str] = CLIENT_CANDIDATES,
    ) -> list[dict[str, object]]:
        """Проверяет по очереди player-клиенты YouTube и возвращает отчёт.

        Нужен только для диагностики (/debug/yt?probe=clients): какие клиенты
        отдают метаданные с конкретного IP, а какие упираются в проверку
        «Sign in to confirm you're not a bot».
        """
        report: list[dict[str, object]] = []
        for client in clients:
            started = time.monotonic()
            args = [
                *self._base_args(
                    use_cookies=False, player_client=client,
                    socket_timeout=8, retries=0,
                ),
                "--dump-single-json", "--skip-download", url,
            ]
            process = None
            try:
                process = await asyncio.create_subprocess_exec(
                    *args,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(), timeout=20,
                )
            except asyncio.TimeoutError:
                if process is not None:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass
                    await process.communicate()
                report.append({
                    "client": client, "ok": False, "error": "timeout",
                    "seconds": round(time.monotonic() - started, 1),
                })
                continue
            except OSError as exc:
                report.append({
                    "client": client, "ok": False, "error": f"OSError: {exc}",
                    "seconds": round(time.monotonic() - started, 1),
                })
                continue
            elapsed = round(time.monotonic() - started, 1)
            if process.returncode == 0:
                report.append({"client": client, "ok": True, "seconds": elapsed})
            else:
                text = stderr.decode("utf-8", "replace")
                line = next(
                    (part.strip() for part in text.splitlines() if "ERROR:" in part),
                    text.strip().splitlines()[-1] if text.strip() else "unknown",
                )
                report.append({
                    "client": client, "ok": False, "seconds": elapsed,
                    "error": line[:160],
                })
        return report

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
            "--extractor-args", f"youtube:max_comments={limit},all,0;comment_sort=top;player_skip=webpage",
            video_url,
        ]
        try:
            stdout = await asyncio.wait_for(self._run(video_url, args), timeout=120)
        except asyncio.TimeoutError:
            raise SourceUnavailable("Комментарии не успели загрузиться.") from None
        except BlockedError:
            video_id = youtube_id(video_url)
            if video_id:
                try:
                    items = await asyncio.wait_for(
                        self._invidious_comments(video_id, limit), timeout=40,
                    )
                    if items:
                        self.last_mode = "invidious"
                        return items
                except Exception as exc:  # noqa: BLE001
                    log.info("Invidious-комментарии не помогли: %s", str(exc)[:120])
            raise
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
        progress: ProgressCallback | None = None,
        section: tuple[str, str] | None = None,
    ) -> Path:
        """Скачать файл в dest и вернуть путь. Бросает TooLarge при превышении max_bytes.

        section — («1:30», «2:00»): качаем только этот кусок (--download-sections),
        фрагменты обычно в 10–100 раз меньше целого ролика.
        """
        source = detect_source(url)
        key = self._route_key(source)
        dest.mkdir(parents=True, exist_ok=True)
        # Если YouTube недавно отверг yt-dlp (проверка «не бот»), не тратим
        # минуты на повторные попытки — сразу качаем через Invidious.
        if (
            source == "youtube" and youtube_id(url)
            and time.monotonic() < self._video_blocked_until
        ):
            log.info("YouTube недавно блокировал yt-dlp — сразу пробую Invidious")
            if progress:
                progress(-1.0)
            try:
                path = await self._invidious_download(
                    url, dest, height=height, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress, section=section,
                )
                log.info("Скачано %s (Invidious)", path.name)
                return path
            except TooLarge:
                raise
            except Exception as exc:  # noqa: BLE001
                self.last_fallback_error = (
                    f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)} "
                    f"| {getattr(exc, 'details', '') or str(exc)}"
                )[:600]
                log.info("Резервный источник не помог: %s", str(exc)[:150])
                for leftover in dest.glob("*"):
                    leftover.unlink(missing_ok=True)
        await self._ensure_route_pref()
        last: DownloadError | None = None
        attempts = self._attempts_for(source)
        for route in self._routes(source):
            blocked_types: set[bool] = set()
            for use_cookies, player_client in attempts:
                if use_cookies in blocked_types:
                    continue
                mode = self._mode_name(use_cookies, player_client)
                try:
                    path = await self._download_via(
                        url, dest, route,
                        height=height, max_bytes=max_bytes, audio_only=audio_only,
                        progress=progress, section=section, use_cookies=use_cookies,
                        player_client=player_client, mode=mode,
                    )
                    if source == "youtube":
                        self._video_blocked_until = 0.0
                    return path
                except (BlockedError, SourceUnavailable) as exc:
                    if isinstance(exc, FinalError):
                        raise
                    stalled = (
                        "завис" in str(getattr(exc, "user_message", "") or "")
                        or "завис" in str(getattr(exc, "details", "") or "")
                    )
                    last = exc
                    log.info(
                        "Маршрут %s не сработал (%s): %s",
                        route or "прямое подключение", mode, type(exc).__name__,
                    )
                    for leftover in dest.glob("*"):
                        leftover.unlink(missing_ok=True)
                    if route is None and not isinstance(exc, FinalError):
                        # Прямой маршрут не сработал — 30 минут сразу идём через WARP.
                        self._direct_blocked[key] = time.monotonic() + 1800
                    if stalled:
                        # Зависшую загрузку сменой клиента не спасти.
                        break
                    if isinstance(exc, BlockedError):
                        # На этом IP данный тип попытки уже не поможет, но
                        # другой (авторизованные cookies или анонимный клиент)
                        # ещё стоит проверить на том же маршруте.
                        blocked_types.add(use_cookies)
                        continue
                    # Как в Borodutch/VideoDownloadBot: если yt-dlp не нашёл
                    # выбранный формат, пробуем mweb с готовым форматом 18
                    # (360p mp4 со звуком), затем best. Для VK/Rutube —
                    # просто лучший доступный формат без YouTube-клиентов.
                    exc_text = f"{exc} {exc.details or ''}".lower()
                    if (
                        isinstance(exc, SourceUnavailable)
                        and ("формат" in exc_text or "format" in exc_text)
                    ):
                        retry_client = "mweb" if source == "youtube" else None
                        retry_format = "18/b" if source == "youtube" else "b"
                        retry_mode = (
                            "anonymous+mweb+18" if source == "youtube" else "anonymous+b"
                        )
                        try:
                            log.info("Формат недоступен — пробую %s", retry_format)
                            path = await self._download_via(
                                url, dest, route,
                                height=height, max_bytes=max_bytes, audio_only=audio_only,
                                progress=progress, section=section, use_cookies=False,
                                player_client=retry_client, mode=retry_mode,
                                format_override=retry_format,
                            )
                            if source == "youtube":
                                self._video_blocked_until = 0.0
                            return path
                        except TooLarge:
                            raise
                        except (BlockedError, SourceUnavailable) as retry_exc:
                            last = retry_exc
                            for leftover in dest.glob("*"):
                                leftover.unlink(missing_ok=True)
                            if isinstance(retry_exc, BlockedError):
                                break
            if (
                route is not None and route == self.proxy
                and isinstance(last, (BlockedError, SourceUnavailable))
                and (
                    isinstance(last, BlockedError)
                    or "завис" in str(getattr(last, "details", "") or "")
                    or "завис" in str(getattr(last, "user_message", "") or "")
                )
                and source == "youtube"
                and time.monotonic() < self._direct_blocked.get(key, 0.0)
            ):
                # WARP уже упёрся в проверку «не бот» или завис, а прямой
                # адрес недавно тоже не прошёл — сразу идём в Invidious.
                log.info("WARP-маршрут не сработал — сразу пробую Invidious")
                break
        if (
            isinstance(last, SourceUnavailable)
            and not isinstance(last, FinalError)
            and source == "youtube"
        ):
            if isinstance(last, BlockedError):
                self._video_blocked_until = time.monotonic() + YOUTUBE_YTDLP_COOLDOWN
            log.info("YouTube заблокировал все клиенты — пробую Invidious")
            if progress:
                progress(-1.0)
            try:
                path = await self._invidious_download(
                    url, dest, height=height, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress, section=section,
                )
                log.info("Скачано %s (Invidious)", path.name)
                return path
            except TooLarge:
                raise
            except Exception as exc:  # noqa: BLE001
                self.last_fallback_error = (
                    f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)} "
                    f"| {getattr(exc, 'details', '') or str(exc)}"
                )[:600]
                log.info("Резервный источник не помог: %s", str(exc)[:150])
        raise last or SourceUnavailable("Не удалось скачать видео.")

    def _download_args(
        self,
        url: str,
        dest: Path,
        *,
        route: str | None,
        height: int | None,
        audio_only: bool,
        section: tuple[str, str] | None,
        use_cookies: bool,
        player_client: str | None,
        cookies: str | None = None,
        format_override: str | None = None,
        socket_timeout: int | None = None,
        retries: int | None = None,
        source: str | None = None,
    ) -> list[str]:
        """Аргументы одного запуска yt-dlp на скачивание."""
        source = source or detect_source(url)
        args = [
            *self._base_args(
                proxy=route,
                cookies=cookies,
                use_cookies=use_cookies, player_client=player_client,
                socket_timeout=socket_timeout, retries=retries,
                source=source,
            ),
            "--newline",
            "--no-part",
            "-f",
            format_override or format_selector(height, audio_only),
            "-o",
            str(dest / "%(id)s.%(ext)s"),
        ]
        if section:
            args += ["--download-sections", f"*{section[0]}-{section[1]}", "--force-keyframes-at-cuts"]
        if audio_only:
            # MP3 с названием, автором и обложкой — в плеере MAX выглядит как трек.
            args += ["-x", "--audio-format", "mp3", "--audio-quality", "128K"]
            if self.ffmpeg and source == "youtube":
                args += [
                    "--embed-metadata", "--embed-thumbnail",
                    "--convert-thumbnails", "jpg",
                ]
        else:
            # Ускоряем большие загрузки: 2 параллельных потока по 10 МБ
            # (на Render Free больше не стоит — 512 МБ RAM и 0.1 CPU).
            if not section:
                args += ["--http-chunk-size", "10M", "--concurrent-fragments", "2"]
            args += ["--merge-output-format", "mp4"]
        args.append(url)
        return args

    async def _download_via(
        self,
        url: str,
        dest: Path,
        route: str | None,
        *,
        height: int | None,
        max_bytes: int,
        audio_only: bool,
        progress: ProgressCallback | None,
        section: tuple[str, str] | None = None,
        use_cookies: bool = True,
        player_client: str | None = None,
        mode: str = "",
        socket_timeout: int | None = None,
        retries: int | None = None,
        format_override: str | None = None,
    ) -> Path:
        source = detect_source(url)
        # Cookies YouTube передаём только самому YouTube: VK/Rutube в них не
        # нуждаются, а чужой cookie-jar может только помешать.
        cookie_copy = (
            self._cookie_copy() if use_cookies and source == "youtube" else None
        )
        process = None
        if progress:
            progress(-1.0)  # новая попытка — сбрасываем шкалу на плашке
        try:
            args = self._download_args(
                url, dest, route=route, height=height, audio_only=audio_only,
                section=section, use_cookies=use_cookies,
                player_client=player_client,
                cookies=str(cookie_copy) if cookie_copy else None,
                format_override=format_override,
                socket_timeout=socket_timeout, retries=retries,
                source=source,
            )
            try:
                process = await asyncio.create_subprocess_exec(
                    *args,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                )
            except OSError as exc:
                raise FinalError(
                    "На сервере не установлен yt-dlp — скачивание сейчас недоступно.",
                    f"{type(exc).__name__}: {exc}",
                ) from exc
            assert process.stdout is not None
            tail: list[str] = []
            last_percent = -1.0
            progress_at = time.monotonic()
            postprocess_sent = False
            while True:
                # Во время склейки/ремукса ffmpeg молчит долго — это не
                # зависание. До и во время загрузки прогресс идёт постоянно,
                # поэтому 45 с тишины там означают реальную проблему.
                last_line = tail[-1] if tail else ""
                postprocess = any(
                    marker in last_line
                    for marker in ("[Merger]", "[VideoRemuxer]", "[ExtractAudio]", "[Fixup")
                )
                idle_timeout = 180.0 if postprocess else 45.0
                try:
                    raw = await asyncio.wait_for(process.stdout.readline(), timeout=idle_timeout)
                except asyncio.TimeoutError:
                    process.kill()
                    await process.wait()
                    raise SourceUnavailable(
                        "yt-dlp завис",
                        f"нет вывода {int(idle_timeout)} с: " + " | ".join(tail[-4:]),
                    )
                if not raw:
                    break
                line = raw.decode("utf-8", "replace").strip()
                if line:
                    tail.append(line)
                    del tail[:-20]
                if postprocess and progress and not postprocess_sent:
                    postprocess_sent = True
                    progress(DownloadProgress(percent=100.0, stage="postprocess"))
                stat = parse_progress_line(line)
                if stat and progress:
                    if last_percent < 0 or stat.percent - last_percent >= 0.5:
                        last_percent = stat.percent
                        progress_at = time.monotonic()
                    progress(stat)
                if last_percent >= 0 and time.monotonic() - progress_at > STALL_TIMEOUT:
                    process.kill()
                    await process.wait()
                    raise SourceUnavailable(
                        "yt-dlp завис",
                        f"загрузка стоит на {last_percent:.0f}% "
                        f"{int(STALL_TIMEOUT)} с: " + " | ".join(tail[-3:]),
                    )
            code = await process.wait()
        except asyncio.CancelledError:
            if process is not None:
                process.kill()
                await process.wait()
            raise
        finally:
            self._drop_cookie_copy(cookie_copy)

        if code != 0:
            raise self._error("\n".join(tail), source=source)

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
        self.last_mode = (
            (mode or self._mode_name(use_cookies, player_client))
            + ("+direct" if route is None else "+warp")
        )
        key = self._route_key(source)
        if key not in self._good_routes or self._good_routes[key] != route:
            self._good_routes[key] = route
            self._good_route_at = time.monotonic()
        if route is None:
            self._direct_blocked.pop(key, None)
        log.info("Скачано %s (%s), режим %s", path.name, human_size(size), self.last_mode)
        return path

    async def speed_probe(self) -> list[dict[str, object]]:
        """Замерить скорость скачивания через каждый маршрут (для /debug/yt)."""
        routes: list[str | None] = []
        for item in [self.proxy, *self.proxy_pool, None]:
            if item not in routes:
                routes.append(item)
        url = "https://speed.cloudflare.com/__down?bytes=1500000"
        results: list[dict[str, object]] = []

        async def measure(label: str, proxy: str | None) -> None:
            started = time.monotonic()
            try:
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(10.0, read=15.0), trust_env=False, proxy=proxy,
                ) as client:
                    response = await client.get(url)
                elapsed = max(0.001, time.monotonic() - started)
                size = len(response.content)
                results.append({
                    "route": label, "ok": response.status_code == 200,
                    "status": response.status_code, "bytes": size,
                    "seconds": round(elapsed, 2),
                    "mbps": round(size / elapsed / 1024 / 1024, 2),
                })
            except Exception as exc:  # noqa: BLE001
                results.append({
                    "route": label, "ok": False,
                    "error": f"{type(exc).__name__}: {str(exc)[:120]}",
                })

        await asyncio.gather(
            *(measure("proxy" if route else "direct", route) for route in routes)
        )
        return results

    def _error(self, output: str, source: str = "youtube") -> DownloadError:
        """Переводит типовые ошибки yt-dlp в понятный пользователю текст.

        Порядок проверок важен: приватное видео тоже просит «войти», а
        гео-блокировка часто приходит вместе с текстом про страну — поэтому
        более конкретные случаи разбираем раньше общих. Для VK/Rutube текст
        не упоминает YouTube.
        """
        text = (output or "").lower()
        youtube = source == "youtube"
        if (
            "ssl" in text and ("unexpected_eof" in text or "handshake" in text)
            or "timed out" in text
            or "connection reset" in text
            or "temporary failure in name resolution" in text
            or "unable to download api page" in text
            or "failed to resolve" in text
        ):
            return NetworkError(
                ("YouTube временно недоступен. " if youtube else "Источник временно недоступен. ")
                + "Попробуйте ещё раз через минуту или откройте ролик по ссылке.",
                output,
            )
        if "sign in to confirm" in text or "not a bot" in text or "cookies" in text and "confirm" in text:
            return BlockedError(
                ("YouTube временно не даёт скачать этот ролик. " if youtube
                 else "Источник временно не даёт скачать этот ролик. ")
                + "Попробуйте позже или откройте его по ссылке.",
                output,
            )
        if "requested format is not available" in text:
            return SourceUnavailable("Выбранное качество недоступно — попробуйте другое.", output)
        if "ffmpeg" in text and ("not installed" in text or "not found" in text or "no such file" in text):
            return FinalError(
                "Не удалось обработать видео на сервере. Попробуйте другое качество "
                "или откройте ролик по ссылке.",
                output,
            )
        if "private video" in text or "is private" in text:
            return FinalError(
                "Видео приватное: его видит только автор и приглашённые. "
                "Файлом прислать не получится — попросите у автора доступ или другую ссылку.",
                output,
            )
        if "members-only" in text or "join this channel" in text:
            return FinalError(
                "Видео доступно только участникам канала (спонсорам). Файлом прислать не получится.",
                output,
            )
        if "age" in text and ("restricted" in text or "confirm your age" in text):
            return SourceUnavailable(
                "Видео с возрастным ограничением — источник требует вход в аккаунт. "
                + ("Откройте его по ссылке в браузере или приложении YouTube." if youtube
                   else "Откройте его по ссылке в браузере."),
                output,
            )
        if (
            "available in your country" in text
            or "not available in this country" in text
            or "geo" in text and "restrict" in text
            or "geo-restricted" in text
        ):
            return FinalError(
                "Видео заблокировано в регионе сервера бота (гео-ограничение). "
                "Откройте его по ссылке — в вашем регионе оно может работать.",
                output,
            )
        if "live event will begin" in text or "premieres in" in text:
            return FinalError("Премьера или эфир ещё не начались — попробуйте позже.", output)
        if "login" in text or "sign in" in text:
            return SourceUnavailable("Видео требует входа в аккаунт — откройте его по ссылке в браузере.", output)
        if "unsupported" in text and "url" in text:
            return FinalError("Для этой ссылки нет видео или это не поддерживаемый сайт.", output)
        if "is not a valid url" in text:
            return FinalError("Это не похоже на ссылку на видео.", output)
        if "video unavailable" in text or "not found" in text or "does not exist" in text:
            return FinalError("Видео недоступно: удалено, скрыто или ссылка неверна.", output)
        if "unsupported url" in text:
            return FinalError("Этот сайт не поддерживается.", output)
        if "timed out" in text or "timeout" in text:
            return SourceUnavailable("Источник не ответил вовремя — попробуйте ещё раз.", output)
        log.warning("yt-dlp: %s", output[-1500:])
        return SourceUnavailable("Не удалось скачать видео. Попробуйте позже.", output)

