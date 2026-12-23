"""Тексты, форматирование и клавиатуры бота — без привязки к MAX API.

Здесь только чистое представление: карточка ролика, меню, подписи,
обложки и обрезка HTML. Логика чата и сеть живут в bot.py/server.py.
"""

from __future__ import annotations

import html
import re
from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, urlparse

from downloader import MediaInfo, bitrate_for_height, detect_source, human_size
from models import Session

TEXT_LIMIT = 4000
# Предел длины подписи к обложке: в MAX это текст сообщения с картинкой.
COVER_CAPTION_LIMIT = 1024
# Обложку просим у YouTube в самом крупном размере; остальные — запасные варианты.
YT_THUMB_MAX = "https://i.ytimg.com/vi/{video_id}/maxresdefault.jpg"
YT_THUMB_FALLBACKS = (
    "https://i.ytimg.com/vi/{video_id}/sddefault.jpg",
    "https://i.ytimg.com/vi/{video_id}/hqdefault.jpg",
)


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


def watch_url(session: Session) -> str:
    """Страница просмотра для кнопки «Смотреть»: у YouTube — канонический watch?v=…"""
    info = session.info
    if info.source == "youtube":
        video_id = youtube_video_id(info.webpage_url or session.url)
        if video_id:
            return f"https://www.youtube.com/watch?v={video_id}"
    return info.webpage_url or session.url


def original_url(session: Session) -> str:
    """«Оригинал» — ровно та ссылка, которую прислал пользователь."""
    return session.url


def cover_urls(info: MediaInfo) -> list[str]:
    """Варианты обложки от самого крупного к запасным."""
    urls: list[str] = []
    video_id = youtube_video_id(info.webpage_url or info.url)
    maxres = YT_THUMB_MAX.format(video_id=video_id) if video_id else None
    if info.thumbnail and info.thumbnail_area > 1280 * 720:
        urls.append(info.thumbnail)
    if maxres:
        urls.append(maxres)
    if info.thumbnail:
        urls.append(info.thumbnail)
    if video_id:
        urls.extend(template.format(video_id=video_id) for template in YT_THUMB_FALLBACKS)
    return list(dict.fromkeys(urls))


def cover_caption(session: Session) -> str:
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
        "<b>Youmax</b> — видео из YouTube, VK и Rutube прямо в чате.\n"
        "Пришлите ссылку или название — покажу карточку, включу видео "
        "в плеере MAX или скачаю файл.\n\n"
        "▶ <b>Смотреть</b> — лента под ваши интересы\n"
        "🔎 <b>Найти</b> — тренды, Shorts, поиск и плейлисты\n"
        "📚 <b>Моё</b> — история, «Позже», подписки и статистика\n\n"
        "<i>Понимаю YouTube (Shorts, плейлисты), VK Видео и Rutube. "
        f"Файлы — до {max_mb} МБ.</i>"
    )


def hint_keyboard() -> list[list[dict[str, Any]]]:
    """Главное меню: три понятных раздела, без россыпи кнопок."""
    return [
        [{"type": "callback", "text": "▶ Смотреть", "payload": "foryou"}],
        [
            {"type": "callback", "text": "🔎 Найти", "payload": "find"},
            {"type": "callback", "text": "📚 Моё", "payload": "library"},
        ],
    ]


def find_keyboard() -> list[list[dict[str, Any]]]:
    return [
        [
            {"type": "callback", "text": "🔥 Тренды", "payload": "goto|trend|all|1"},
            {"type": "callback", "text": "⚡ Shorts", "payload": "shorts"},
        ],
        [{"type": "callback", "text": "🔍 Поиск по названию", "payload": "search"}],
        [{"type": "callback", "text": "🏠 Меню", "payload": "home"}],
    ]


def plural(value: int, one: str, few: str, many: str) -> str:
    """Русское склонение по числу: 1 ролик, 2 ролика, 5 роликов."""
    value = abs(int(value))
    if value % 10 == 1 and value % 100 != 11:
        return one
    if 2 <= value % 10 <= 4 and not 12 <= value % 100 <= 14:
        return few
    return many


def library_summary(rows: Iterable[Any] | None) -> str:
    """«5 роликов · 42:10» — сколько всего и как долго смотреть."""
    items = [row for row in (rows or ()) if row is not None]
    if not items:
        return ""
    total = sum(int(getattr(item, "duration", 0) or 0) for item in items)
    count = len(items)
    head = f"{count} {plural(count, 'ролик', 'ролика', 'роликов')}"
    if total:
        head += f" · {human_duration(total)}"
    return head


def progress_bar(percent: float, width: int = 10) -> str:
    """Полоска прогресса: работает в любом чате, без картинок и шрифтов."""
    filled = max(0, min(width, int(round(width * max(0.0, float(percent)) / 100))))
    return "▰" * filled + "▱" * (width - filled)


def download_plate(
    label: str,
    percent: float | None,
    *,
    elapsed: float = 0.0,
    attempt: int = 0,
    queued: int = 0,
    total_bytes: int = 0,
    speed_bps: float = 0.0,
    eta: int = 0,
    stage: str = "",
) -> str:
    """Одна понятная строка про загрузку: очередь, прогресс, скорость, время."""
    suffix = f" · попытка {attempt}" if attempt > 1 else ""
    if queued > 0:
        return f"⏳ В очереди за загрузкой… (вы {queued}-й){suffix}"
    if stage == "postprocess":
        return f"🎬 Скачано — обрабатываю {label}…"
    if percent is None or percent < 0:
        return f"⏳ Скачиваю {label}…{suffix}"
    parts = [f"⬇️ Скачиваю {label} · {percent:.0f}%"]
    if total_bytes:
        parts.append(human_size(total_bytes))
    if speed_bps:
        parts.append(f"{human_size(speed_bps)}/с")
    if eta and percent < 99.5:
        parts.append(f"осталось {human_duration(eta)}")
    elif elapsed >= 3:
        parts.append(f"{elapsed:.0f} с")
    return f"{' · '.join(parts)}{suffix}\n{progress_bar(percent)}"


def playlist_link(link: str) -> str | None:
    """Ссылка на плейлист YouTube, если в ссылке есть list= (кроме миксов RD…)."""
    raw = (link or "").strip()
    if not raw:
        return None
    parsed = urlparse(raw if "://" in raw else f"https://{raw}")
    host = (parsed.hostname or "").lower()
    if not (host.endswith("youtube.com") or host.endswith("youtu.be")):
        return None
    query = parse_qs(parsed.query)
    playlist_id = (query.get("list") or [""])[0]
    if not playlist_id or playlist_id.startswith("RD"):
        return None
    return f"https://www.youtube.com/playlist?list={playlist_id}"


def playlist_url(link: str) -> str | None:
    """Ссылка на плейлист, если в ней нет отдельного ролика (v=…).

    Ссылку с роликом и списком открываем карточкой: человек выбрал видео,
    а «📃 Весь плейлист» будет в разделе «⋯ Ещё».
    """
    raw = (link or "").strip()
    if not raw:
        return None
    parsed = urlparse(raw if "://" in raw else f"https://{raw}")
    if (parse_qs(parsed.query).get("v") or [""])[0]:
        return None
    return playlist_link(raw)


def short_button(text: str, limit: int = 38) -> str:
    text = " ".join(str(text or "").split())
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip(" .,:;—–-") + "…"


# Псевдоним для прежних вызовов внутри bot.py.
_short_button = short_button


def estimated_size_mb(info: MediaInfo, height: int) -> int:
    """Та же оценка, что и в MediaInfo, но для конкретного качества."""
    if not info.duration:
        return 0
    return int(info.duration * bitrate_for_height(height) * 1024 * 1024 / 8 / 1024 / 1024)


def build_card(
    session: Session,
    limit_mb: int = 240,
    *,
    liked: bool = False,
    saved: bool = False,
    back: str = "home",
) -> tuple[str, list[list[dict[str, Any]]]]:
    """Текст карточки и простая клавиатура: одно главное действие."""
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
        lines.append(f"⚠️ Длинный ролик: высокое качество может не влезть в {limit_mb} МБ")

    like_text = "💔 Убрать из избранного" if liked else "❤ В избранное"
    save_text = "✅ В «Позже»" if saved else "💾 Позже"
    rows: list[list[dict[str, Any]]] = [
        [
            {"type": "callback", "text": "▶ Смотреть", "payload": f"watch|{session.sid}"},
            {"type": "callback", "text": "⬇ Скачать", "payload": f"quality|{session.sid}"},
        ],
        [
            {"type": "callback", "text": "🎵 MP3", "payload": f"au|{session.sid}"},
            {"type": "callback", "text": like_text, "payload": f"like|{session.sid}"},
            {"type": "callback", "text": save_text, "payload": f"later|{session.sid}"},
        ],
        [
            {"type": "callback", "text": "← Назад", "payload": f"goto|{back}"},
            {"type": "callback", "text": "⋯ Ещё", "payload": f"more|{session.sid}"},
            {"type": "callback", "text": "🏠 Меню", "payload": "home"},
        ],
    ]
    return fit_lines(lines), rows


def build_caption(session: Session) -> str:
    info = session.info
    meta = [value for value in (info.uploader, human_duration(info.duration)) if value]
    caption = f"<b>{html.escape(info.title)}</b>"
    if meta:
        caption += "\n" + html.escape(" · ".join(meta))
    return caption[:TEXT_LIMIT]


def mime_for(path: Any, audio: bool) -> str:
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


_mime_for = mime_for


def _cut_html(text: str, limit: int) -> str:
    """Обрезает текст, не разрывая HTML-теги и сущности."""
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    head = text[:limit]
    head = re.sub(r"<[^<>]*$", "", head)
    head = re.sub(r"&[a-zA-Z#0-9]*$", "", head)
    return head


def safe_url(url: str) -> str:
    """Адрес для атрибута href: только http(s) и без символов, рвущих HTML."""
    cleaned = (url or "").strip().replace('"', "%22").replace("<", "%3C").replace(">", "%3E")
    return cleaned if cleaned.startswith(("http://", "https://")) else ""


def fit_lines(lines: Sequence[str], limit: int = TEXT_LIMIT) -> str:
    """Склеивает строки в текст не длиннее limit, не разрывая HTML-теги."""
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
