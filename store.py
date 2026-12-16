"""Локальная «библиотека» бота: история, «Позже», ❤, подписки, настройки.

MAX не хранит для нас ничего между сообщениями, а память процесса на хостинге
пропадает при рестарте. SQLite решает это дёшево: один файл, без сервиса.
База лежит в DATA_DIR (по умолчанию — рядом с кодом на диске, на хостинге —
во временной папке контейнера).
"""

from __future__ import annotations

import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

log = logging.getLogger("store")

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    user_id INTEGER PRIMARY KEY,
    quality INTEGER NOT NULL DEFAULT 720,
    notify  INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS history (
    user_id INTEGER NOT NULL,
    video_id TEXT NOT NULL,
    title TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL,
    ts REAL NOT NULL,
    PRIMARY KEY (user_id, ts)
);
CREATE TABLE IF NOT EXISTS saved (
    user_id INTEGER NOT NULL,
    video_id TEXT NOT NULL,
    title TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL,
    ts REAL NOT NULL,
    PRIMARY KEY (user_id, video_id)
);
CREATE TABLE IF NOT EXISTS liked (
    user_id INTEGER NOT NULL,
    video_id TEXT NOT NULL,
    title TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL,
    ts REAL NOT NULL,
    PRIMARY KEY (user_id, video_id)
);
CREATE TABLE IF NOT EXISTS subs (
    user_id INTEGER NOT NULL,
    channel_id TEXT NOT NULL,
    channel_title TEXT NOT NULL DEFAULT '',
    last_video_id TEXT NOT NULL DEFAULT '',
    ts REAL NOT NULL,
    PRIMARY KEY (user_id, channel_id)
);
CREATE INDEX IF NOT EXISTS idx_history_user ON history(user_id, ts DESC);
"""


@dataclass
class VideoRow:
    video_id: str
    title: str
    channel: str
    url: str
    ts: float = 0.0


class Store:
    """Все записи бота. Один файл базы, обычный sqlite3 без магии."""

    def __init__(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.executescript(SCHEMA)
        self._db.commit()
        log.info("База открыта: %s", path)

    def close(self) -> None:
        with_suppress = getattr(self._db, "close", None)
        if with_suppress:
            with_suppress()

    # --- настройки ----------------------------------------------------------

    def quality(self, user_id: int, default: int = 720) -> int:
        row = self._db.execute(
            "SELECT quality FROM settings WHERE user_id=?", (user_id,)
        ).fetchone()
        return int(row[0]) if row else default

    def set_quality(self, user_id: int, quality: int) -> None:
        self._db.execute(
            "INSERT INTO settings(user_id, quality) VALUES(?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET quality=excluded.quality",
            (user_id, quality),
        )
        self._db.commit()

    def notify(self, user_id: int, default: bool = True) -> bool:
        row = self._db.execute(
            "SELECT notify FROM settings WHERE user_id=?", (user_id,)
        ).fetchone()
        return bool(row[0]) if row else default

    def set_notify(self, user_id: int, enabled: bool) -> None:
        self._db.execute(
            "INSERT INTO settings(user_id, notify) VALUES(?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET notify=excluded.notify",
            (user_id, int(enabled)),
        )
        self._db.commit()

    # --- общие списки видео -------------------------------------------------

    def _add_video(self, table: str, user_id: int, item: dict[str, object]) -> None:
        self._db.execute(
            f"INSERT OR REPLACE INTO {table}(user_id, video_id, title, channel, url, ts) "
            "VALUES(?,?,?,?,?,?)",
            (
                user_id,
                str(item.get("video_id") or ""),
                str(item.get("title") or ""),
                str(item.get("channel") or ""),
                str(item.get("url") or ""),
                time.time(),
            ),
        )
        self._db.commit()

    def _list_videos(self, table: str, user_id: int, limit: int = 20) -> list[VideoRow]:
        rows = self._db.execute(
            f"SELECT video_id, title, channel, url, ts FROM {table} "
            f"WHERE user_id=? ORDER BY ts DESC LIMIT ?",
            (user_id, limit),
        ).fetchall()
        return [VideoRow(*row) for row in rows]

    def _remove_video(self, table: str, user_id: int, video_id: str) -> None:
        self._db.execute(
            f"DELETE FROM {table} WHERE user_id=? AND video_id=?", (user_id, video_id)
        )
        self._db.commit()

    # --- история ------------------------------------------------------------

    def add_history(self, user_id: int, item: dict[str, object]) -> None:
        """История ограничена 200 записями на человека — старые вытесняются."""
        self._add_video("history", user_id, item)
        self._db.execute(
            "DELETE FROM history WHERE user_id=? AND ts NOT IN "
            "(SELECT ts FROM history WHERE user_id=? ORDER BY ts DESC LIMIT 200)",
            (user_id, user_id),
        )
        self._db.commit()

    def history(self, user_id: int, limit: int = 10) -> list[VideoRow]:
        return self._list_videos("history", user_id, limit)

    def clear_history(self, user_id: int) -> None:
        self._db.execute("DELETE FROM history WHERE user_id=?", (user_id,))
        self._db.commit()

    # --- «Позже» и ❤ ----------------------------------------------------------

    def add_saved(self, user_id: int, item: dict[str, object]) -> None:
        self._add_video("saved", user_id, item)

    def remove_saved(self, user_id: int, video_id: str) -> None:
        self._remove_video("saved", user_id, video_id)

    def saved(self, user_id: int, limit: int = 20) -> list[VideoRow]:
        return self._list_videos("saved", user_id, limit)

    def in_saved(self, user_id: int, video_id: str) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM saved WHERE user_id=? AND video_id=?", (user_id, video_id)
        ).fetchone()
        return bool(row)

    def add_liked(self, user_id: int, item: dict[str, object]) -> None:
        self._add_video("liked", user_id, item)

    def remove_liked(self, user_id: int, video_id: str) -> None:
        self._remove_video("liked", user_id, video_id)

    def liked(self, user_id: int, limit: int = 20) -> list[VideoRow]:
        return self._list_videos("liked", user_id, limit)

    def in_liked(self, user_id: int, video_id: str) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM liked WHERE user_id=? AND video_id=?", (user_id, video_id)
        ).fetchone()
        return bool(row)

    # --- подписки -------------------------------------------------------------

    def subscribe(self, user_id: int, channel_id: str, channel_title: str) -> None:
        self._db.execute(
            "INSERT OR REPLACE INTO subs(user_id, channel_id, channel_title, last_video_id, ts) "
            "VALUES(?,?,?,?,?)",
            (user_id, channel_id, channel_title, "", time.time()),
        )
        self._db.commit()

    def unsubscribe(self, user_id: int, channel_id: str) -> None:
        self._db.execute(
            "DELETE FROM subs WHERE user_id=? AND channel_id=?", (user_id, channel_id)
        )
        self._db.commit()

    def is_subscribed(self, user_id: int, channel_id: str) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM subs WHERE user_id=? AND channel_id=?", (user_id, channel_id)
        ).fetchone()
        return bool(row)

    def channels_to_check(self) -> list[tuple[int, str, str, str]]:
        """Подписки всех пользователей с уведомлениями: (user_id, channel_id, title, last_video_id)."""
        rows = self._db.execute(
            "SELECT s.user_id, s.channel_id, s.channel_title, s.last_video_id "
            "FROM subs s JOIN settings st ON st.user_id = s.user_id AND st.notify = 1"
        ).fetchall()
        return [(int(r[0]), str(r[1]), str(r[2]), str(r[3])) for r in rows]

    def all_users(self) -> list[int]:
        """Все, кто хоть раз пользовался ботом — для рассылки обновлений."""
        rows = self._db.execute(
            "SELECT DISTINCT user_id FROM ("
            "SELECT user_id FROM history UNION "
            "SELECT user_id FROM saved UNION "
            "SELECT user_id FROM liked UNION "
            "SELECT user_id FROM subs UNION "
            "SELECT user_id FROM settings)"
        ).fetchall()
        return [int(row[0]) for row in rows]

    def mark_last_video(self, user_id: int, channel_id: str, video_id: str) -> None:
        self._db.execute(
            "UPDATE subs SET last_video_id=?, ts=? WHERE user_id=? AND channel_id=?",
            (video_id, time.time(), user_id, channel_id),
        )
        self._db.commit()


def default_db_path() -> Path:
    base = os.environ.get("DATA_DIR")
    if base:
        return Path(base) / "youmax.db"
    return Path(__file__).resolve().parent / "data" / "youmax.db"
