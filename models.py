"""Модели данных бота: сессия карточки и сохранённая лента.

Вынесены отдельно, чтобы ui.py и recommend.py не импортировали bot.py
(иначе получился бы циклический импорт).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from downloader import MediaInfo


@dataclass
class Session:
    sid: str
    url: str
    info: MediaInfo
    created: float


@dataclass
class FeedContext:
    """Сохранённая лента — чтобы «← Назад» возвращал именно к ней."""

    items: list[MediaInfo]
    title: str
    back: str = "home"
    footer: list[list[dict[str, Any]]] | None = None
    chips: tuple[str, ...] = ()
    active_chip: str = ""
    reasons: list[str] = field(default_factory=list)
