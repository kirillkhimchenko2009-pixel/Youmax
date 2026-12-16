"""Пул прокси для плеера: YouTube отсюда напрямую недоступен, а через пул — работает.

Список берётся из переменной окружения PROXY_POOL (через запятую) и, если она
пуста, из pool_status.json приложения DeepAI Code VPN — там лежат уже
проверенные адреса. Если не работает ни один, остаётся прямое подключение:
на домашнем IP YouTube обычно открыт.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

log = logging.getLogger("proxies")

# Прокси живут недолго: после блокировки держим его в покое и идём дальше.
DEAD_SECONDS = 300
# Как часто перечитываем файл пула приложения — там появляются новые живые адреса.
REFRESH_SECONDS = 60


def default_pool_file() -> Path:
    appdata = os.environ.get("APPDATA")
    base = Path(appdata) if appdata else Path.home() / "AppData" / "Roaming"
    return base / "DeepAI Code VPN" / "Relay" / "pool_status.json"


def _normalize(raw: str) -> str:
    value = raw.strip()
    if not value:
        return ""
    if "://" not in value:
        value = "http://" + value
    return value


def read_pool(pool_file: str | Path | None) -> list[str]:
    """Живые прокси из файла приложения; молча пустой список, если файла нет."""
    path = Path(pool_file) if pool_file else default_pool_file()
    if not path.is_file():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        log.warning("Пул прокси не прочитан: %s", exc)
        return []
    items = data.get("working") if isinstance(data, dict) else None
    return [item for item in (_normalize(str(raw)) for raw in items or []) if item]


def parse_env(value: str | None) -> list[str]:
    return [item for item in (_normalize(raw) for raw in (value or "").split(",")) if item]


class ProxyPool:
    """Отдаёт рабочий прокси и запоминает, какие сейчас не работают.

    Бесплатные прокси живут минуты, поэтому список обновляется из файла
    пула VPN-приложения в фоне, а перед выдачей адрес проверяется —
    быстрым запросом к YouTube, а не полноценным разбором видео.
    """

    def __init__(self, items: list[str], *, direct_fallback: bool = True,
                 pool_file: str | Path | None = None) -> None:
        self.items = list(dict.fromkeys(items))
        self.direct_fallback = direct_fallback
        self.pool_file = pool_file or default_pool_file()
        self._dead: dict[str, float] = {}
        self._good: str | None = None
        self._tunnel: str | None = None
        self._last_refresh = 0.0

    @property
    def primary(self) -> str | None:
        """Прокси VPN-туннеля — самый надёжный путь к YouTube, если поднят."""
        return self._tunnel

    def set_primary(self, proxy: str | None) -> None:
        if proxy is None:
            self.items = [item for item in self.items if item != self._tunnel]
            self._tunnel = None
            return
        self._tunnel = proxy
        self.items = [proxy, *[item for item in self.items if item != proxy]]
        self._good = proxy
        self._dead.pop(proxy, None)

    @classmethod
    def from_env(cls, *, pool_file: str | None = None) -> "ProxyPool":
        """PROXY_POOL из env; иначе файл пула VPN-приложения."""
        env_items = parse_env(os.environ.get("PROXY_POOL"))
        file_path = os.environ.get("PROXY_POOL_FILE") or pool_file
        file_items = [] if env_items else read_pool(file_path)
        return cls([*env_items, *file_items], pool_file=file_path)

    def refresh(self) -> None:
        """Подмешивает свежие адреса из файла пула (env имеет приоритет)."""
        if os.environ.get("PROXY_POOL"):
            return
        if time.monotonic() - self._last_refresh < REFRESH_SECONDS and self.alive():
            return
        self._last_refresh = time.monotonic()
        fresh = read_pool(self.pool_file)
        for item in fresh:
            if item not in self.items:
                log.info("Новый прокси из пула приложения: %s", item)
                self.items.append(item)
            elif self._dead.get(item, 0) > time.monotonic() and item in fresh:
                # Файл считает его живым — даём второй шанс раньше срока.
                self._dead.pop(item, None)

    async def validate(self, proxy: str, *, timeout: float = 8.0) -> bool:
        """Живой ли прокси: быстрый запрос к YouTube без разбора видео."""
        try:
            import httpx

            async with httpx.AsyncClient(proxy=proxy, timeout=timeout, follow_redirects=False) as client:
                response = await client.head("https://www.youtube.com/", headers={"User-Agent": "Mozilla/5.0"})
            return response.status_code < 500
        except Exception:  # noqa: BLE001
            return False

    async def working(self) -> list[str | None]:
        """order() с проверкой: плохие адреса отбрасываются до тяжёлых запросов."""
        self.refresh()
        candidates = self.order()
        checked: list[str | None] = []
        for proxy in candidates:
            if proxy is not None and not await self.validate(proxy):
                self.mark_dead(proxy)
                continue
            checked.append(proxy)
        return checked or self.order()

    def __len__(self) -> int:
        return len(self.items)

    def alive(self) -> list[str]:
        now = time.monotonic()
        return [item for item in self.items if self._dead.get(item, 0.0) <= now]

    def order(self) -> list[str | None]:
        """Текущий удачный адрес первым, затем остальные живые, в конце — прямое."""
        alive = self.alive()
        if self._good and self._good in alive:
            alive.remove(self._good)
            alive.insert(0, self._good)
        return [*alive, None] if self.direct_fallback else alive

    def mark_ok(self, proxy: str | None) -> None:
        if proxy is None:
            return
        if proxy != self._good:
            log.info("Плеер использует прокси %s", proxy)
            self._good = proxy
        self._dead.pop(proxy, None)

    def mark_dead(self, proxy: str | None) -> None:
        if proxy is None:
            return
        log.warning("Прокси %s не ответил — пропускаю %d с", proxy, DEAD_SECONDS)
        self._dead[proxy] = time.monotonic() + DEAD_SECONDS
        if self._good == proxy:
            self._good = None

    def status(self) -> dict[str, object]:
        return {
            "total": len(self.items),
            "alive": len(self.alive()),
            "current": self._good,
            "direct_fallback": self.direct_fallback,
            "pool_file": str(self.pool_file),
        }
