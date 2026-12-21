"""Keep-alive: пинг собственного URL, чтобы бесплатный Render не засыпал.

Render Free усыпляет веб-сервис после ~15 минут без входящих HTTP-запросов.
Фоновый цикл раз в 10 минут стучится в собственный /healthz через публичный
адрес — для Render это обычный входящий запрос, и сервис остаётся тёплым.

Настройки через окружение:
  KEEPALIVE=0          — выключить (по умолчанию включён, если адрес известен)
  KEEPALIVE_INTERVAL   — период в секундах (по умолчанию 600, минимум 60)
  PUBLIC_BASE_URL или RENDER_EXTERNAL_URL — публичный адрес сервиса
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

import httpx

log = logging.getLogger("keepalive")

DEFAULT_INTERVAL = 600.0
MIN_INTERVAL = 60.0

_status: dict[str, Any] = {
    "enabled": False,
    "url": "",
    "interval": 0.0,
    "pings": 0,
    "ok": None,
    "last_ping": None,
    "last_error": "",
}


def base_url() -> str:
    return (
        os.environ.get("PUBLIC_BASE_URL")
        or os.environ.get("RENDER_EXTERNAL_URL")
        or ""
    ).strip().rstrip("/")


def configured() -> tuple[str, float] | None:
    """(url для пинга, период) или None, если keep-alive выключен/некуда стучаться."""
    raw = (os.environ.get("KEEPALIVE") or "1").strip().lower()
    if raw in {"0", "false", "no", "off"}:
        return None
    base = base_url()
    if not base:
        return None
    raw_interval = (os.environ.get("KEEPALIVE_INTERVAL") or "").strip()
    try:
        interval = float(raw_interval) if raw_interval else DEFAULT_INTERVAL
    except ValueError:
        interval = DEFAULT_INTERVAL
    interval = max(MIN_INTERVAL, interval)
    return base + "/healthz", interval


def status() -> dict[str, Any]:
    result = dict(_status)
    if not result["enabled"]:
        conf = configured()
        result["enabled"] = conf is not None
        if conf:
            result["url"], result["interval"] = conf
    return result


async def ping(
    url: str,
    *,
    client: httpx.AsyncClient | None = None,
    timeout: float = 30.0,
) -> bool:
    """Один GET на /healthz. Ошибки не пробрасываем — keep-alive не должен падать."""
    own_client = client is None
    if client is None:
        client = httpx.AsyncClient(timeout=timeout, trust_env=False)
    try:
        response = await client.get(url)
        ok = 200 <= response.status_code < 300
        error = "" if ok else f"HTTP {response.status_code}"
    except Exception as exc:  # noqa: BLE001
        ok = False
        error = f"{type(exc).__name__}: {exc}"[:200]
    finally:
        if own_client:
            await client.aclose()
    _status.update({
        "enabled": True,
        "url": url,
        "pings": int(_status.get("pings") or 0) + 1,
        "ok": ok,
        "last_ping": time.strftime("%Y-%m-%d %H:%M:%S"),
        "last_error": error,
    })
    if ok:
        log.info("Keep-alive: %s → ok", url)
    else:
        log.warning("Keep-alive: %s → %s", url, error)
    return ok


async def keep_alive_loop(
    url: str,
    interval: float = DEFAULT_INTERVAL,
    *,
    initial_delay: float = 30.0,
    client: httpx.AsyncClient | None = None,
) -> None:
    """Бесконечный цикл пинга. Запускается фоновой задачей на всё время работы."""
    interval = max(MIN_INTERVAL, float(interval))
    _status.update({"enabled": True, "url": url, "interval": interval})
    if initial_delay > 0:
        await asyncio.sleep(initial_delay)
    while True:
        await ping(url, client=client)
        await asyncio.sleep(interval)
