"""Собственный VPN-туннель плеера до VPNGate — стабильный путь к YouTube.

Бесплатные HTTP-прокси для видео непригодны (живут минуты и режут скорость).
VPN-приложение уже решило эту задачу для DeepAI: Windows SSTP-туннель до
VPNGate-сервера + локальный прокси, привязанный к адресу VPN-адаптера.

Здесь та же схема, но с отдельным профилем и портом, чтобы не мешать
туннелю приложения: плеер поднимает свой туннель и держит его живым,
пока работает медиасервер. Если туннель не нужен (YouTube открывается
напрямую), модуль просто ничего не делает.

Запуск прокси переиспользует vpn_bind_proxy.py из папки VPN-приложения:
он слушает HTTP-прокси и привязывает исходящие соединения к VPN-адаптеру.
"""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import subprocess
import sys
import time
from pathlib import Path

log = logging.getLogger("vpngate")

PROFILE = "Youmax-VPNGate"
PORT = 10811
RASDIAL_TIMEOUT = 40
PROXY_WAIT = 15
# Раз в сколько секунд проверяем, что туннель ещё жив.
WATCH_INTERVAL = 120


def vpn_dir() -> Path:
    appdata = Path(os_appdata())
    return appdata / "DeepAI Code VPN" / "VPNGate"


def os_appdata() -> str:
    import os

    return os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")


def servers() -> list[dict[str, str]]:
    try:
        data = json.loads((vpn_dir() / "servers.json").read_text(encoding="utf-8"))
        return [item for item in data if item.get("host")]
    except (OSError, json.JSONDecodeError):
        return []


def _ps(command: str) -> str:
    result = subprocess.run(
        ["powershell", "-NoProfile", "-Command", command],
        capture_output=True, timeout=60,
    )
    for encoding in ("utf-8", "cp866", "cp1251"):
        try:
            return (result.stdout or b"").decode(encoding).strip()
        except UnicodeDecodeError:
            continue
    return (result.stdout or b"").decode("utf-8", "replace").strip()


def status() -> str:
    out = _ps(f"(Get-VpnConnection -Name '{PROFILE}' -ErrorAction SilentlyContinue).ConnectionStatus")
    return out or "Missing"


def adapter_ip() -> str | None:
    out = _ps(
        f"(Get-NetIPAddress -InterfaceAlias '{PROFILE}' -AddressFamily IPv4 "
        f"-ErrorAction SilentlyContinue | Select-Object -First 1).IPAddress"
    )
    return out or None


def _disconnect() -> None:
    subprocess.run(["rasdial", PROFILE, "/disconnect"], capture_output=True, timeout=30)


def _connect(host: str) -> str | None:
    """Поднимает SSTP-туннель до сервера; возвращает IP адаптера или None.

    Add-VpnConnection с -SplitTunneling падает с ошибкой прав, поэтому
    профиль создаётся без него, а раздельные маршруты включаются следом:
    без этого VPN перехватил бы маршрут по умолчанию и обрубил бы
    туннель самого приложения DeepAI.
    """
    _ps(
        f"Add-VpnConnection -Name '{PROFILE}' -ServerAddress '{host}' -TunnelType Sstp "
        f"-AuthenticationMethod MSChapv2 -EncryptionLevel Required -Force"
    )
    _ps(f"Set-VpnConnection -Name '{PROFILE}' -SplitTunneling $true -Force")
    _disconnect()
    time.sleep(1)
    try:
        proc = subprocess.run(
            ["rasdial", PROFILE, "vpn", "vpn"], capture_output=True,
            timeout=RASDIAL_TIMEOUT,
        )
        if proc.returncode != 0:
            tail = (proc.stderr or proc.stdout or b"").decode("utf-8", "replace").strip()[-120:]
            log.warning("rasdial %s: rc=%s %s", host, proc.returncode, tail)
            return None
    except subprocess.TimeoutExpired:
        _disconnect()
        return None
    time.sleep(2)
    ip = adapter_ip()
    if not ip:
        _disconnect()
    return ip


def _proxy_alive(proxy: str, timeout: float = 8.0) -> bool:
    """Открывает ли туннель YouTube — единственная проверка, что нам нужно."""
    try:
        import httpx

        with httpx.Client(proxy=proxy, timeout=timeout) as client:
            response = client.head("https://www.youtube.com/", headers={"User-Agent": "Mozilla/5.0"})
        return response.status_code < 500
    except Exception:  # noqa: BLE001
        return False


def _start_proxy(bind_ip: str) -> bool:
    script = vpn_dir() / "vpn_bind_proxy.py"
    if not script.is_file():
        log.warning("Нет %s — туннель без прокси бесполезен", script)
        return False
    python = Path(sys.executable)
    subprocess.Popen(
        [str(python), str(script), "--bind-ip", bind_ip, "--port", str(PORT),
         "--log", str(vpn_dir() / "youmax_proxy.log")],
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + PROXY_WAIT
    while time.monotonic() < deadline:
        with socket.socket() as probe:
            probe.settimeout(0.4)
            if probe.connect_ex(("127.0.0.1", PORT)) == 0:
                return True
        time.sleep(0.5)
    return False


def stop_proxy() -> None:
    """Гасит наш экземпляр прокси (по порту), не трогая чужие процессы."""
    out = _ps(
        f"Get-NetTCPConnection -LocalPort {PORT} -State Listen -ErrorAction SilentlyContinue | "
        f"Select-Object -First 1 -ExpandProperty OwningProcess"
    )
    if out.isdigit():
        subprocess.run(["taskkill", "/F", "/PID", out], capture_output=True, timeout=15)


def ensure() -> str | None:
    """Туннель жив? Если нет — поднимает. Возвращает адрес прокси или None."""
    if status() == "Connected":
        ip = adapter_ip()
        proxy = f"http://127.0.0.1:{PORT}" if ip else None
        if proxy and _proxy_alive(proxy):
            return proxy
        # Туннель есть, но прокси мёртв — перезапускаем связку.
        stop_proxy()
        _disconnect()
    for server in servers():
        host = server["host"]
        log.info("Поднимаю туннель через %s…", host)
        ip = _connect(host)
        if not ip:
            log.warning("Сервер %s не принял соединение", host)
            continue
        if not _start_proxy(ip):
            log.warning("Прокси на %s не поднялся", ip)
            _disconnect()
            continue
        proxy = f"http://127.0.0.1:{PORT}"
        if _proxy_alive(proxy):
            log.info("Туннель готов: %s через %s", proxy, host)
            return proxy
        log.warning("Туннель до %s YouTube не открыл", host)
        stop_proxy()
        _disconnect()
    return None


def disconnect() -> None:
    stop_proxy()
    _disconnect()


async def watch(get_pool) -> None:
    """Фоновый хранитель туннеля: reconnect при обрыве, пауза между проверками."""
    while True:
        try:
            pool = get_pool()
            proxy = await asyncio.to_thread(ensure)
            if proxy:
                pool.set_primary(proxy)
            elif pool.primary and not _proxy_alive(pool.primary):
                log.warning("Туннель потерян — пул переключается на запасные адреса")
                pool.set_primary(None)
        except Exception as exc:  # noqa: BLE001
            log.warning("watch: %r", exc)
        await asyncio.sleep(WATCH_INTERVAL)
