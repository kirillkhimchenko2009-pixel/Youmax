"""Автоподъём Cloudflare WARP (usque) как исходящего прокси для YouTube.

Зачем: адреса облачных хостингов (Render и т.п.) YouTube часто помечает
проверкой «Sign in to confirm you're not a bot». Другие открытые боты
(@VideoDownloadBot и др.) обходят это, отправляя трафик YouTube через
Cloudflare WARP. Здесь используется `usque` — один статический бинарник:
регистрируется в WARP и поднимает локальный HTTP CONNECT-прокси.

Сначала пробуем режим `http-proxy --http2` (TCP/443 — работает там, где
UDP закрыт), затем лёгкий `l4-http-proxy` (QUIC/UDP). Всё работает по
возможности: если скачать/зарегистрировать/запустить не удалось, бот
просто продолжает ходить напрямую.
"""

from __future__ import annotations

import logging
import os
import platform
import socket
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import httpx

log = logging.getLogger(__name__)

USQUE_VERSION = "5.0.0"
USQUE_URL = (
    f"https://github.com/Diniboy1123/usque/releases/download/v{USQUE_VERSION}/"
    f"usque_{USQUE_VERSION}_linux_amd64.zip"
)
PROXY_PORT = 18086
PROXY_URL = f"http://127.0.0.1:{PROXY_PORT}"

_PROCESS: subprocess.Popen | None = None
_LOG_HANDLE = None
_STATUS: dict[str, object] = {"state": "init"}


def status() -> dict[str, object]:
    """Краткий отчёт для /debug/yt (без секретов из config.json)."""
    return dict(_STATUS)


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def enabled() -> bool:
    """Включать ли автопрокси: WARP_AUTO=1 или хостинг Render."""
    if _env("YTDLP_PROXY"):
        return False
    raw = _env("WARP_AUTO").lower()
    if raw in ("0", "false", "no", "off"):
        return False
    if raw in ("1", "true", "yes", "on"):
        return True
    return bool(_env("RENDER") or _env("RENDER_EXTERNAL_HOSTNAME"))


def _port_open(port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def check_proxy(proxy_url: str | None = None, timeout: float = 12.0) -> dict[str, object]:
    """Проверить прокси: отвечает ли YouTube и какой egress-IP/режим WARP."""
    url = proxy_url or PROXY_URL
    result: dict[str, object] = {"proxy": url, "ok": False}
    try:
        with httpx.Client(
            proxy=url,
            timeout=httpx.Timeout(timeout, connect=8.0),
            follow_redirects=True,
            trust_env=False,
        ) as client:
            trace = client.get("https://www.cloudflare.com/cdn-cgi/trace")
            if trace.status_code == 200:
                fields = {}
                for line in trace.text.splitlines():
                    if "=" in line:
                        key, value = line.split("=", 1)
                        if key in ("ip", "warp", "loc", "colo"):
                            fields[key] = value
                result["trace"] = fields
            yt = client.get("https://www.youtube.com/generate_204")
            result["youtube_status"] = yt.status_code
            result["ok"] = yt.status_code in (200, 204)
    except Exception as exc:  # noqa: BLE001
        result["error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
    return result


def _proxy_works(proxy_url: str, timeout: float = 10.0) -> tuple[bool, str]:
    try:
        with httpx.Client(
            proxy=proxy_url,
            timeout=httpx.Timeout(timeout, connect=6.0),
            follow_redirects=True,
            trust_env=False,
        ) as client:
            response = client.get("https://www.youtube.com/generate_204")
            if response.status_code in (200, 204):
                return True, f"youtube {response.status_code}"
            return False, f"youtube HTTP {response.status_code}"
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {str(exc)[:120]}"


def _download_usque(target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_zip = target.with_suffix(".zip")
    with httpx.Client(timeout=httpx.Timeout(30.0, read=60.0), follow_redirects=True) as client:
        response = client.get(USQUE_URL)
        response.raise_for_status()
        tmp_zip.write_bytes(response.content)
    with zipfile.ZipFile(tmp_zip) as archive:
        member = next(
            (name for name in archive.namelist() if name.rsplit("/", 1)[-1] == "usque"),
            None,
        )
        if not member:
            raise RuntimeError("в архиве usque нет бинарника")
        target.write_bytes(archive.read(member))
    tmp_zip.unlink(missing_ok=True)
    target.chmod(0o755)


def _register(binary: Path, config: Path) -> None:
    config.parent.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [str(binary), "-c", str(config), "register", "-a", "-n", "youmax"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode != 0 or not config.is_file():
        tail = (result.stderr or result.stdout or "").strip()[-300:]
        raise RuntimeError(f"usque register rc={result.returncode}: {tail}")


def _stop_process() -> None:
    global _PROCESS
    if _PROCESS is not None and _PROCESS.poll() is None:
        _PROCESS.terminate()
        try:
            _PROCESS.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _PROCESS.kill()
    _PROCESS = None


def _start(
    binary: Path, config: Path, port: int, log_path: Path, mode: str, wait: float = 12.0,
) -> tuple[bool, str]:
    """Запустить usque в одном из режимов и дождаться рабочего прокси."""
    global _PROCESS, _LOG_HANDLE
    proxy_url = f"http://127.0.0.1:{port}"
    if mode == "http2":
        args = [
            str(binary), "-c", str(config), "http-proxy", "--http2",
            "-b", "127.0.0.1", "-p", str(port),
        ]
    else:
        args = [
            str(binary), "-c", str(config), "l4-http-proxy",
            "-b", "127.0.0.1", "-p", str(port),
        ]
    try:
        if _LOG_HANDLE is not None:
            _LOG_HANDLE.close()
        _LOG_HANDLE = log_path.open("ab")
        _PROCESS = subprocess.Popen(
            args,
            stdout=_LOG_HANDLE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    except Exception as exc:  # noqa: BLE001
        return False, f"spawn {type(exc).__name__}: {exc}"

    deadline = time.monotonic() + wait
    why = "port closed"
    while time.monotonic() < deadline:
        code = _PROCESS.poll()
        if code is not None:
            tail = ""
            try:
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-300:]
            except OSError:
                pass
            _stop_process()
            return False, f"exited {code}: {tail[-160:]}"
        if _port_open(port):
            ok, why = _proxy_works(proxy_url, timeout=12.0)
            if ok:
                return True, why
        time.sleep(0.5)
    _stop_process()
    return False, f"timeout: {why}"


def ensure_proxy(work_dir: Path, port: int = PROXY_PORT) -> str | None:
    """Скачать/зарегистрировать/запустить usque. None — не получилось."""
    global _STATUS
    if not sys.platform.startswith("linux") or platform.machine() not in ("x86_64", "AMD64"):
        _STATUS = {"state": "skip: not linux/amd64"}
        return None

    proxy_url = f"http://127.0.0.1:{port}"
    base = work_dir / "warp"
    binary = base / "usque"
    config = base / "config.json"
    log_path = base / "usque.log"

    try:
        base.mkdir(parents=True, exist_ok=True)
        if not binary.is_file():
            started = time.monotonic()
            _download_usque(binary)
            _STATUS["download_sec"] = round(time.monotonic() - started, 1)

        if not config.is_file():
            started = time.monotonic()
            _register(binary, config)
            _STATUS["register_sec"] = round(time.monotonic() - started, 1)

        if _port_open(port):
            ok, why = _proxy_works(proxy_url)
            if ok:
                _STATUS.update(state="ok: reused", check=why, mode=_STATUS.get("mode", "existing"))
                return proxy_url

        errors: list[str] = []
        for mode in ("http2", "l4"):
            started = time.monotonic()
            ok, why = _start(binary, config, port, log_path, mode, wait=14.0 if mode == "http2" else 10.0)
            if ok:
                _STATUS.update(
                    state="ok: started",
                    mode=mode,
                    check=why,
                    start_sec=round(time.monotonic() - started, 1),
                    errors=errors,
                )
                log.info("WARP-прокси поднят (%s): %s (%s)", mode, proxy_url, why)
                return proxy_url
            errors.append(f"{mode}: {why}")
            log.warning("usque %s не поднялся: %s", mode, why)
            time.sleep(1.0)

        _STATUS.update(state="fail", errors=errors)
        return None
    except Exception as exc:  # noqa: BLE001
        _STATUS.update(state=f"fail: {type(exc).__name__}", error=str(exc)[:200])
        log.warning("WARP-прокси недоступен: %s", exc)
        return None
