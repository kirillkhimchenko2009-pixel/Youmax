"""Локальный поставщик PO Token (bgutil) для yt-dlp — без Node.js.

Зачем: в декабре 2026 YouTube на IP хостингов всё чаще отвечает
«Sign in to confirm you're not a bot» ещё до выдачи форматов. Рабочая
связка у других ботов (reclip-installer, waqqad-transcriber и др.):
Cloudflare WARP (уже есть в warp_egress.py) + PO Token от bgutil +
Deno/yt-dlp-ejs + клиенты вида tv_samsung/visionos/tv_downgraded/
web_embedded/mweb/android_vr.

Здесь используется один статичный бинарник `bgutil-pot` (Rust, ~50 МБ)
и его Python-плагин для yt-dlp. Сервер слушает только 127.0.0.1:4416;
плагин передаётся yt-dlp через `--plugin-dirs` и
`--extractor-args "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416"`.
Всё по возможности: не вышло скачать/запустить — бот работает без POT.
"""

from __future__ import annotations

import logging
import os
import platform
import shutil
import socket
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import httpx

log = logging.getLogger(__name__)

POT_VERSION = "0.8.1"
POT_RELEASE = (
    f"https://github.com/jim60105/bgutil-ytdlp-pot-provider-rs/releases/download/"
    f"v{POT_VERSION}"
)
POT_BINARY_URL = f"{POT_RELEASE}/bgutil-pot-linux-x86_64"
POT_PLUGIN_URL = f"{POT_RELEASE}/bgutil-ytdlp-pot-provider-rs.zip"
POT_PORT = 4416
POT_URL = f"http://127.0.0.1:{POT_PORT}"

_PROCESS: subprocess.Popen | None = None
_LOG_HANDLE = None
_STATUS: dict[str, object] = {"state": "init"}


def status() -> dict[str, object]:
    """Краткий отчёт для /debug/yt."""
    return dict(_STATUS)


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def enabled() -> bool:
    raw = _env("POT_AUTO").lower()
    if raw in ("0", "false", "no", "off"):
        return False
    if raw in ("1", "true", "yes", "on"):
        return True
    return True


def _port_open(port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def _download(url: str, target: Path, timeout: float = 60.0) -> None:
    tmp = target.with_suffix(target.suffix + ".part")
    with httpx.Client(
        timeout=httpx.Timeout(10.0, read=timeout), follow_redirects=True,
        trust_env=False, headers={"User-Agent": "youmax-pot/1.0"},
    ) as client:
        with client.stream("GET", url) as response:
            response.raise_for_status()
            with tmp.open("wb") as handle:
                for chunk in response.iter_bytes(256 * 1024):
                    handle.write(chunk)
    tmp.replace(target)


def ensure_plugin(work_dir: Path) -> Path | None:
    """Скачать и распаковать Python-плагин bgutil для yt-dlp."""
    plugin_root = work_dir / "pot" / "plugin_root"
    if (plugin_root / "yt_dlp_plugins").is_dir():
        return plugin_root
    archive = work_dir / "pot" / "plugin.zip"
    try:
        plugin_root.parent.mkdir(parents=True, exist_ok=True)
        if not archive.is_file() or archive.stat().st_size < 1000:
            _download(POT_PLUGIN_URL, archive, timeout=30.0)
        raw_dir = work_dir / "pot" / "plugin_raw"
        if raw_dir.exists():
            shutil.rmtree(raw_dir, ignore_errors=True)
        raw_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archive) as zf:
            zf.extractall(raw_dir)
        found = None
        for candidate in raw_dir.rglob("yt_dlp_plugins"):
            if candidate.is_dir():
                found = candidate.parent
                if candidate.parent == raw_dir:
                    break
        if found is None:
            _STATUS["plugin_error"] = "в архиве нет yt_dlp_plugins"
            return None
        if plugin_root.exists():
            shutil.rmtree(plugin_root, ignore_errors=True)
        if found == raw_dir:
            raw_dir.replace(plugin_root)
        else:
            shutil.copytree(found, plugin_root)
        return plugin_root if (plugin_root / "yt_dlp_plugins").is_dir() else None
    except Exception as exc:  # noqa: BLE001
        _STATUS["plugin_error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
        log.warning("Плагин PO Token не установлен: %s", exc)
        return None


def _stop_process() -> None:
    global _PROCESS
    if _PROCESS is not None and _PROCESS.poll() is None:
        _PROCESS.terminate()
        try:
            _PROCESS.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _PROCESS.kill()
    _PROCESS = None


def _start(binary: Path, log_path: Path, port: int, wait: float = 15.0) -> tuple[bool, str]:
    global _PROCESS, _LOG_HANDLE
    try:
        if _LOG_HANDLE is not None:
            _LOG_HANDLE.close()
        _LOG_HANDLE = log_path.open("ab")
        _PROCESS = subprocess.Popen(
            [str(binary), "server", "--host", "127.0.0.1", "--port", str(port)],
            stdout=_LOG_HANDLE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    except Exception as exc:  # noqa: BLE001
        return False, f"spawn {type(exc).__name__}: {exc}"
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        code = _PROCESS.poll()
        if code is not None:
            tail = ""
            try:
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-240:]
            except OSError:
                pass
            _stop_process()
            return False, f"exited {code}: {tail[-160:]}"
        if _port_open(port):
            return True, f"127.0.0.1:{port}"
        time.sleep(0.25)
    _stop_process()
    return False, "timeout: port closed"


def ensure_provider(work_dir: Path, port: int = POT_PORT) -> tuple[str | None, Path | None]:
    """Скачать/запустить bgutil-pot. Возвращает (base_url, plugin_dir) или (None, None)."""
    global _STATUS
    if not sys.platform.startswith("linux") or platform.machine() not in ("x86_64", "AMD64"):
        _STATUS = {"state": "skip: not linux/amd64"}
        return None, None
    if not enabled():
        _STATUS = {"state": "disabled"}
        return None, None

    base = work_dir / "pot"
    binary = base / "bgutil-pot"
    log_path = base / "pot.log"
    base_url = f"http://127.0.0.1:{port}"
    try:
        base.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        if not binary.is_file():
            _download(POT_BINARY_URL, binary, timeout=90.0)
            _STATUS["download_sec"] = round(time.monotonic() - started, 1)
            log.info("bgutil-pot скачан за %.1f с", time.monotonic() - started)
        try:
            binary.chmod(0o755)
        except OSError:
            pass
        plugin_dir = ensure_plugin(work_dir)
        if _port_open(port):
            _STATUS.update(state="ok: reused", url=base_url)
            return base_url, plugin_dir
        started = time.monotonic()
        ok, why = _start(binary, log_path, port)
        if not ok:
            _STATUS.update(state="fail", error=why)
            log.warning("bgutil-pot не поднялся: %s", why)
            return None, plugin_dir
        _STATUS.update(
            state="ok: started", url=base_url,
            start_sec=round(time.monotonic() - started, 1),
            plugin=bool(plugin_dir),
        )
        log.info("PO Token провайдер поднят: %s", why)
        return base_url, plugin_dir
    except Exception as exc:  # noqa: BLE001
        _STATUS.update(state=f"fail: {type(exc).__name__}", error=str(exc)[:200])
        log.warning("PO Token провайдер недоступен: %s", exc)
        return None, None
