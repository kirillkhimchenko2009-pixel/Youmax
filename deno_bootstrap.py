"""Устанавливает Deno в ./.deno/bin для yt-dlp-ejs.

Нужен на хостинге (Render), где нет системного Deno: без JS-runtime yt-dlp
не проходит challenge YouTube и теряет часть форматов. Скрипт идемпотентный,
поэтому его можно вызывать и на сборке, и при старте сервиса.
"""

from __future__ import annotations

import io
import os
import platform
import shutil
import stat
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path

RELEASES = "https://github.com/denoland/deno/releases/latest/download"


def _target() -> str | None:
    system = platform.system().lower()
    machine = platform.machine().lower()
    arch = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
    }.get(machine)
    if not arch:
        return None
    if system == "linux":
        return f"deno-{arch}-unknown-linux-gnu.zip"
    if system == "darwin":
        return f"deno-{arch}-apple-darwin.zip"
    if system == "windows":
        return f"deno-{arch}-pc-windows-msvc.zip"
    return None


def ensure_deno(base_dir: Path | None = None) -> Path | None:
    base = base_dir or Path(__file__).resolve().parent
    bin_dir = base / ".deno" / "bin"
    target = bin_dir / ("deno.exe" if os.name == "nt" else "deno")
    if target.is_file():
        return target

    existing = shutil.which("deno")
    if existing:
        return Path(existing)

    asset = _target()
    if not asset:
        print(f"Deno: платформа {platform.system()} {platform.machine()} не поддерживается", file=sys.stderr)
        return None

    url = f"{RELEASES}/{asset}"
    print(f"Скачиваю Deno: {url}", flush=True)
    request = urllib.request.Request(url, headers={"User-Agent": "youmax-bot"})
    with urllib.request.urlopen(request, timeout=120) as response:
        payload = response.read()

    bin_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        member = next(
            (name for name in archive.namelist() if Path(name).name.lower() in {"deno", "deno.exe"}),
            None,
        )
        if member is None:
            raise RuntimeError("в архиве Deno нет исполняемого файла")
        target.write_bytes(archive.read(member))
    target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    version = subprocess.run(
        [str(target), "--version"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    print((version.stdout or version.stderr).splitlines()[0] if version.stdout or version.stderr else "Deno установлен")
    return target


if __name__ == "__main__":
    try:
        path = ensure_deno()
    except Exception as exc:  # noqa: BLE001
        print(f"Deno не установлен: {exc}", file=sys.stderr)
        raise SystemExit(1)
    if path is None:
        raise SystemExit(1)
    print(path)
