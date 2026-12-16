"""Плеер: стримит видео с YouTube в браузер, ничего не скачивая на диск.

YouTube отсюда напрямую не открывается (TLS обрывается), поэтому все
обращения идут через пул прокси (proxies.py). Файлов на диске нет:
yt-dlp отдаёт прямые адреса, ffmpeg склеивает видео и звук в mp4 на лету,
а байты уходят в <video> с поддержкой Range — перемотка работает.

Ссылки на поток подписываются HMAC и живут ограниченное время: адрес
нельзя передать другому человеку, а сервер не станет открытым ретранслятором.

Запуск:  python -X utf8 media_server.py --port 8090
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import web

from downloader import DownloadError, format_selector
from proxies import ProxyPool
import vpngate

log = logging.getLogger("media")

ID_RE = re.compile(r"^[A-Za-z0-9_-]{6,64}$")
HEIGHT_RE = re.compile(r"^(?P<h>\d{3,4})p$")
DEFAULT_QUALITY_MAX = 2160
DEFAULT_LINK_TTL = 12 * 3600
# Сколько живёт расшифровка: адреса googlevideo привязаны к IP прокси.
URL_TTL = 3 * 3600
# Сколько ждём первый кусок потока, прежде чем считать прокси мёртвым.
FIRST_BYTES_TIMEOUT = 25


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)) or default)
    except ValueError:
        return default


def load_dotenv(path: Path) -> None:
    """Минимальный парсер .env — как в bot.py, чтобы не тянуть python-dotenv."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip(chr(34)).strip(chr(39)))


def quality_ladder(max_height: int) -> list[int]:
    """Качества, которые предлагаем в меню: от 360p до потолка из настроек."""
    ladder = [h for h in (360, 480, 720, 1080, 1440, 2160) if h <= max_height]
    return ladder or [360]


def parse_quality(value: str | None, max_height: int) -> int:
    """«1080p» → 1080; «max» или мусор → потолок настроек."""
    match = HEIGHT_RE.match((value or "").strip().lower())
    if not match:
        return max_height
    height = int(match.group("h"))
    nearest = min(quality_ladder(max_height), key=lambda item: abs(item - height))
    return nearest


def sign(secret: str, video_id: str, quality: str, exp: int) -> str:
    message = f"{video_id}|{quality}|{exp}".encode()
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()[:32]


def stream_link(secret: str, base: str, video_id: str, quality: str, ttl: int) -> str:
    exp = int(time.time()) + ttl
    sig = sign(secret, video_id, quality, exp)
    return f"{base.rstrip(chr(47))}/v/{video_id}/{quality}.mp4?exp={exp}&sig={sig}"


def signature_ok(secret: str, video_id: str, quality: str, exp: int, sig: str) -> bool:
    if not secret or exp < int(time.time()):
        return False
    return hmac.compare_digest(sign(secret, video_id, quality, exp), (sig or "").lower())


def ffmpeg_location() -> Path | None:
    """Системный ffmpeg или статический бинарь imageio-ffmpeg."""
    binary = shutil.which("ffmpeg")
    if binary:
        return Path(binary).parent
    try:
        import imageio_ffmpeg

        return Path(imageio_ffmpeg.get_ffmpeg_exe()).parent
    except Exception:  # noqa: BLE001
        return None


@dataclass
class Source:
    """Прямые адреса googlevideo и прокси, через который они были получены."""
    video: str
    audio: str | None
    proxy: str | None
    fetched: float = field(default_factory=time.monotonic)


def _ytdlp_args(binary: str, proxy: str | None) -> list[str]:
    args = [binary, "--ignore-config", "--no-color", "--no-warnings", "--no-playlist",
            "--socket-timeout", "20", "--retries", "2"]
    if proxy:
        args += ["--proxy", proxy]
    folder = ffmpeg_location()
    if folder:
        args += ["--ffmpeg-location", str(folder)]
    cookies = _env("COOKIES_FILE")
    if cookies:
        args += ["--cookies", cookies]
    else:
        browser = _env("COOKIES_FROM_BROWSER")
        if browser:
            args += ["--cookies-from-browser", browser]
    return args


def _looks_blocked(text: str) -> bool:
    lowered = text.lower()
    return any(
        marker in lowered
        for marker in ("sign in to confirm", "not a bot", "login_required", "ssl", "timed out",
                       "connection reset", "failed to resolve", "unable to download api")
    )


class MediaServer:
    """Кэш прямых адресов + запуск ffmpeg для каждого запроса на поток."""

    def __init__(self, pool: ProxyPool, *, max_height: int, binary: str) -> None:
        self.pool = pool
        self.max_height = max_height
        self.binary = binary
        self.sources: dict[str, Source] = {}
        self.probes: dict[str, dict[str, Any]] = {}
        self.prepares: dict[str, asyncio.Task[Source]] = {}
        self.streams = 0

    async def _run_ytdlp(self, extra: list[str], proxy: str | None) -> tuple[int, str, str]:
        args = [*_ytdlp_args(self.binary, proxy), *extra]
        process = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=90)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return 1, "", "timed out"
        return (
            process.returncode or 0,
            stdout.decode("utf-8", "replace"),
            stderr.decode("utf-8", "replace"),
        )

    async def source(self, video_id: str, quality: str) -> Source:
        """Прямые адреса для качества: из кэша или свежим запросом по пулу."""
        key = f"{video_id}|{quality}"
        cached = self.sources.get(key)
        if cached and time.monotonic() - cached.fetched < URL_TTL:
            return cached
        task = self.prepares.get(key)
        if task is None or task.done():
            task = asyncio.create_task(self._fetch_source(video_id, quality))
            self.prepares[key] = task
        return await asyncio.shield(task)

    async def _fetch_source(self, video_id: str, quality: str) -> Source:
        url = f"https://www.youtube.com/watch?v={video_id}"
        height = parse_quality(quality, self.max_height)
        extra = ["-f", format_selector(height), "-g", url]
        errors: list[str] = []
        for proxy in await self.pool.working():
            code, stdout, stderr = await self._run_ytdlp(extra, proxy)
            links = [line.strip() for line in stdout.splitlines() if line.startswith("http")]
            if code == 0 and links:
                self.pool.mark_ok(proxy)
                source = Source(
                    video=links[0],
                    audio=links[1] if len(links) > 1 else None,
                    proxy=proxy,
                )
                self.sources[f"{video_id}|{quality}"] = source
                log.info("Адреса получены (%s, %s)", quality, proxy or "напрямую")
                return source
            errors.append(stderr.strip()[-400:])
            if _looks_blocked(stderr) or code != 0:
                self.pool.mark_dead(proxy)
                continue
        raise _stream_error("\n".join(errors))

    async def probe(self, video_id: str) -> dict[str, Any]:
        """Заголовок, канал и доступные качества — для страницы плеера."""
        cached = self.probes.get(video_id)
        if cached and time.time() - cached["_at"] < URL_TTL:
            return cached
        extra = ["--dump-single-json", "--skip-download",
                 f"https://www.youtube.com/watch?v={video_id}"]
        errors: list[str] = []
        for proxy in await self.pool.working():
            code, stdout, stderr = await self._run_ytdlp(extra, proxy)
            if code == 0 and stdout.strip():
                self.pool.mark_ok(proxy)
                data = json.loads(stdout)
                heights = sorted(
                    {
                        int(item["height"])
                        for item in data.get("formats") or []
                        if item.get("height") and item.get("vcodec") not in (None, "none")
                    },
                    reverse=True,
                )
                payload = {
                    "id": video_id,
                    "title": data.get("title") or "",
                    "channel": data.get("uploader") or data.get("channel") or "",
                    "duration": data.get("duration") or 0,
                    "thumb": data.get("thumbnail") or "",
                    "heights": [h for h in heights if h <= self.max_height],
                    "max": self.max_height,
                    "ladder": quality_ladder(self.max_height),
                    "_at": time.time(),
                }
                self.probes[video_id] = payload
                return payload
            errors.append(stderr.strip()[-400:])
            self.pool.mark_dead(proxy)
        raise _stream_error("\n".join(errors))

    def build_ffmpeg(self, source: Source, quality: str) -> list[str] | None:
        """Команда склейки mp4 в поток. None — если ffmpeg не найден."""
        folder = ffmpeg_location()
        if not folder:
            return None
        binary = str(folder / ("ffmpeg.exe" if os.name == "nt" else "ffmpeg"))
        args = [binary, "-hide_banner", "-loglevel", "error", "-nostdin"]
        if source.proxy:
            # Адреса googlevideo привязаны к IP прокси, который их выдал.
            args += ["-http_proxy", source.proxy]
        args += ["-i", source.video]
        if source.audio:
            args += ["-i", source.audio]
        args += ["-map", "0:v:0"]
        if source.audio:
            args += ["-map", "1:a:0"]
        # Копирование без перекодирования: качество исходное, CPU почти не занят.
        # fMP4 вместо обычного mp4 — чтобы браузер играл, не дожидаясь конца.
        args += [
            "-c:v", "copy",
            "-c:a", "aac" if _env("MEDIA_AUDIO_REENCODE") == "1" else "copy",
            "-movflags", "frag_keyframe+empty_moov+default_base_moof",
            "-f", "mp4", "pipe:1",
        ]
        return args


def _stream_error(output: str) -> DownloadError:
    text = (output or "").lower()
    if "sign in to confirm" in text or "not a bot" in text or "login_required" in text:
        return DownloadError("YouTube просит войти. Попробуйте другой прокси или cookies.")
    if "private" in text:
        return DownloadError("Видео приватное — плеер его не получит.")
    if "available in your country" in text or "restrict" in text:
        return DownloadError("Видео заблокировано в регионе прокси.")
    if "requested format is not available" in text:
        return DownloadError("Такого качества в ролике нет — выберите другое.")
    return DownloadError("Не удалось получить видео. Проверьте прокси и попробуйте снова.")


def build_app(server: MediaServer, secret: str, base_url: str, link_ttl: int,
              *, use_vpngate: bool = False) -> web.Application:
    """Маршруты плеера: страница, метаданные, поток с Range, здоровье."""

    async def health(_: web.Request) -> web.Response:
        return web.json_response({
            "ok": True,
            "sources": len(server.sources),
            "streams": server.streams,
            "max_height": server.max_height,
            "ladder": quality_ladder(server.max_height),
            "signed": bool(secret),
            "ffmpeg": bool(ffmpeg_location()),
            "proxies": server.pool.status(),
        })

    async def index(request: web.Request) -> web.StreamResponse:
        page = Path(__file__).resolve().parent / "media_player.html"
        if not page.is_file():
            return web.Response(text="Страница плеера не найдена", status=404)
        return web.FileResponse(page, headers={"Cache-Control": "no-store"})

    async def probe_view(request: web.Request) -> web.Response:
        video_id = request.match_info["id"]
        if not ID_RE.match(video_id):
            return web.json_response({"ok": False, "error": "недопустимый id"}, status=400)
        try:
            data = await server.probe(video_id)
        except DownloadError as exc:
            return web.json_response({"ok": False, "error": exc.user_message}, status=502)
        payload = {key: value for key, value in data.items() if not key.startswith("_")}
        payload["ok"] = True
        payload["src"] = stream_link(secret, base_url, video_id, "max", link_ttl)
        payload["links"] = {
            f"{height}p": stream_link(secret, base_url, video_id, f"{height}p", link_ttl)
            for height in quality_ladder(server.max_height)
        }
        return web.json_response(payload)

    async def stream(request: web.Request) -> web.StreamResponse:
        video_id = request.match_info["id"]
        quality = request.match_info["quality"]
        try:
            exp = int(request.query.get("exp") or 0)
        except ValueError:
            exp = 0
        if not signature_ok(secret, video_id, quality, exp, request.query.get("sig") or ""):
            return web.json_response({"ok": False, "error": "ссылка устарела, обновите страницу"}, status=403)
        try:
            source = await server.source(video_id, quality)
        except DownloadError as exc:
            return web.json_response({"ok": False, "error": exc.user_message}, status=502)
        args = server.build_ffmpeg(source, quality)
        if args is None:
            return web.json_response(
                {"ok": False, "error": "ffmpeg не найден — установите imageio-ffmpeg"},
                status=503,
            )
        process = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        assert process.stdout is not None
        try:
            first = await asyncio.wait_for(process.stdout.read(64 * 1024), timeout=FIRST_BYTES_TIMEOUT)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            server.pool.mark_dead(source.proxy)
            server.sources.pop(f"{video_id}|{quality}", None)
            return web.json_response(
                {"ok": False, "error": "Прокси не отдал видео. Нажмите «Повторить»."},
                status=504,
            )
        if not first:
            stderr = b""
            if process.stderr is not None:
                stderr = (await process.stderr.read())[-600:]
            await process.wait()
            server.pool.mark_dead(source.proxy)
            server.sources.pop(f"{video_id}|{quality}", None)
            text = stderr.decode("utf-8", "replace").strip()
            log.warning("ffmpeg: %s", text or "пустой поток")
            return web.json_response(
                {"ok": False, "error": "Видео не открылось. Попробуйте другое качество."},
                status=502,
            )
        response = web.StreamResponse(
            headers={
                "Content-Type": "video/mp4",
                "Cache-Control": "no-store",
                "Accept-Ranges": "none",
            },
        )
        await response.prepare(request)
        server.streams += 1
        try:
            await response.write(first)
            while True:
                chunk = await process.stdout.read(64 * 1024)
                if not chunk:
                    break
                await response.write(chunk)
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            server.streams -= 1
            if process.returncode is None:
                process.kill()
            await process.wait()
        return response

    # On-demand: файлов в кэше нет, поэтому «очистить» — просто забыть адреса.
    async def forget(_: web.Request) -> web.Response:
        dropped = len(server.sources)
        server.sources.clear()
        server.probes.clear()
        return web.json_response({"ok": True, "dropped": dropped})

    async def start_watch(app: web.Application) -> None:
        """Фон: держим пул горячим (живой прокси первым).

        Если включен MEDIA_USE_VPNGATE — дополнительно храним VPN-туннель.
        """
        task = asyncio.create_task(vpngate.watch(lambda: server.pool)) if use_vpngate else None
        yield
        if task:
            task.cancel()
        if use_vpngate:
            await asyncio.to_thread(vpngate.disconnect)

    app = web.Application()
    app.cleanup_ctx.append(start_watch)
    app.router.add_get("/", index)
    app.router.add_get("/healthz", health)
    app.router.add_get(r"/api/video/{id}", probe_view)
    app.router.add_get(r"/v/{id}/{quality}.mp4", stream)
    app.router.add_post("/api/forget", forget)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Плеер Youmax: стриминг видео в браузер")
    parser.add_argument("--host", default=_env("MEDIA_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=_env_int("MEDIA_PORT", 8090))
    args = parser.parse_args()

    root = Path(__file__).resolve().parent
    load_dotenv(root / ".env")
    logging.basicConfig(
        level=(_env("LOG_LEVEL", "INFO") or "INFO").upper(),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    pool = ProxyPool.from_env()
    max_height = _env_int("MEDIA_QUALITY_MAX", DEFAULT_QUALITY_MAX)
    server = MediaServer(pool, max_height=max_height, binary=_env("YTDLP_BIN", "yt-dlp") or "yt-dlp")
    secret = _env("MEDIA_SECRET", "") or ""
    if not secret:
        log.warning("MEDIA_SECRET не задан — ссылки на поток не подписываются")
    base_url = _env("MEDIA_BASE_URL", f"http://127.0.0.1:{args.port}") or ""
    app = build_app(server, secret, base_url, _env_int("MEDIA_LINK_TTL", DEFAULT_LINK_TTL))
    log.info(
        "Плеер: http://%s:%s (качество до %sp, прокси в пуле: %d, прямое подключение: %s)",
        args.host, args.port, max_height, len(pool), "да" if pool.direct_fallback else "нет",
    )
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
