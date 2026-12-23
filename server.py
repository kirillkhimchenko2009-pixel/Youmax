"""HTTP-сервер бота: webhook, /healthz, диагностика и keep-alive.

Вынесен из bot.py, чтобы точка входа не смешивала логику чата и веб-слой.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import shutil
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import bot as bot_module
import keepalive
import pot_provider
import warp_egress
from bot import (
    COOKIES_BUNDLE,
    LOG_LINES,
    RECENT,
    VERSION,
    Settings,
    VideoBot,
    auto_subscribe,
    build_api,
    build_ytdlp,
)
from catalog import Catalog
from downloader import CLIENT_CANDIDATES

log = logging.getLogger("maxbot")


async def run_webhook(settings: Settings) -> None:
    from aiohttp import web

    settings.work_dir.mkdir(parents=True, exist_ok=True)
    # Без токена страница и API мини-аппа всё равно нужны — например, чтобы
    # проверить, что сервис на хостинге поднялся. Бот в этом случае молчит.
    api = build_api(settings) if settings.token else None
    bot = VideoBot(api, build_ytdlp(settings), settings) if api else None
    keepalive_task: asyncio.Task[Any] | None = None

    async def handle(request: web.Request) -> web.Response:
        if bot is None:
            return web.json_response({"ok": False, "error": "MAX_BOT_TOKEN не задан"}, status=503)
        try:
            update = await request.json()
        except ValueError:
            return web.json_response({"ok": False, "error": "invalid json"}, status=400)
        bot._spawn(bot.handle_update(update))
        return web.json_response({"ok": True})

    async def health(_: web.Request) -> web.Response:
        return web.json_response({
            "ok": True,
            "version": VERSION,
            "player": True,
            "keepalive": keepalive.status(),
        })

    async def debug_yt_impl(request: web.Request) -> web.Response:
        """Диагностика: подхватились ли cookies и отвечает ли YouTube.

        Показывает только факты (есть файл, сколько строк), но не сами cookies.
        Результаты кэшируются на 10 минут, чтобы страницу нельзя было
        использовать для нагрузки на YouTube. Пробы: ?probe=comments|shorts|download.
        """
        ytdlp = bot._ytdlp if bot is not None else build_ytdlp(settings)
        cookies_path = getattr(ytdlp, "cookies", None)
        lines = 0
        cookies_expired = 0
        if cookies_path and Path(cookies_path).exists():
            now = time.time()
            text = Path(cookies_path).read_text(encoding="utf-8", errors="replace")
            for raw in text.splitlines():
                line = raw.strip()
                if line.startswith("#HttpOnly_"):
                    line = line[len("#HttpOnly_"):]
                elif not line or line.startswith("#"):
                    continue
                parts = line.split("\t")
                if len(parts) < 7:
                    continue
                lines += 1
                try:
                    expires = int(parts[4])
                except ValueError:
                    expires = 0
                if expires and expires < now:
                    cookies_expired += 1
        try:
            from importlib.metadata import version as package_version
            ejs_version = package_version("yt-dlp-ejs")
        except Exception:
            ejs_version = None
        deno_path = shutil.which("deno")
        if not deno_path:
            for candidate in (
                Path(__file__).with_name(".deno") / "bin" / "deno",
                Path.home() / ".deno" / "bin" / "deno",
            ):
                if candidate.is_file():
                    deno_path = str(candidate)
                    break
        info: dict[str, object] = {
            "version": VERSION,
            "yt_dlp_ejs": ejs_version,
            "deno_path": deno_path,
            "ffmpeg_path": getattr(ytdlp, "ffmpeg", None),
            "cookies_file": bool(cookies_path and Path(cookies_path).exists()),
            "cookies_lines": lines,
            "cookies_expired": cookies_expired,
            "cookies_env_set": bool(bot_module._env("COOKIES_BASE64")),
            "cookies_env_len": len(bot_module._env("COOKIES_BASE64") or ""),
            "cookies_bundle": COOKIES_BUNDLE.is_file(),
            "cookies_source": bot_module._COOKIES_SOURCE,
            "cookies_authenticated": ytdlp.cookies_authenticated(),
            "proxy_set": bool(getattr(ytdlp, "proxy", None)),
            "proxy_pool_len": len(getattr(ytdlp, "proxy_pool", ()) or ()),
            "warp": warp_egress.status(),
            "pot": pot_provider.status(),
            "logs": list(LOG_LINES)[-40:],
        }
        probe = request.query.get("probe") or ""
        if probe == "warp":
            if request.query.get("retry") == "1":
                proxy_url = warp_egress.ensure_proxy(settings.work_dir)
                if proxy_url:
                    ytdlp.proxy = proxy_url
            result: dict[str, object] = {
                "version": VERSION, "probe": "warp",
                "warp": warp_egress.status(),
                "proxy_set": bool(getattr(ytdlp, "proxy", None)),
            }
            if request.query.get("check") == "1":
                result["check"] = warp_egress.check_proxy(
                    getattr(ytdlp, "proxy", None) or warp_egress.PROXY_URL,
                )
            return web.json_response({**info, **result, "ok": bool(result.get("check", {}).get("ok")) if isinstance(result.get("check"), dict) else bool(warp_egress.status().get("state", "").startswith("ok"))})
        if probe == "recent":
            return web.json_response({**info, "probe": "recent", "events": list(RECENT)})
        if probe == "speed":
            routes = await ytdlp.speed_probe()
            return web.json_response({**info, "probe": "speed", "routes": routes})
        if probe == "uploadspeed":
            # Проверка upload-эндпоинта MAX на маленьком файле (1 МиБ).
            if bot is None:
                return web.json_response({
                    **info, "probe": "uploadspeed", "ok": False, "error": "bot disabled",
                })
            work = settings.work_dir / ("probe-" + uuid.uuid4().hex + ".bin")
            try:
                upload_info = await bot._api._request(
                    "POST", "/uploads", params={"type": "file"},
                )
                keys = sorted(str(key) for key in upload_info.keys())
                upload_url = str(upload_info.get("url") or "")
                parsed = urlparse(upload_url)
                raw_mb = request.query.get("mb") or "1"
                try:
                    # Не больше 2 МБ: даже диагностическая загрузка не должна
                    # заметно съедать канал и память Render Free.
                    size_mb = max(1, min(2, int(raw_mb)))
                except ValueError:
                    size_mb = 1
                work.write_bytes(b"\0" * (size_mb * 1024 * 1024))
                extra: dict[str, object] = {}
                if upload_url:
                    try:
                        options = await bot._api._http.request(
                            "OPTIONS", upload_url, timeout=10,
                        )
                        extra["upload_options"] = options.status_code
                        extra["upload_headers"] = {
                            key: options.headers[key]
                            for key in ("allow", "accept-ranges", "access-control-allow-methods")
                            if key in options.headers
                        }
                    except Exception as exc:  # noqa: BLE001
                        extra["upload_options_error"] = type(exc).__name__
                started = time.monotonic()
                await bot._api.upload("file", work, "application/octet-stream")
                elapsed = max(0.001, time.monotonic() - started)
                return web.json_response({
                    **info, "probe": "uploadspeed", "ok": True,
                    "upload_keys": keys, "upload_host": parsed.netloc,
                    "upload_path": parsed.path, "mb": size_mb,
                    "seconds": round(elapsed, 2),
                    "mbps": round(size_mb / elapsed, 2), **extra,
                })
            except Exception as exc:  # noqa: BLE001
                return web.json_response({
                    **info, "probe": "uploadspeed", "ok": False,
                    "error": f"{type(exc).__name__}: {str(exc)[:200]}",
                })
            finally:
                work.unlink(missing_ok=True)
        if probe:
            # Точечные пробы проблемных операций: ?probe=comments|shorts|download.
            cache_map = getattr(debug_yt, "_probe_cache", None)
            if cache_map is None:
                cache_map = {}
                debug_yt._probe_cache = cache_map
            raw_clients = request.query.get("clients") or ""
            cache_key = (
                probe
                + (":" + (request.query.get("vid") or "") if probe in ("download", "clients", "inv", "invdl") else "")
                + (":" + raw_clients if probe == "clients" else "")
            )
            entry = cache_map.get(cache_key)
            now = time.monotonic()
            entry_valid = bool(entry and entry[0] > now)
            if entry_valid and request.query.get("fresh") != "1":
                return web.json_response({**info, **entry[1]})
            if entry_valid or request.query.get("fresh") == "1":
                stamps = getattr(debug_yt, "_fresh_at", None)
                if stamps is None:
                    stamps = {}
                    debug_yt._fresh_at = stamps
                if len(stamps) > 1000:
                    for stamp_key, stamp in list(stamps.items()):
                        if now - float(stamp) > 30.0:
                            stamps.pop(stamp_key, None)
                # fresh=1 не чаще раза в 30 с на пробу: иначе страницей можно
                # было бы нагружать YouTube бесконечно.
                if entry_valid and now - float(stamps.get(cache_key, 0.0)) < 30.0:
                    return web.json_response({**info, **entry[1]})
                stamps[cache_key] = now
            result: dict[str, object] = {"probe": probe}
            try:
                if probe == "comments":
                    items = await asyncio.wait_for(
                        ytdlp.comments("https://www.youtube.com/watch?v=dQw4w9WgXcQ", limit=3),
                        timeout=150,
                    )
                    result.update(
                        ok=bool(items), count=len(items),
                        sample=items[0]["text"][:80] if items else "",
                    )
                elif probe == "shorts":
                    # Общий каталог бота, а не новый экземпляр на каждый запрос.
                    catalog = bot._catalog if bot is not None else Catalog(ytdlp)
                    items = await asyncio.wait_for(catalog.shorts("", limit=3), timeout=90)
                    result.update(
                        ok=bool(items), count=len(items),
                        titles=[item.title[:50] for item in items[:3]],
                    )
                elif probe == "inv":
                    vid = request.query.get("vid") or "pZ5NsG3JB2M"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                        result.update(ok=False, error="bad vid")
                    else:
                        report = await asyncio.wait_for(
                            ytdlp.invidious_probe(vid), timeout=120,
                        )
                        result.update(ok=report.get("meta") == "ok", **report)
                        result["probe"] = "inv"
                elif probe == "clients":
                    vid = request.query.get("vid") or "jNQXAC9IVRw"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                        result.update(ok=False, error="bad vid")
                    else:
                        names = tuple(
                            item.strip() for item in raw_clients.split(",") if item.strip()
                        ) or CLIENT_CANDIDATES
                        report = await asyncio.wait_for(
                            ytdlp.clients_report(
                                f"https://www.youtube.com/watch?v={vid}", names,
                            ),
                            timeout=180,
                        )
                        result.update(
                            ok=any(item["ok"] for item in report),
                            working=[i["client"] for i in report if i["ok"]],
                            clients=report,
                        )
                elif probe == "invdl":
                    vid = request.query.get("vid") or "pZ5NsG3JB2M"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                        result.update(ok=False, error="bad vid")
                    else:
                        work = settings.work_dir / ("debug-" + uuid.uuid4().hex)
                        work.mkdir(parents=True, exist_ok=True)
                        try:
                            path = await asyncio.wait_for(
                                ytdlp._invidious_download(
                                    f"https://www.youtube.com/watch?v={vid}",
                                    work, height=240,
                                    max_bytes=50 * 1024 * 1024,
                                    audio_only=False, progress=None, section=None,
                                ),
                                timeout=140,
                            )
                            result.update(
                                ok=True, size=path.stat().st_size, name=path.name,
                                mode=getattr(ytdlp, "last_mode", ""),
                            )
                        except Exception as exc:  # noqa: BLE001
                            result.update(
                                ok=False,
                                error=f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)}",
                                details=str(getattr(exc, "details", "") or "")[-600:],
                                fallback_error=getattr(ytdlp, "last_fallback_error", ""),
                            )
                        finally:
                            shutil.rmtree(work, ignore_errors=True)
                elif probe == "download":
                    vid = request.query.get("vid") or "dQw4w9WgXcQ"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                        result.update(ok=False, error="bad vid")
                    else:
                        work = settings.work_dir / ("debug-" + uuid.uuid4().hex)
                        work.mkdir(parents=True, exist_ok=True)
                        try:
                            path = await asyncio.wait_for(
                                ytdlp.download(
                                    f"https://www.youtube.com/watch?v={vid}",
                                    work, height=240, max_bytes=50 * 1024 * 1024, audio_only=False,
                                ),
                                timeout=115,
                            )
                            result.update(
                                ok=True, size=path.stat().st_size, name=path.name,
                                mode=getattr(ytdlp, "last_mode", ""),
                            )
                        finally:
                            shutil.rmtree(work, ignore_errors=True)
                else:
                    result.update(ok=False, error="unknown probe")
            except Exception as exc:  # noqa: BLE001
                result.update(
                    ok=False,
                    error=f"{type(exc).__name__}: {getattr(exc, 'user_message', exc)}",
                    raw=str(getattr(exc, "details", "") or "")[-800:],
                    fallback_error=getattr(ytdlp, "last_fallback_error", ""),
                )
            done_at = time.monotonic()
            if len(cache_map) >= 300:
                for old_key, (expires, _) in list(cache_map.items()):
                    if expires <= done_at:
                        cache_map.pop(old_key, None)
                while len(cache_map) >= 300 and cache_map:
                    cache_map.pop(next(iter(cache_map)), None)
            cache_map[cache_key] = (done_at + 600, result)
            return web.json_response({**info, **result})
        if request.query.get("check") != "1":
            return web.json_response(info)
        cached = getattr(debug_yt, "_cached", None)
        if cached:
            return web.json_response({**info, **cached})
        try:
            items = await asyncio.wait_for(ytdlp.search("rick astley never gonna give you up", limit=1), timeout=90)
            info["yt_search"] = "ok" if items else "empty"
            if items:
                info["sample"] = items[0].title[:60]
        except Exception as exc:  # noqa: BLE001
            info["yt_search"] = f"fail: {type(exc).__name__}"
            info["yt_error"] = str(getattr(exc, "user_message", exc))[:200]
            # Сырой хвост stderr yt-dlp — без него не понять, что именно не так.
            info["yt_raw"] = str(getattr(exc, "details", "") or "")[-500:]
        # Проба именно видео (как при «Смотреть»/«Скачать»), а не только поиска.
        # Идём через ytdlp._run: он учитывает cookies, прокси и ffmpeg.
        try:
            out = await asyncio.wait_for(
                ytdlp._run(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    ["--dump-single-json", "--skip-download",
                     "https://www.youtube.com/watch?v=dQw4w9WgXcQ"],
                ),
                timeout=120,
            )
            data = json.loads(out.decode("utf-8", "replace")) if out else {}
            formats = data.get("formats") or []
            with_url = [f for f in formats if f.get("url")]
            video = [f for f in with_url if f.get("vcodec") not in (None, "none")]
            audio = [f for f in with_url if f.get("acodec") not in (None, "none")]
            info["yt_video"] = "ok" if with_url else "no_downloadable_formats"
            info["format_count"] = len(formats)
            info["format_url_count"] = len(with_url)
            info["video_format_count"] = len(video)
            info["audio_format_count"] = len(audio)
            info["video_heights"] = sorted(
                {f.get("height") for f in video if isinstance(f.get("height"), int)},
                reverse=True,
            )[:8]
            info["yt_video_raw"] = ""
        except Exception as exc2:  # noqa: BLE001
            info["yt_video"] = f"fail: {type(exc2).__name__}: {exc2}"
            info["yt_video_raw"] = str(getattr(exc2, "details", "") or "")[-500:]
        cache_keys = (
            "yt_search", "sample", "yt_error", "yt_raw", "yt_video", "yt_video_raw",
            "format_count", "format_url_count", "video_format_count",
            "audio_format_count", "video_heights",
        )
        debug_yt._cached = {k: info[k] for k in cache_keys if k in info}
        asyncio.get_event_loop().call_later(600, lambda: setattr(debug_yt, "_cached", None))
        return web.json_response(info)

    async def debug_yt(request: web.Request) -> web.Response:
        """Одна тяжёлая проба за раз; иначе 429.

        Иначе параллельные запросы к /debug/yt?probe=... запускают несколько
        yt-dlp и могут уронить бота на Render Free по памяти.
        """
        heavy = bool(request.query.get("probe") or request.query.get("check") == "1")
        if not heavy:
            return await debug_yt_impl(request)
        lock = getattr(debug_yt, "_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            debug_yt._lock = lock
        if lock.locked():
            return web.json_response(
                {"ok": False, "error": "diagnostic probe already running"},
                status=429,
                headers={"Retry-After": "5"},
            )
        async with lock:
            return await debug_yt_impl(request)

    async def index(_: web.Request) -> web.Response:
        return web.Response(
            text="Youmax MAX Bot · "+VERSION,
            content_type="text/plain",
            headers={"Cache-Control": "no-store"},
        )

    async def on_startup(_: web.Application) -> None:
        # Keep-alive поднимаем даже без токена: сервис должен оставаться тёплым.
        nonlocal keepalive_task
        ka = keepalive.configured()
        if ka:
            url, interval = ka
            keepalive_task = asyncio.create_task(
                keepalive.keep_alive_loop(url, interval)
            )
            log.info("Keep-alive включён: %s каждые %.0f с", url, interval)
        else:
            log.info("Keep-alive выключен (нужен RENDER_EXTERNAL_URL/PUBLIC_BASE_URL и KEEPALIVE!=0)")
        # Любая ошибка на старте (неверный токен, сеть, подписка) не должна
        # останавливать сервер: Render убил бы сервис, и в логах был бы не
        # диагноз, а «application failed to boot».
        if api is None or bot is None:
            log.error("MAX_BOT_TOKEN не задан — работает только страница")
            return
        try:
            me = await api.get_me()
            log.info("Webhook-бот %s (@%s) на связи", me.get("name"), me.get("username"))
        except Exception as exc:  # noqa: BLE001
            log.error("API MAX недоступен (проверьте MAX_BOT_TOKEN): %s", exc)
        bot._spawn(bot.watch_subscriptions())
        try:
            url = await auto_subscribe(api, settings)
        except Exception as exc:  # noqa: BLE001
            log.warning("Не удалось подписаться на вебхук: %s", exc)
        else:
            if url:
                log.info("Подписка на вебхук обновлена: %s", url)

    async def on_cleanup(_: web.Application) -> None:
        if keepalive_task is not None:
            keepalive_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await keepalive_task
        if bot is not None:
            # Сначала останавливаем задачи бота, чтобы они не обращались к уже
            # закрытому HTTP-клиенту MAX.
            for task in list(bot._tasks):
                task.cancel()
            if bot._tasks:
                await asyncio.gather(*bot._tasks, return_exceptions=True)
        if api is not None:
            await api.aclose()
        if bot is not None:
            bot._store.close()

    app = web.Application()
    app.router.add_post(settings.webhook_path, handle)
    app.router.add_get("/healthz", health)
    app.router.add_get("/debug/yt", debug_yt)
    # Диагностическая страница вместо удалённого мини-аппа.
    app.router.add_get("/", index)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    # run_app создаёт свой цикл событий, а main() уже запустил asyncio.run —
    # поэтому поднимаем сервер прямо в текущем цикле.
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, settings.webhook_host, settings.webhook_port)
    await site.start()
    log.info("Webhook слушает %s:%s%s", settings.webhook_host, settings.webhook_port, settings.webhook_path)
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


