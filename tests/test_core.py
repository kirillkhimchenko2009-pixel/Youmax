"""Юнит-тесты ядра бота (без сети и без реального yt-dlp)."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx

import cookie_bundle
from bot import (
    Session,
    Settings,
    VideoBot,
    auto_subscribe,
    build_card,
    cover_urls,
    human_duration,
    human_views,
    hint_keyboard,
    pick_heights,
    resolve_target,
    watch_url,
    youtube_video_id,
)
from catalog import Catalog
from downloader import (
    FALLBACK_CLIENTS,
    DownloadError,
    MediaInfo,
    SourceUnavailable,
    TooLarge,
    YtDlp,
    _flat_entries,
    detect_source,
    extract_link,
    format_selector,
    pick_thumbnail,
)
from store import Store
from maxapi import (
    VIDEO_READY_DELAYS,
    MaxApiError,
    MaxClient,
    _default_no_proxy,
    _valid_proxy,
)


class LinkTests(unittest.TestCase):
    def test_fragment_in_seconds(self) -> None:
        from bot import FRAGMENT_RE

        self.assertEqual(FRAGMENT_RE.fullmatch("90-150").groups(), ("90", "150"))

    def test_dotenv_with_windows_bom(self) -> None:
        from bot import load_dotenv

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            path = Path(directory) / ".env"
            path.write_text("MAX_BOT_TOKEN=test", encoding="utf-8-sig")
            load_dotenv(str(path))
            self.assertEqual(os.environ.get("MAX_BOT_TOKEN"), "test")

    def test_repeat_subscription_keeps_last_video(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Store(Path(directory) / "test.db")
            db.subscribe(1, "channel", "Old")
            db.mark_last_video(1, "channel", "video")
            db.subscribe(1, "channel", "New")
            self.assertEqual(db.channels_to_check(), [(1, "channel", "New", "video")])
            db.close()

    def test_extract_link(self) -> None:
        self.assertEqual(extract_link("смотри https://youtu.be/abc?t=1, круто"), "https://youtu.be/abc?t=1")
        self.assertIsNone(extract_link("просто текст без ссылки"))

    def test_detect_source(self) -> None:
        self.assertEqual(detect_source("https://www.youtube.com/watch?v=1"), "youtube")
        self.assertEqual(detect_source("https://youtu.be/1"), "youtube")
        self.assertEqual(detect_source("https://vk.com/video-1_2"), "vk")
        self.assertEqual(detect_source("https://vkvideo.ru/video-1_2"), "vk")
        self.assertEqual(detect_source("https://rutube.ru/video/0123456789abcdef0123456789abcdef/"), "rutube")
        self.assertEqual(detect_source("https://rutube.ru/play/embed/0123456789abcdef0123456789abcdef"), "rutube")
        self.assertEqual(detect_source("https://example.com/v/1"), "other")

    def test_start_text_mentions_supported_sources(self) -> None:
        from ui import start_text

        text = start_text(240)
        self.assertIn("VK", text)
        self.assertIn("Rutube", text)
        self.assertIn("240", text)

    def test_duration(self) -> None:
        self.assertEqual(human_duration(90), "1:30")
        self.assertEqual(human_duration(3661), "1:01:01")
        self.assertEqual(human_duration(0), "")

    def test_human_views(self) -> None:
        self.assertEqual(human_views(950), "950 просмотров")
        self.assertEqual(human_views(12_400), "12 тыс. просмотров")
        self.assertEqual(human_views(1_500_000), "1.5 млн просмотров")
        self.assertEqual(human_views(1_600_000_000), "1.6 млрд просмотров")
        self.assertEqual(human_views(None), "")


class FeedTests(unittest.TestCase):
    def test_flat_entries_parses_metadata_and_skips_invalid_entries(self) -> None:
        stdout = json.dumps({
            "entries": [
                None,
                {"title": "Без ID"},
                {
                    "id": "video-1",
                    "title": "  Название  ",
                    "duration": 95,
                    "channel": "Канал",
                },
            ]
        }, ensure_ascii=False).encode("utf-8")

        entries = _flat_entries(stdout)

        self.assertEqual(len(entries), 1)
        info = entries[0]
        self.assertEqual(info.title, "Название")
        self.assertEqual(info.video_id, "video-1")
        self.assertEqual(info.url, "https://www.youtube.com/watch?v=video-1")
        self.assertEqual(info.duration, 95)
        self.assertEqual(info.uploader, "Канал")

    def test_hint_keyboard_has_three_sections(self) -> None:
        buttons = [button for row in hint_keyboard() for button in row]
        payloads = [button["payload"] for button in buttons]
        # Главное меню: три крупных раздела вместо россыпи кнопок.
        self.assertEqual(payloads, ["foryou", "find", "library"])
        self.assertEqual(
            [button["text"] for button in buttons],
            ["▶ Смотреть", "🔎 Найти", "📚 Моё"],
        )

    def test_search_and_recommendations_are_coroutines(self) -> None:
        self.assertTrue(inspect.iscoroutinefunction(YtDlp.search))
        self.assertTrue(inspect.iscoroutinefunction(YtDlp.recommendations))


class SearchTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_search_returns_no_results_without_starting_process(self) -> None:
        ytdlp = YtDlp("yt-dlp")
        with patch("downloader.asyncio.create_subprocess_exec") as create_process:
            self.assertEqual(await ytdlp.search("   \n "), [])
        create_process.assert_not_called()

    async def test_comments_request_enables_comments_and_valid_limits(self) -> None:
        captured: dict = {}

        async def fake_run(url, extra, **kwargs):
            captured["url"] = url
            captured["extra"] = extra
            return json.dumps({
                "comments": [
                    {"author": "Автор", "text": "Привет", "like_count": 3},
                ]
            }).encode("utf-8")

        ytdlp = YtDlp("yt-dlp")
        with patch.object(ytdlp, "_run", side_effect=fake_run):
            result = await ytdlp.comments("https://www.youtube.com/watch?v=x", limit=5)

        args = captured["extra"]
        self.assertIn("--write-comments", args)
        self.assertNotIn("--no-write-comments", args)
        extractor = args[args.index("--extractor-args") + 1]
        # Первый параметр — общий лимит, второй — корневые комментарии.
        # Раньше там стояло 0, поэтому комментариев не было вообще.
        self.assertIn("max_comments=5,all,0", extractor)
        self.assertIn("comment_sort=top", extractor)
        self.assertIn("player_skip=webpage", extractor)
        self.assertEqual(result, [{"author": "Автор", "text": "Привет", "likes": "3"}])

    def test_base_args_skip_webpage_for_render_ip(self) -> None:
        args = YtDlp("yt-dlp", ffmpeg="")._base_args()
        # Обход 429 на HTML-странице watch: остаёмся на API-запросах.
        extractor = args[args.index("--extractor-args") + 1]
        self.assertIn("player_skip=webpage", extractor)

    def test_youtube_id_and_invidious_format_pick(self) -> None:
        from downloader import YtDlp, youtube_id

        self.assertEqual(youtube_id("https://www.youtube.com/watch?v=pZ5NsG3JB2M"), "pZ5NsG3JB2M")
        self.assertEqual(youtube_id("https://youtu.be/pZ5NsG3JB2M?t=12"), "pZ5NsG3JB2M")
        self.assertEqual(youtube_id("https://www.youtube.com/shorts/abcdefghijk"), "abcdefghijk")
        self.assertIsNone(youtube_id("https://vk.com/video1_2"))
        data = {
            "adaptiveFormats": [
                {"type": 'video/mp4; codecs="avc1.4D401E"', "qualityLabel": "360p", "bitrate": "300", "url": "v360"},
                {"type": 'video/mp4; codecs="avc1.640028"', "qualityLabel": "1080p", "bitrate": "2000", "url": "v1080"},
                {"type": 'audio/mp4; codecs="mp4a.40.2"', "bitrate": "128", "url": "a128"},
                {"type": 'audio/webm; codecs="opus"', "bitrate": "160", "url": "a160"},
            ],
        }
        picked = YtDlp._pick_invidious_formats(data, 720, False)
        self.assertEqual(picked["video"]["url"], "v360")
        self.assertEqual(picked["audio"]["url"], "a128")
        only_audio = YtDlp._pick_invidious_formats(data, None, True)
        self.assertEqual(only_audio["audio"]["url"], "a128")
        # У части инстансов нет qualityLabel/height — высоту берём по itag.
        bare = {
            "adaptiveFormats": [
                {"type": 'video/mp4; codecs="avc1.640028"', "itag": 137, "bitrate": "2500", "url": "v1080"},
                {"type": 'video/mp4; codecs="avc1.4D4015"', "itag": 133, "bitrate": "300", "url": "v240"},
                {"type": 'audio/mp4; codecs="mp4a.40.2"', "itag": 140, "bitrate": "128", "url": "a128"},
            ],
        }
        bare_picked = YtDlp._pick_invidious_formats(bare, 240, False)
        self.assertEqual(bare_picked["video"]["url"], "v240")
        # Русская аудиодорожка важнее битрейта и кодека.
        dubbed = {
            "adaptiveFormats": [
                {"type": 'video/mp4; codecs="avc1.640028"', "qualityLabel": "720p", "bitrate": "2000", "url": "v720"},
                {"type": 'audio/mp4; codecs="mp4a.40.2"', "bitrate": "128", "language": "en", "url": "a_en"},
                {"type": 'audio/webm; codecs="opus"', "bitrate": "160", "language": "ru", "url": "a_ru"},
            ],
        }
        dubbed_picked = YtDlp._pick_invidious_formats(dubbed, 720, False)
        self.assertEqual(dubbed_picked["audio"]["url"], "a_ru")
        self.assertEqual(
            YtDlp._pick_invidious_formats(dubbed, None, True)["audio"]["url"], "a_ru",
        )

    def test_ffmpeg_location_is_passed_to_ytdlp(self) -> None:
        ytdlp = YtDlp("yt-dlp", ffmpeg="/usr/bin/ffmpeg")
        args = ytdlp._base_args()
        self.assertEqual(args[args.index("--ffmpeg-location") + 1], "/usr/bin/ffmpeg")
        self.assertNotIn("--ffmpeg-location", YtDlp("yt-dlp", ffmpeg="")._base_args())

    def test_youtube_only_extractor_args_and_cookies(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            master = Path(tmp) / "cookies.txt"
            master.write_text(
                "# Netscape HTTP Cookie File\n"
                ".youtube.com\tTRUE\t/\tTRUE\t2000000000\tLOGIN_INFO\tlogin\n",
                encoding="utf-8",
            )
            ytdlp = YtDlp(
                "yt-dlp", cookies=str(master), ffmpeg="",
                pot_url="http://127.0.0.1:4416", pot_plugin_dir="/opt/youmax/pot/plugin_root",
            )
            yt_args = ytdlp._base_args(source="youtube")
            self.assertIn("--cookies", yt_args)
            self.assertIn("--plugin-dirs", yt_args)
            self.assertIn("youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416", yt_args)
            self.assertTrue(any(
                "youtube:player_skip=webpage" in item for item in yt_args
            ))
            # VK и Rutube не должны получать YouTube-клиентов, PO Token и cookies.
            for source in ("vk", "rutube", "other"):
                args = ytdlp._base_args(source=source)
                joined = " ".join(args)
                self.assertNotIn("--cookies", args)
                self.assertNotIn("--plugin-dirs", args)
                self.assertNotIn("player_skip=webpage", joined)
                self.assertNotIn("youtubepot", joined)
                self.assertEqual(ytdlp._attempts_for(source), [(False, None)])
            self.assertEqual(len(ytdlp._attempts_for("youtube")), 2)

    def test_routes_prioritize_direct_and_are_per_source(self) -> None:
        ytdlp = YtDlp("yt-dlp", proxy="http://127.0.0.1:1080", ffmpeg="")
        ytdlp._good_routes["youtube"] = "http://127.0.0.1:1080"
        ytdlp._good_routes["vk"] = None
        self.assertEqual(ytdlp._routes("youtube"), ["http://127.0.0.1:1080", None])
        self.assertEqual(ytdlp._routes("vk"), [None, "http://127.0.0.1:1080"])
        # Блокировка YouTube не переключает VK/Rutube на прокси.
        ytdlp._direct_blocked["youtube"] = 10**18
        self.assertEqual(ytdlp._routes("youtube"), ["http://127.0.0.1:1080", None])
        self.assertEqual(ytdlp._routes("rutube"), ["http://127.0.0.1:1080", None])
        # Явный proxy=None — прямой маршрут, а не подстановка self.proxy.
        self.assertNotIn("--proxy", ytdlp._base_args(proxy=None))
        self.assertIn("--proxy", ytdlp._base_args())

    async def test_ytdlp_uses_isolated_cookie_copy_and_keeps_master(self) -> None:
        import tempfile
        from unittest.mock import AsyncMock

        calls: list[tuple] = []
        captured: dict = {}

        class FakeProcess:
            def __init__(self, returncode: int, stdout: bytes, stderr: bytes) -> None:
                self.returncode = returncode
                self._stdout = stdout
                self._stderr = stderr

            async def communicate(self):
                return self._stdout, self._stderr

        async def fake_exec(*args, **kwargs):
            calls.append(args)
            if "--cookies" not in args:
                # Анонимный запрос упирается в проверку «не бот».
                return FakeProcess(1, b"", b"ERROR: Sign in to confirm you're not a bot")
            cookie_arg = args[args.index("--cookies") + 1]
            captured["cookie_arg"] = cookie_arg
            # Имитируем yt-dlp: он перезаписывает переданный cookie jar.
            Path(cookie_arg).write_text("испорчено", encoding="utf-8")
            return FakeProcess(0, b"{}", b"")

        with tempfile.TemporaryDirectory() as tmp:
            original = (
                "# Netscape HTTP Cookie File\n"
                "#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t2000000000\tLOGIN_INFO\tlogin\n"
            )
            master = Path(tmp) / "cookies.txt"
            master.write_text(original, encoding="utf-8")
            ytdlp = YtDlp("yt-dlp", cookies=str(master), ffmpeg="")
            with patch("downloader.asyncio.create_subprocess_exec", new=AsyncMock(side_effect=fake_exec)):
                out = await ytdlp._run(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    ["--dump-single-json"],
                )

            self.assertEqual(out, b"{}")
            # Авторизованные cookies — первая попытка для YouTube.
            self.assertEqual(len(calls), 1)
            self.assertIn("--cookies", calls[0])
            self.assertNotEqual(captured["cookie_arg"], str(master))
            self.assertTrue(Path(captured["cookie_arg"]).name.startswith("youmax-cookies-"))
            # Исходный файл не тронут, временная копия удалена после запуска.
            self.assertEqual(master.read_text(encoding="utf-8"), original)
            self.assertFalse(Path(captured["cookie_arg"]).exists())

    async def test_ytdlp_prefers_anonymous_mode(self) -> None:
        import tempfile
        from unittest.mock import AsyncMock

        seen: dict = {}

        class FakeProcess:
            returncode = 0

            async def communicate(self):
                return b"{}", b""

        async def fake_exec(*args, **kwargs):
            seen["args"] = args
            return FakeProcess()

        with tempfile.TemporaryDirectory() as tmp:
            master = Path(tmp) / "cookies.txt"
            master.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
            ytdlp = YtDlp("yt-dlp", cookies=str(master), ffmpeg="")
            self.assertFalse(ytdlp.cookies_authenticated())
            with patch("downloader.asyncio.create_subprocess_exec", new=AsyncMock(side_effect=fake_exec)):
                await ytdlp._run(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    ["--dump-single-json"],
                )

            # Без входа в cookies попытка анонимная, cookies не передаются.
            self.assertNotIn("--cookies", seen["args"])
            self.assertNotIn("--cookies-from-browser", seen["args"])
            self.assertEqual(master.read_text(encoding="utf-8"), "# Netscape HTTP Cookie File\n")

    async def test_download_tries_anonymous_after_cookie_block(self) -> None:
        from downloader import BlockedError

        attempts: list[bool] = []
        clients: list[str | None] = []

        async def fake_download_via(url, dest, route, **kwargs):
            attempts.append(kwargs["use_cookies"])
            clients.append(kwargs["player_client"])
            if kwargs["use_cookies"]:
                raise BlockedError("Sign in to confirm you're not a bot")
            return dest / "ok.mp4"

        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)
            master = dest / "cookies.txt"
            master.write_text(
                "# Netscape HTTP Cookie File\n"
                ".youtube.com\tTRUE\t/\tTRUE\t2000000000\tLOGIN_INFO\tlogin\n",
                encoding="utf-8",
            )
            ytdlp = YtDlp("yt-dlp", cookies=str(master), ffmpeg="")
            with patch.object(ytdlp, "_download_via", side_effect=fake_download_via):
                path = await ytdlp.download(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    dest, max_bytes=1024,
                )
        self.assertEqual(path, dest / "ok.mp4")
        # Сначала cookies, затем один анонимный клиент на том же маршруте.
        self.assertEqual(attempts, [True, False])
        self.assertEqual(clients, [None, None])

    async def test_vk_and_rutube_use_single_anonymous_attempt(self) -> None:
        calls: list[dict] = []

        async def fake_download_via(url, dest, route, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                raise __import__("downloader").SourceUnavailable(
                    "Выбранное качество недоступно (requested format is not available)",
                )
            return dest / "ok.mp4"

        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)
            for url in (
                "https://vk.com/video-77521_162222515",
                "https://rutube.ru/video/0123456789abcdef0123456789abcdef/",
            ):
                calls.clear()
                ytdlp = YtDlp("yt-dlp", ffmpeg="")
                with patch.object(ytdlp, "_download_via", side_effect=fake_download_via):
                    path = await ytdlp.download(url, dest, max_bytes=1024)
                self.assertEqual(path, dest / "ok.mp4")
                self.assertEqual([c["use_cookies"] for c in calls], [False, False])
                self.assertEqual([c["player_client"] for c in calls], [None, None])
                self.assertEqual(calls[1]["format_override"], "b")
                self.assertEqual(calls[1]["mode"], "anonymous+b")
        # Для VK/Rutube _attempts_for не перебирает YouTube-клиентов.
        ytdlp = YtDlp("yt-dlp", ffmpeg="")
        self.assertEqual(ytdlp._attempts_for("vk"), [(False, None)])
        self.assertEqual(ytdlp._attempts_for("rutube"), [(False, None)])
        args = ytdlp._download_args(
            "https://rutube.ru/video/0123456789abcdef0123456789abcdef/",
            Path("."), route=None, height=720, audio_only=False, section=None,
            use_cookies=False, player_client=None,
        )
        self.assertNotIn("youtube:player_skip=webpage", " ".join(args))
        self.assertNotIn("--cookies", args)

    def test_error_text_is_source_aware(self) -> None:
        ytdlp = YtDlp("yt-dlp", ffmpeg="")
        yt_error = ytdlp._error("ERROR: Sign in to confirm you're not a bot", source="youtube")
        vk_error = ytdlp._error("ERROR: Sign in to confirm you're not a bot", source="vk")
        self.assertIn("YouTube", yt_error.user_message)
        self.assertNotIn("YouTube", vk_error.user_message)
        self.assertIn("Попробуйте", vk_error.user_message)

    def test_anonymous_cookies_are_skipped_and_pot_args_passed(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            master = Path(tmp) / "cookies.txt"
            master.write_text(
                "# Netscape HTTP Cookie File\n"
                ".youtube.com\tTRUE\t/\tTRUE\t2000000000\tVISITOR_INFO1_LIVE\tabc\n",
                encoding="utf-8",
            )
            ytdlp = YtDlp(
                "yt-dlp", cookies=str(master), ffmpeg="",
                pot_url="http://127.0.0.1:4416", pot_plugin_dir="/opt/youmax/pot/plugin_root",
            )
            self.assertFalse(ytdlp.cookies_authenticated())
            self.assertNotIn((True, None), ytdlp._attempts())
            args = ytdlp._base_args()
            self.assertIn("--plugin-dirs", args)
            self.assertEqual(args[args.index("--plugin-dirs") + 1], "/opt/youmax/pot/plugin_root")
            self.assertIn("youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416", args)

    async def test_download_final_error_is_not_retried(self) -> None:
        from downloader import FinalError

        calls = 0

        async def fake_download_via(url, dest, route, **kwargs):
            nonlocal calls
            calls += 1
            raise FinalError("private")

        ytdlp = YtDlp("yt-dlp", cookies="cookies.txt", ffmpeg="")
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(ytdlp, "_download_via", side_effect=fake_download_via):
                with self.assertRaises(FinalError):
                    await ytdlp.download("https://example.com", Path(tmp), max_bytes=1024)
        self.assertEqual(calls, 1)

    async def test_cookie_copy_keeps_cookies_unchanged(self) -> None:
        import tempfile
        from unittest.mock import AsyncMock

        seen: dict = {}

        class FakeProcess:
            def __init__(self, returncode: int, stdout: bytes, stderr: bytes) -> None:
                self.returncode = returncode
                self._stdout = stdout
                self._stderr = stderr

            async def communicate(self):
                return self._stdout, self._stderr

        async def fake_exec(*args, **kwargs):
            if "--cookies" not in args:
                return FakeProcess(1, b"", b"ERROR: Sign in to confirm you're not a bot")
            cookie_arg = args[args.index("--cookies") + 1]
            seen["cookies"] = Path(cookie_arg).read_text(encoding="utf-8")
            return FakeProcess(0, b"{}", b"")

        original = (
            "# Netscape HTTP Cookie File\n"
            ".google.com\tTRUE\t/\tFALSE\t2000000000\tSAPISID\tsecret-google\n"
            "#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t2000000000\tLOGIN_INFO\tlogin\n"
            ".youtube.com\tTRUE\t/\tFALSE\t2000000000\t__Secure-3PAPISID\tsecret-yt\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            master = Path(tmp) / "cookies.txt"
            master.write_text(original, encoding="utf-8")
            ytdlp = YtDlp("yt-dlp", cookies=str(master), ffmpeg="")
            with patch("downloader.asyncio.create_subprocess_exec", new=AsyncMock(side_effect=fake_exec)):
                await ytdlp._run(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    ["--dump-single-json"],
                )

        # Значения google.com не должны копироваться на .youtube.com:
        # у YouTube свои SID/PSID, чужие значения ломают сессию.
        self.assertEqual(seen["cookies"], original)

    def test_cookie_bundle_roundtrip_and_tamper(self) -> None:
        payload = b"# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tLOGIN_INFO\tx\n"
        blob = cookie_bundle.encrypt_cookies("token-123", payload)
        self.assertNotIn("LOGIN_INFO", blob)
        self.assertEqual(cookie_bundle.decrypt_cookies("token-123", blob), payload)
        with self.assertRaises(Exception):
            cookie_bundle.decrypt_cookies("other-token", blob)
        with self.assertRaises(Exception):
            cookie_bundle.decrypt_cookies("token-123", blob[:-4] + "AAAA")


class FormatTests(unittest.TestCase):
    def test_selector_prefers_h264(self) -> None:
        selector = format_selector(720)
        self.assertIn("vcodec^=avc1", selector)
        self.assertIn("height<=720", selector)
        self.assertIn("language^=ru", selector)
        self.assertLess(
            selector.index("language^=ru"), selector.index("b[height=720][ext=mp4]/"),
        )
        self.assertEqual(
            format_selector(None, audio_only=True), "bestaudio[language^=ru]/best",
        )

    def test_pick_heights(self) -> None:
        self.assertEqual(pick_heights([1080, 720, 360, 144]), [1080, 720, 360])
        self.assertEqual(pick_heights([]), [])

    def test_pick_thumbnail_takes_biggest(self) -> None:
        data = {
            "thumbnail": "https://i.ytimg.com/vi/x/hqdefault.jpg",
            "thumbnails": [
                {"url": "https://i.ytimg.com/vi/x/hqdefault.jpg", "width": 480, "height": 360},
                {"url": "https://i.ytimg.com/vi/x/maxresdefault.jpg", "width": 1280, "height": 720},
                {"url": "https://i.ytimg.com/vi/x/sddefault.jpg", "width": 640, "height": 480},
            ],
        }
        self.assertEqual(
            pick_thumbnail(data),
            ("https://i.ytimg.com/vi/x/maxresdefault.jpg", 1280 * 720),
        )
        # Без списка thumbnails берём единственную обложку.
        self.assertEqual(pick_thumbnail({"thumbnail": "https://a/b.jpg"}), ("https://a/b.jpg", 0))
        self.assertEqual(pick_thumbnail({}), (None, 0))


class ErrorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ytdlp = YtDlp("yt-dlp")

    def test_private_video(self) -> None:
        error = self.ytdlp._error("ERROR: [youtube] x: Private video. Sign in if you've been granted access")
        self.assertIsInstance(error, SourceUnavailable)
        self.assertIn("приватное", error.user_message)

    def test_geo_blocked_video(self) -> None:
        error = self.ytdlp._error("ERROR: [youtube] x: The uploader has not made this video available in your country")
        self.assertIn("гео-ограничение", error.user_message)

    def test_unavailable_video(self) -> None:
        error = self.ytdlp._error("ERROR: [youtube] x: Video unavailable")
        self.assertIn("недоступно", error.user_message)

    def test_bot_check_has_no_technical_jargon_for_user(self) -> None:
        error = self.ytdlp._error("ERROR: Sign in to confirm you're not a bot")
        self.assertIn("Попробуйте позже", error.user_message)
        for jargon in ("cookies", "COOKIES_BASE64", "прокси", "YTDLP_PROXY", "README"):
            self.assertNotIn(jargon, error.user_message)
        # Технические детали остаются в логах/деталях ошибки.
        self.assertIn("Sign in to confirm", error.details)


class CardTests(unittest.TestCase):
    def setUp(self) -> None:
        info = MediaInfo(
            url="https://youtu.be/x",
            title="Тестовое <видео>",
            uploader="Автор",
            duration=90,
            heights=[1080, 720, 360],
        )
        self.session = Session(sid="abc", url="https://youtu.be/x", info=info, created=0)

    def test_card_buttons(self) -> None:
        text, rows = build_card(self.session)
        payloads = [button["payload"] for row in rows for button in row if button["type"] == "callback"]
        self.assertIn("watch|abc", payloads)
        self.assertIn("quality|abc", payloads)
        self.assertIn("au|abc", payloads)
        self.assertIn("later|abc", payloads)
        self.assertIn("like|abc", payloads)
        self.assertIn("more|abc", payloads)
        self.assertIn("goto|home", payloads)
        self.assertIn("home", payloads)
        self.assertIn("Тестовое &lt;видео&gt;", text)

    def test_card_uses_liked_saved_and_back_state(self) -> None:
        text, rows = build_card(
            self.session, liked=True, saved=True, back="feed|f1",
        )
        buttons = [button for row in rows for button in row]
        texts = [button.get("text", "") for button in buttons]
        payloads = [button.get("payload", "") for button in buttons]
        self.assertIn("💔 Убрать из избранного", texts)
        self.assertIn("✅ В «Позже»", texts)
        self.assertIn("goto|feed|f1", payloads)
        self.assertIn("▶ Смотреть", texts)
        self.assertEqual(rows[0][0]["payload"], "watch|abc")

    def test_card_has_watch_button_and_more(self) -> None:
        _, rows = build_card(self.session)
        buttons = [button for row in rows for button in row]
        payloads = [button.get("payload", "") for button in buttons]
        # Главное действие — «▶ Смотреть», остальное спрятано в «⋯ Ещё».
        self.assertIn("watch|abc", payloads)
        self.assertIn("more|abc", payloads)
        texts = [button["text"] for button in buttons]
        self.assertIn("▶ Смотреть", texts)
        self.assertIn("⋯ Ещё", texts)
        self.assertNotIn("▶️ Смотреть в YouTube", texts)

    def test_card_shows_channel_duration_views(self) -> None:
        info = MediaInfo(
            url="https://youtu.be/x", title="Заголовок", uploader="Канал",
            duration=125, view_count=1_500_000, heights=[720],
        )
        text, _ = build_card(Session(sid="v", url=info.url, info=info, created=0))
        self.assertIn("Канал", text)
        self.assertIn("2:05", text)
        self.assertIn("1.5 млн просмотров", text)

    def test_card_quality_buttons_are_callbacks(self) -> None:
        _, rows = build_card(self.session)
        quality = [b for row in rows for b in row if b["type"] == "callback" and b["payload"].startswith("quality|")]
        # Качество выбирается на отдельном экране по кнопке «⬇ Скачать».
        self.assertEqual([b["text"] for b in quality], ["⬇ Скачать"])
        self.assertEqual(quality[0]["payload"], "quality|abc")

    def test_long_video_warning(self) -> None:
        info = MediaInfo(url="u", title="X", duration=3 * 3600, heights=[1080])
        self.assertTrue(info.will_be_too_large(240))
        short = MediaInfo(url="u", title="X", duration=30, heights=[720])
        self.assertFalse(short.will_be_too_large(240))

    def test_size_estimate_is_realistic_for_long_720p(self) -> None:
        from ui import estimated_size_mb

        info = MediaInfo(url="u", title="X", duration=1800, heights=[720])
        # 30 минут 720p — около 540 МБ, а не 225 МБ, как при старой оценке.
        self.assertGreater(info.estimated_bytes(), 500 * 1024 * 1024)
        self.assertTrue(info.will_be_too_large(240))
        self.assertGreaterEqual(estimated_size_mb(info, 720), 500)

    def test_fast_attempts_are_capped(self) -> None:
        ytdlp = YtDlp("yt-dlp", ffmpeg="")
        attempts = ytdlp._fast_attempts()
        self.assertLessEqual(len([item for item in attempts if not item[0]]), 2)

    def test_watch_url_normalises_youtube_forms(self) -> None:
        cases = {
            "https://youtu.be/x?t=30": "x",
            "https://www.youtube.com/watch?v=x&list=1": "x",
            "https://www.youtube.com/shorts/x": "x",
            "https://m.youtube.com/embed/x": "x",
            "https://www.youtube.com/live/x": "x",
        }
        for url, expected in cases.items():
            self.assertEqual(youtube_video_id(url), expected, url)
        self.assertIsNone(youtube_video_id("https://vk.com/video-1_2"))
        info = MediaInfo(url="https://youtu.be/x?t=30", title="X")
        session = Session(sid="s", url=info.url, info=info, created=0)
        self.assertEqual(watch_url(session), "https://www.youtube.com/watch?v=x")

    def test_cover_urls_prefer_maxres(self) -> None:
        info = MediaInfo(
            url="https://youtu.be/x", title="X",
            thumbnail="https://i.ytimg.com/vi/x/hqdefault.jpg", thumbnail_area=480 * 360,
        )
        urls = cover_urls(info)
        self.assertEqual(urls[0], "https://i.ytimg.com/vi/x/maxresdefault.jpg")
        self.assertIn("https://i.ytimg.com/vi/x/hqdefault.jpg", urls)
        self.assertEqual(len(urls), len(set(urls)))
        # Не-YouTube: только то, что нашёл yt-dlp.
        other = MediaInfo(url="https://example.com/v", title="X", thumbnail="https://example.com/a.jpg")
        self.assertEqual(cover_urls(other), ["https://example.com/a.jpg"])

    def test_resolve_target(self) -> None:
        message = {"recipient": {"chat_id": 7, "user_id": 3}, "sender": {"user_id": 3}}
        self.assertEqual(resolve_target(message), {"chat_id": 7})
        self.assertEqual(resolve_target({"sender": {"user_id": 3}}), {"user_id": 3})


class EnvTests(unittest.TestCase):
    def test_broken_no_proxy_is_cleaned(self) -> None:
        import os

        previous = os.environ.get("NO_PROXY")
        os.environ["NO_PROXY"] = "localhost,127.0.0.1,::1,[::1],,bad["
        try:
            # httpx разбирает и "::1", и "[::1]" как host="[" port=":1]" —
            # IPv6-записи отбрасываем целиком, мусор bad[ тоже
            self.assertEqual(_default_no_proxy(), "localhost,127.0.0.1")
        finally:
            if previous is None:
                os.environ.pop("NO_PROXY", None)
            else:
                os.environ["NO_PROXY"] = previous

    def test_bad_proxy_is_ignored(self) -> None:
        self.assertIsNone(_valid_proxy("[::1]"))
        self.assertEqual(_valid_proxy("http://127.0.0.1:1080"), "http://127.0.0.1:1080")


class SubscribeTests(unittest.IsolatedAsyncioTestCase):
    """Автоподписка на вебхук: адрес берётся из окружения хостинга."""

    class Api:
        def __init__(self) -> None:
            self.urls: list[str] = []

        async def subscribe(self, url: str) -> None:
            self.urls.append(url)

    async def test_render_external_url_is_used(self) -> None:
        api = self.Api()
        env = {"RENDER_EXTERNAL_URL": "https://youmax.onrender.com/", "AUTO_SUBSCRIBE": "1"}
        with patch.dict("os.environ", env, clear=False):
            url = await auto_subscribe(api, Settings(token="t"))
        self.assertEqual(url, "https://youmax.onrender.com/webhook")
        self.assertEqual(api.urls, ["https://youmax.onrender.com/webhook"])

    async def test_no_address_means_no_request(self) -> None:
        api = self.Api()
        with patch.dict("os.environ", {"AUTO_SUBSCRIBE": "1"}, clear=False):
            with patch.dict("os.environ", {}, clear=True):
                self.assertIsNone(await auto_subscribe(api, Settings(token="t")))
        self.assertEqual(api.urls, [])

    async def test_auto_subscribe_can_be_disabled(self) -> None:
        api = self.Api()
        env = {"RENDER_EXTERNAL_URL": "https://youmax.onrender.com", "AUTO_SUBSCRIBE": "0"}
        with patch.dict("os.environ", env, clear=False):
            self.assertIsNone(await auto_subscribe(api, Settings(token="t")))
        self.assertEqual(api.urls, [])


def _client(handler, **kwargs) -> MaxClient:
    return MaxClient(
        "token", transport=httpx.MockTransport(handler), ready_delays=(0, 0), **kwargs
    )


class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def test_send_message_payload(self) -> None:
        captured: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["url"] = str(request.url)
            captured["body"] = json.loads(request.content)
            return httpx.Response(200, json={"message": {"body": {"mid": "m1"}}})

        client = _client(handler)
        try:
            message = await client.send_message(
                chat_id=42,
                text="привет",
                keyboard=[[{"type": "link", "text": "x", "url": "https://example.com"}]],
            )
        finally:
            await client.aclose()

        self.assertIn("chat_id=42", captured["url"])
        self.assertEqual(captured["body"]["format"], "html")
        self.assertEqual(captured["body"]["attachments"][0]["type"], "inline_keyboard")
        self.assertEqual(message["body"]["mid"], "m1")

    async def test_upload_takes_token_from_first_step(self) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            if request.url.path == "/uploads":
                return httpx.Response(200, json={"url": "https://up.example/file", "token": "tok-1"})
            return httpx.Response(200, text="<retval>1</retval>")

        client = _client(handler)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v.mp4"
            path.write_bytes(b"0" * 32)
            try:
                token = await client.upload("video", path, "video/mp4")
            finally:
                await client.aclose()

        self.assertEqual(token, "tok-1")
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[1].url.host, "up.example")

    async def test_upload_parses_xml_token(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/uploads":
                return httpx.Response(200, json={"url": "https://up.example/file"})
            return httpx.Response(200, text="<response><token>xml-token</token></response>")

        client = _client(handler)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v.mp4"
            path.write_bytes(b"0" * 8)
            try:
                token = await client.upload("video", path, "video/mp4")
            finally:
                await client.aclose()
        self.assertEqual(token, "xml-token")

    async def test_attachment_not_ready_retry(self) -> None:
        attempts: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            attempts.append(request)
            if len(attempts) == 1:
                return httpx.Response(400, json={"code": "attachment.not.ready", "message": "wait"})
            return httpx.Response(200, json={"message": {"body": {"mid": "m2"}}})

        client = _client(handler)
        try:
            message = await client.send_attachment("video", "tok", chat_id=1)
        finally:
            await client.aclose()
        self.assertEqual(message["body"]["mid"], "m2")
        self.assertEqual(len(attempts), 2)


class FakeApi:
    def __init__(
        self, reject_images: bool = False, not_ready_kinds: tuple[str, ...] = (),
    ) -> None:
        self.sent: list[dict] = []
        self.edited: list[tuple[str, dict]] = []
        self.uploads: list[tuple[str, str]] = []
        self.answered: list[dict] = []
        self.ready_delays: list[object] = []
        self.reject_images = reject_images
        self.not_ready_kinds = set(not_ready_kinds)

    async def answer_callback(self, callback_id, **kwargs):
        self.answered.append({"callback_id": callback_id, **kwargs})
        return {}

    async def send_message(self, **kwargs):
        if self.reject_images and any(item["type"] == "image" for item in kwargs.get("attachments") or ()):
            raise MaxApiError(400, {"code": "attachment.not.ready"})
        self.sent.append(kwargs)
        return {"body": {"mid": "new"}}

    async def edit_message(self, message_id, **kwargs):
        self.edited.append((message_id, kwargs))
        return {"body": {"mid": message_id}}

    async def upload(self, kind, path, mime):
        self.uploads.append((kind, "tok"))
        return "tok"

    async def send_attachment(
        self, kind, token, *, text="", keyboard=None, ready_delays=None, **target,
    ):
        self.ready_delays.append(ready_delays)
        if kind in self.not_ready_kinds:
            raise MaxApiError(400, {"code": "attachment.not.ready"})
        self.sent.append({
            "text": text,
            "attachments": [{"type": kind, "payload": {"token": token}}],
            "keyboard": keyboard,
            **target,
        })
        return {"body": {"mid": "att"}}


class FakeYtDlp:
    async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
        if progress:
            progress(50.0)
        path = Path(dest) / "video.mp4"
        path.write_bytes(b"x" * 1024)
        return path

    async def recommendations(self, video_id, limit=8):
        return []


class JobTests(unittest.IsolatedAsyncioTestCase):
    async def test_job_uploads_and_edits_message(self) -> None:
        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s1",
                url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="Заголовок"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-1", session, height=720, audio=False)

        self.assertEqual(api.uploads, [("video", "tok")])
        # Вложение уходит через send_attachment (с ожиданием обработки в MAX).
        final = next(msg for msg in api.sent if msg.get("attachments"))
        self.assertEqual(final["attachments"][0]["payload"]["token"], "tok")
        self.assertEqual(final["attachments"][0]["type"], "video")
        self.assertIn("Заголовок", final["text"])
        # В готовом файле остаются кнопки другого качества и похожих роликов.
        payloads = [b.get("payload", "") for row in final["keyboard"] for b in row]
        self.assertIn("menu|s1", payloads)
        self.assertIn("rel|s1", payloads)
        self.assertNotIn("▶️ Смотреть", [b["text"] for row in final["keyboard"] for b in row])

    async def test_video_not_ready_falls_back_to_file(self) -> None:
        api = FakeApi(not_ready_kinds=("video",))
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s6", url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="Большой ролик"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-6", session, height=720, audio=False)

        # Видео не дождались — переотправили тот же файл документом (type=file).
        self.assertEqual([kind for kind, _ in api.uploads], ["video", "file"])
        files = [
            msg for msg in api.sent
            if msg.get("attachments") and msg["attachments"][0]["type"] == "file"
        ]
        self.assertEqual(len(files), 1)
        self.assertIn("Большой ролик", files[0]["text"])
        # Для видео ждём укороченный бюджет, для файла — стандартный.
        self.assertEqual(api.ready_delays[0], VIDEO_READY_DELAYS)
        self.assertIsNone(api.ready_delays[1])
        self.assertTrue(
            any(kwargs.get("text") == "✅ Готово" for _, kwargs in api.edited)
        )

    async def test_job_keeps_progress(self) -> None:
        class ProgressYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                if progress:
                    progress(10.0)
                return await super().download(
                    url, dest, height=height, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress, section=section,
                )

        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, ProgressYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(sid="s2", url="https://youtu.be/x", info=MediaInfo(url="https://youtu.be/x", title="T"), created=0.0)
            await bot._run_job({"chat_id": 1}, "mid-2", session, height=1080, audio=False)

        texts = [kwargs["text"] for _, kwargs in api.edited]
        self.assertTrue(any("Скачиваю 1080p" in text for text in texts))

    async def test_oversized_video_goes_as_file(self) -> None:
        """Видео больше лимита не роняет скачивание — уходит обычным файлом."""

        class BigYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                path = await super().download(
                    url, dest, height=height, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress,
                )
                # Раздуваем файл выше лимита, как будто пришёл большой ролик.
                with path.open("ab") as fh:
                    fh.write(b"\0" * (max_bytes + 1))
                return path

        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, BigYtDlp(), Settings(token="t", work_dir=Path(tmp), max_video_mb=1))
            session = Session(sid="s3", url="https://youtu.be/x", info=MediaInfo(url="https://youtu.be/x", title="T"), created=0.0)
            await bot._run_job({"chat_id": 1}, "mid-3", session, height=720, audio=False)

        self.assertEqual([kind for kind, _ in api.uploads], ["file"])
        # Вложение уходит отдельным сообщением, поэтому ищем его в sent.
        final = next(msg for msg in api.sent if msg.get("attachments"))
        self.assertEqual(final["attachments"][0]["type"], "file")

    async def test_failed_job_offers_quality_screen(self) -> None:
        class BrokenYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                raise TooLarge("не влез")

        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, BrokenYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s5", url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="T"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-5", session, height=720, audio=False)

        final = api.edited[-1][1]
        payloads = [b.get("payload", "") for row in final["keyboard"] for b in row]
        self.assertIn("quality|s5", payloads)

    async def test_watch_job_creates_one_progress_and_marks_done(self) -> None:
        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s4", url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="Ролик"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, None, session, height=720, audio=False)

        # Для «Смотреть» создаётся одна плашка «Скачиваю…»; её же id потом
        # правится на «✅ Готово», старых плашек в чате не остаётся.
        progress = [msg for msg in api.sent if "Скачиваю" in msg.get("text", "")]
        self.assertEqual(len(progress), 1)
        done = [kwargs for mid, kwargs in api.edited if kwargs.get("text") == "✅ Готово"]
        self.assertTrue(done)
        self.assertEqual(done[0], {"text": "✅ Готово"})


class FakeProbe:
    def __init__(self, result) -> None:
        self.result = result

    async def probe(self, url):
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class CardFlowTests(unittest.IsolatedAsyncioTestCase):
    def _session(self) -> Session:
        info = MediaInfo(
            url="https://youtu.be/x?t=5",
            title="Ролик",
            uploader="Канал",
            duration=60,
            heights=[720],
            thumbnail="https://i.ytimg.com/vi/x/hqdefault.jpg",
            thumbnail_area=480 * 360,
        )
        return Session(sid="c1", url=info.url, info=info, created=0.0)

    async def test_cover_is_sent_before_card(self) -> None:
        api = FakeApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(None), Settings(token="t", work_dir=Path(tmp)))
            await bot._send_card({"chat_id": 1}, self._session())

        # Обложка, текст и кнопки — одним сообщением.
        self.assertEqual(len(api.sent), 1)
        card = api.sent[0]
        self.assertEqual(card["attachments"], [
            {"type": "image", "payload": {"url": "https://i.ytimg.com/vi/x/maxresdefault.jpg"}},
        ])
        self.assertIn("Ролик", card["text"])
        self.assertTrue(card["keyboard"])

    async def test_cover_falls_back_to_next_url(self) -> None:
        class PickyApi(FakeApi):
            async def send_message(self, **kwargs):
                for item in kwargs.get("attachments") or ():
                    if item["payload"]["url"].endswith("maxresdefault.jpg"):
                        raise MaxApiError(400, {"code": "attachment.not.ready"})
                return await super().send_message(**kwargs)

        api = PickyApi()
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(None), Settings(token="t", work_dir=Path(tmp)))
            await bot._send_card({"chat_id": 1}, self._session())

        self.assertEqual(len(api.sent), 1)
        self.assertEqual(api.sent[0]["attachments"][0]["payload"]["url"], "https://i.ytimg.com/vi/x/hqdefault.jpg")

    async def test_card_sent_without_cover(self) -> None:
        api = FakeApi(reject_images=True)
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(None), Settings(token="t", work_dir=Path(tmp)))
            await bot._send_card({"chat_id": 1}, self._session())

        self.assertEqual(len(api.sent), 1)
        self.assertTrue(api.sent[0]["keyboard"])

    async def test_private_video_fallback(self) -> None:
        api = FakeApi()
        error = SourceUnavailable("Видео приватное: его видит только автор и приглашённые.")
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(error), Settings(token="t", work_dir=Path(tmp)))
            await bot._show_card({"chat_id": 1}, "https://youtu.be/x")

        # Сначала сразу показываем «Загружаю…», потом правим его в ошибку.
        self.assertEqual(len(api.sent), 1)
        self.assertIn("Загружаю", api.sent[0]["text"])
        self.assertEqual(len(api.edited), 1)
        message = api.edited[-1][1]
        self.assertIn("приватное", message["text"])
        # Если yt-dlp не видит видео, оставляем навигацию и поиск, но не кнопку просмотра.
        buttons = [b for row in message["keyboard"] for b in row]
        self.assertNotIn("▶️ Смотреть", [b["text"] for b in buttons])
        self.assertIn("search", [b.get("payload") for b in buttons])
        self.assertEqual(bot._sessions, {})

    async def test_geo_blocked_fallback(self) -> None:
        api = FakeApi()
        error = SourceUnavailable("Видео заблокировано в регионе сервера бота (гео-ограничение).")
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(error), Settings(token="t", work_dir=Path(tmp)))
            await bot._show_card({"user_id": 5}, "https://www.youtube.com/watch?v=x")

        final = api.edited[-1][1]
        self.assertIn("гео-ограничение", final["text"])
        buttons = [b for row in final["keyboard"] for b in row]
        self.assertNotIn("▶️ Смотреть", [b["text"] for b in buttons])
        self.assertIn("search", [b.get("payload") for b in buttons])

    async def test_probe_success_sends_cover_and_card(self) -> None:
        api = FakeApi()
        info = MediaInfo(url="https://youtu.be/x", title="Ролик", heights=[720])
        with tempfile.TemporaryDirectory() as tmp:
            bot = VideoBot(api, FakeProbe(info), Settings(token="t", work_dir=Path(tmp)))
            await bot._show_card({"chat_id": 1}, "https://youtu.be/x")

        self.assertEqual(len(bot._sessions), 1)
        # Сначала плашка «Загружаю…», затем она же превращается в карточку.
        self.assertEqual(len(api.sent), 1)
        self.assertIn("Загружаю", api.sent[0]["text"])
        final = api.edited[-1][1]
        self.assertIn("Ролик", final["text"])
        self.assertTrue(final["keyboard"])
        self.assertTrue(any(
            item.get("type") == "image" for item in final.get("attachments") or []
        ))


class FakeCatalog:
    def __init__(self, trending_items=None, channel_items=None) -> None:
        self.trending_items = trending_items or []
        self.channel_items = channel_items or {}
        self.calls: list[tuple] = []

    async def search(self, query, limit=6, page=1):
        self.calls.append(("search", query, limit, page))
        return []

    async def trending(self, category="all", limit=10, page=1):
        self.calls.append(("trending", category, limit, page))
        return list(self.trending_items)

    async def channel(self, channel, limit=10, page=1):
        self.calls.append(("channel", channel, limit))
        return list(self.channel_items.get(channel, []))

    async def shorts(self, channel, limit=10, page=1):
        return []

    async def comments(self, url, limit=8):
        return []


class FakeSearchYtDlp(FakeYtDlp):
    async def search(self, query, limit=6, page=1):
        return []


def _make_bot(tmp: str, api=None, catalog=None, ytdlp=None) -> VideoBot:
    env = {"DATA_DIR": tmp}
    with patch.dict(os.environ, env, clear=False):
        bot = VideoBot(
            api or FakeApi(),
            ytdlp or FakeSearchYtDlp(),
            Settings(token="t", work_dir=Path(tmp)),
        )
    if catalog is not None:
        bot._catalog = catalog
    return bot


class UiFlowTests(unittest.IsolatedAsyncioTestCase):
    def _session(self, sid: str = "s1") -> Session:
        info = MediaInfo(
            url="https://youtu.be/v1", title="Ролик про котиков",
            uploader="Канал", duration=600, heights=[1080, 720, 480],
            video_id="v1", thumbnail="https://i.ytimg.com/vi/v1/hqdefault.jpg",
        )
        return Session(sid=sid, url=info.url, info=info, created=0.0)

    async def test_feed_buttons_have_titles_and_nav(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            items = [
                MediaInfo(url="https://youtu.be/a", title="Первый ролик", duration=95,
                          uploader="Канал", video_id="a"),
                MediaInfo(url="https://youtu.be/b", title="Второй ролик", duration=70,
                          uploader="Канал", video_id="b"),
            ]
            await bot._send_feed({"user_id": 1}, items, title="<b>Тест</b>")
            message = api.sent[-1]
            keyboard = message["keyboard"]
            # Кнопки роликов — с названием и длительностью, а не просто «1», «2».
            self.assertTrue(keyboard[0][0]["text"].startswith("1 · Первый ролик"))
            self.assertIn("1:35", keyboard[0][0]["text"])
            self.assertTrue(keyboard[1][0]["text"].startswith("2 · Второй ролик"))
            nav = keyboard[-1]
            self.assertEqual([b["text"] for b in nav], ["← Назад", "🏠 Меню"])
            # «Назад» из карточки вернёт в эту же ленту.
            key = keyboard[0][0]["payload"].split("|", 1)[1]
            self.assertTrue(bot._parents[key].startswith("feed|"))
            await bot._send_card({"user_id": 1}, bot._sessions[key])
            card_rows = api.sent[-1]["keyboard"]
            back = [b for row in card_rows for b in row if b.get("text") == "← Назад"][0]
            self.assertEqual(back["payload"], f"goto|{bot._parents[key]}")

    async def test_quality_screen_lists_heights_and_saves_choice(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            session = self._session()
            bot._sessions[session.sid] = session
            await bot._send_quality({"user_id": 5}, session)
            message = api.sent[-1]
            self.assertIn("Выберите качество", message["text"])
            buttons = [b for row in message["keyboard"] for b in row]
            payloads = [b.get("payload", "") for b in buttons]
            self.assertIn("dl|s1|1080", payloads)
            self.assertIn("dl|s1|720", payloads)
            self.assertIn("dl|s1|480", payloads)
            self.assertTrue(any("МБ" in b["text"] for b in buttons))

            spawned: list[object] = []
            bot._spawn = lambda coro: (spawned.append(coro), coro.close())  # type: ignore[method-assign]
            await bot._on_callback({
                "callback": {"payload": "dl|s1|480", "callback_id": "cb1"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(bot._store.quality(5), 480)
            self.assertEqual(len(spawned), 1)

    async def test_settings_screen_changes_quality_and_notify(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            await bot._send_settings({"user_id": 5})
            keyboard = api.sent[-1]["keyboard"]
            payloads = [b.get("payload", "") for row in keyboard for b in row]
            self.assertIn("setquality|720", payloads)
            self.assertIn("notify", payloads)
            self.assertIn("interests", payloads)
            await bot._on_callback({
                "callback": {"payload": "setquality|1080", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(bot._store.quality(5), 1080)
            await bot._on_callback({
                "callback": {"payload": "notify", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertFalse(bot._store.notify(5))
            self.assertTrue(api.edited)

    async def test_duplicate_webhook_update_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            update = {
                "update_type": "message_callback",
                "callback": {"payload": "home", "callback_id": "cb-dup"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            }
            await bot.handle_update(update)
            await bot.handle_update(update)
            self.assertEqual(len(api.sent), 1)

    async def test_find_screen_has_recent_search_buttons(self) -> None:
        from urllib.parse import unquote

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            bot._store.add_event(5, "search", query="коты и собаки")
            await bot._send_find({"user_id": 5})
            payloads = [
                b.get("payload", "")
                for row in api.sent[-1]["keyboard"] for b in row
            ]
            recent = next(p for p in payloads if p.startswith("rq|"))
            self.assertEqual(unquote(recent.split("|", 1)[1]), "коты и собаки")
            await bot._on_callback({
                "callback": {"payload": recent, "callback_id": "cb-rq"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertTrue(any("Ищу" in msg.get("text", "") for msg in api.sent))

    async def test_personal_feed_uses_interests_and_cache(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            catalog = FakeCatalog(
                trending_items=[MediaInfo(url="https://youtu.be/t", title="Популярное",
                                          uploader="Разное", video_id="t")],
                channel_items={"Любимый": [MediaInfo(
                    url="https://youtu.be/n", title="Новое видео", uploader="Любимый",
                    duration=120, video_id="n",
                )]},
            )
            bot = _make_bot(tmp, api, catalog=catalog)
            bot._store.add_event(7, "like", video_id="v0", channel="Любимый", weight=3.0)
            await bot._send_personal({"user_id": 7})
            text = api.sent[-1]["text"]
            self.assertIn("Потому что вам нравится «Любимый»", text)
            self.assertIn("Популярное сейчас", text)
            self.assertTrue(api.sent[-1]["keyboard"][0][0]["text"].startswith("1 · Новое видео"))
            calls = len(catalog.calls)
            await bot._send_personal({"user_id": 7})
            # Второй показ берётся из кэша и не дёргает yt-dlp повторно.
            self.assertEqual(len(catalog.calls), calls)

    async def test_not_interested_asks_and_hides_separately(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            session = self._session()
            bot._sessions[session.sid] = session
            await bot._on_callback({
                "callback": {"payload": "notint|s1", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            # Сначала спрашиваем, что скрыть, и ничего не скрываем заранее.
            choice = api.sent[-1]
            payloads = [b.get("payload", "") for row in choice["keyboard"] for b in row]
            self.assertIn("notintv|s1", payloads)
            self.assertIn("notintc|s1", payloads)
            self.assertFalse(bot._store.is_hidden(5, "video", "v1"))
            self.assertFalse(bot._store.is_hidden(5, "channel", "Канал"))

            await bot._on_callback({
                "callback": {"payload": "notintv|s1", "callback_id": "cb2"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertTrue(bot._store.is_hidden(5, "video", "v1"))
            self.assertFalse(bot._store.is_hidden(5, "channel", "Канал"))
            # Скрытие только ролика не занижает вес канала.
            channel_weights = [
                weight for kind, value, weight, _ts in bot._store.interest_entries(5)
                if kind == "channel" and value == "Канал"
            ]
            self.assertTrue(all(weight >= 0 for weight in channel_weights))

            await bot._on_callback({
                "callback": {"payload": "notintc|s1", "callback_id": "cb3"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertTrue(bot._store.is_hidden(5, "channel", "Канал"))

    async def test_interests_screen_lists_and_removes(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            bot._store.bump_interest(5, "channel", "Любимый", 3.0)
            await bot._send_interests({"user_id": 5})
            message = api.sent[-1]
            self.assertIn("Любимый", message["text"])
            payloads = [b.get("payload", "") for row in message["keyboard"] for b in row]
            self.assertIn("uninterest|channel|Любимый", payloads)
            await bot._on_callback({
                "callback": {"payload": "uninterest|channel|Любимый", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(bot._store.interests(5), [])

    async def test_more_screen_has_hidden_actions(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            await bot._send_more({"user_id": 5}, self._session())
            keyboard = api.sent[-1]["keyboard"]
            payloads = [b.get("payload", "") for row in keyboard for b in row]
            for expected in ("cm|s1", "chan|s1", "cut|s1", "rel|s1", "notint|s1", "menu|s1", "home"):
                self.assertIn(expected, payloads)
            self.assertTrue(any(b.get("type") == "link" for row in keyboard for b in row))

    async def test_more_screen_hides_youtube_only_actions_for_vk(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            info = MediaInfo(
                url="https://vk.com/video-1_2", title="VK ролик",
                source="vk", video_id="video-1_2",
            )
            session = Session(sid="v1", url=info.url, info=info, created=0.0)
            await bot._send_more({"user_id": 5}, session)
            keyboard = api.sent[-1]["keyboard"]
            payloads = [b.get("payload", "") for row in keyboard for b in row]
            for absent in ("cm|v1", "chan|v1", "rel|v1"):
                self.assertNotIn(absent, payloads)
            for present in ("cut|v1", "notint|v1", "menu|v1", "home"):
                self.assertIn(present, payloads)
            await bot._send_comments({"user_id": 5}, session)
            self.assertIn("нет", api.sent[-1]["text"].lower())

    async def test_like_updates_card_and_answers_once(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            session = self._session()
            bot._sessions[session.sid] = session
            await bot._on_callback({
                "callback": {"payload": "like|s1", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertTrue(bot._store.in_liked(5, "v1"))
            notifications = [item for item in api.answered if item.get("notification")]
            self.assertEqual(len(notifications), 1)
            self.assertNotEqual(notifications[0]["notification"], "Принято")
            self.assertEqual(api.edited[-1][0], "m1")
            texts = [
                b.get("text", "")
                for row in api.edited[-1][1]["keyboard"] for b in row
            ]
            self.assertIn("💔 Убрать из избранного", texts)

            # Повторное нажатие снимает лайк и возвращает прежнюю кнопку.
            await bot._on_callback({
                "callback": {"payload": "like|s1", "callback_id": "cb2"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertFalse(bot._store.in_liked(5, "v1"))
            texts = [
                b.get("text", "")
                for row in api.edited[-1][1]["keyboard"] for b in row
            ]
            self.assertIn("❤ В избранное", texts)

    async def test_subscribe_updates_button_and_enables_notifications(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            body = {
                "mid": "m1",
                "text": "📺 Канал",
                "attachments": [{
                    "type": "inline_keyboard",
                    "payload": {"buttons": [[{
                        "type": "callback", "text": "➕ Подписаться",
                        "payload": "sub|UC1|Канал",
                    }]]},
                }],
            }
            await bot._on_callback({
                "callback": {"payload": "sub|UC1|Канал", "callback_id": "cb"},
                "message": {"body": body, "recipient": {"user_id": 5}},
            })
            self.assertTrue(bot._store.is_subscribed(5, "UC1"))
            notifications = [item for item in api.answered if item.get("notification")]
            self.assertEqual(len(notifications), 1)
            self.assertEqual(
                notifications[0]["keyboard"][0][0]["text"], "✅ Вы подписаны",
            )
            # Новый подписчик без записи в settings всё равно получает рассылку.
            self.assertIn((5, "UC1"), [
                (row[0], row[1]) for row in bot._store.channels_to_check()
            ])

    async def test_hidden_screen_lists_and_restores(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            bot._store.hide(5, "video", "v1")
            bot._store.hide(5, "channel", "Канал")
            await bot._send_interests({"user_id": 5})
            payloads = [b.get("payload", "") for row in api.sent[-1]["keyboard"] for b in row]
            self.assertIn("hiddenlist", payloads)
            self.assertNotIn("clearhidden", payloads)

            await bot._on_callback({
                "callback": {"payload": "hiddenlist", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            screen = api.edited[-1][1]
            self.assertIn("Скрытые", screen["text"])
            payloads = [b.get("payload", "") for row in screen["keyboard"] for b in row]
            self.assertIn("unhide|video|v1", payloads)
            self.assertIn("unhide|channel|Канал", payloads)

            await bot._on_callback({
                "callback": {"payload": "unhide|video|v1", "callback_id": "cb2"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertFalse(bot._store.is_hidden(5, "video", "v1"))
            self.assertTrue(bot._store.is_hidden(5, "channel", "Канал"))

    async def test_search_shows_loading_and_replaces_it(self) -> None:
        class SearchYtDlp(FakeYtDlp):
            async def search(self, query, limit=6, page=1):
                return [MediaInfo(
                    url="https://youtu.be/a", title="Котики", uploader="Канал",
                    duration=60, video_id="a",
                )]

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api, ytdlp=SearchYtDlp())
            await bot._search({"user_id": 5}, "котики")
            self.assertEqual(len(api.sent), 1)
            self.assertIn("Ищу", api.sent[0]["text"])
            result = api.edited[-1][1]
            self.assertIn("Результаты", result["text"])
            self.assertIn("Котики", result["text"])

    async def test_duplicate_search_and_watch_are_blocked(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            bot._pending_searches.add((5, "котики"))
            await bot._search({"user_id": 5}, "Котики")
            self.assertIn("Уже ищу", api.sent[-1]["text"])

            session = self._session()
            bot._sessions[session.sid] = session
            spawned: list[object] = []
            bot._spawn = lambda coro: (spawned.append(coro), coro.close())  # type: ignore[method-assign]
            await bot._on_callback({
                "callback": {"payload": "watch|s1", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(len(spawned), 1)
            await bot._on_callback({
                "callback": {"payload": "watch|s1", "callback_id": "cb2"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(len(spawned), 1)
            self.assertIn("Уже скачиваю", api.answered[-1].get("notification", ""))


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        import tempfile

        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.store = Store(Path(self._tmp.name) / "test.db")

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_history_roundtrip_and_clear(self) -> None:
        item = {"video_id": "v1", "title": "Ролик", "channel": "Канал", "url": "u"}
        self.store.add_history(1, item)
        rows = self.store.history(1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].video_id, "v1")
        self.store.clear_history(1)
        self.assertEqual(self.store.history(1), [])

    def test_saved_toggle(self) -> None:
        item = {"video_id": "v2", "title": "X", "channel": "", "url": "u"}
        self.store.add_saved(7, item)
        self.assertTrue(self.store.in_saved(7, "v2"))
        self.store.remove_saved(7, "v2")
        self.assertFalse(self.store.in_saved(7, "v2"))

    def test_liked_list(self) -> None:
        self.store.add_liked(3, {"video_id": "v3", "title": "X", "channel": "C", "url": "u"})
        self.assertEqual(self.store.liked(3)[0].channel, "C")

    def test_settings_and_notify(self) -> None:
        self.assertEqual(self.store.quality(9), 720)
        self.store.set_quality(9, 1080)
        self.store.set_notify(9, False)
        self.assertEqual(self.store.quality(9), 1080)
        self.assertFalse(self.store.notify(9))

    def test_subs_and_channel_check(self) -> None:
        self.store.subscribe(1, "@channel", "Канал")
        # Без записи в settings уведомления считаются включёнными.
        self.assertEqual(
            [(row[0], row[1]) for row in self.store.channels_to_check()],
            [(1, "@channel")],
        )
        self.store.set_notify(1, True)
        self.store.subscribe(2, "@channel2", "Другой")
        self.store.set_notify(2, False)
        to_check = self.store.channels_to_check()
        self.assertEqual([(row[0], row[1]) for row in to_check], [(1, "@channel")])
        self.store.mark_last_video(1, "@channel", "vid9")
        self.assertEqual(self.store.channels_to_check()[0][3], "vid9")
        self.assertEqual(self.store.subscriptions(1), [("@channel", "Канал")])
        self.store.unsubscribe(1, "@channel")
        self.assertEqual(self.store.channels_to_check(), [])
        self.assertEqual(self.store.subscriptions(1), [])

    def test_interests_events_and_hidden(self) -> None:
        self.store.add_event(
            5, "like", video_id="v1", channel="Канал", category="tech", weight=3.0,
        )
        self.assertEqual(self.store.interests(5, "channel")[0][:2], ("channel", "Канал"))
        self.assertEqual(self.store.interests(5, "category")[0][:2], ("category", "tech"))
        self.store.bump_interest(5, "channel", "Канал", -5.0)
        self.assertEqual(self.store.interests(5, "channel"), [])
        self.store.remove_interest(5, "category", "tech")
        self.assertEqual(self.store.interests(5), [])
        self.store.bump_interest(5, "channel", "Другой", 2.0)
        self.store.clear_interests(5)
        self.assertEqual(self.store.interests(5), [])

        self.store.add_event(5, "search", query="котики")
        self.assertEqual(self.store.recent_searches(5), ["котики"])
        self.store.hide(5, "video", "v1")
        self.store.hide(5, "channel", "Канал")
        self.assertTrue(self.store.is_hidden(5, "video", "v1"))
        self.assertEqual(len(self.store.hidden(5)), 2)
        self.store.unhide(5, "video", "v1")
        self.assertFalse(self.store.is_hidden(5, "video", "v1"))
        self.store.clear_hidden(5)
        self.assertEqual(self.store.hidden(5), [])


class CatalogTests(unittest.IsolatedAsyncioTestCase):
    async def test_cache_hits_source_once(self) -> None:
        ytdlp = YtDlp("yt-dlp")
        catalog = Catalog(ytdlp, ttl_seconds=60)
        calls = {"n": 0}

        async def fake_search(query, limit=6, page=1):
            calls["n"] += 1
            return [MediaInfo(url="u", title=f"R{page}", heights=[])]

        with patch.object(ytdlp, "search", side_effect=fake_search):
            first = await catalog.trending("all", limit=5, page=1)
            second = await catalog.trending("all", limit=5, page=1)

        self.assertEqual(calls["n"], 1)
        self.assertEqual([item.title for item in first], [item.title for item in second])

    async def test_failed_trend_returns_empty_and_recovers(self) -> None:
        catalog = Catalog(YtDlp("yt-dlp"), ttl_seconds=60)

        async def fail():
            raise DownloadError("сеть")

        # Тренды с несуществующим источником не должны падать исключением.
        with patch.object(catalog._ytdlp, "search", side_effect=DownloadError("сеть")):
            self.assertEqual(await catalog.trending("all"), [])

    def test_deno_bootstrap_uses_existing_local_binary(self) -> None:
        import os
        import tempfile
        from deno_bootstrap import ensure_deno

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = Path(tmp)
            bin_dir = root / ".deno" / "bin"
            bin_dir.mkdir(parents=True)
            target = bin_dir / ("deno.exe" if os.name == "nt" else "deno")
            target.write_text("", encoding="utf-8")
            # Уже установленный бинарник возвращается без скачивания.
            self.assertEqual(ensure_deno(root), target)

    async def test_recommendations_are_cached(self) -> None:
        ytdlp = YtDlp("yt-dlp")
        catalog = Catalog(ytdlp, ttl_seconds=60)
        calls = {"n": 0}

        async def fake_rec(video_id, limit=8):
            calls["n"] += 1
            return [MediaInfo(url="https://youtu.be/r", title="Похожее", video_id="r")]

        with patch.object(ytdlp, "recommendations", side_effect=fake_rec):
            first = await catalog.recommendations("v1", limit=5)
            second = await catalog.recommendations("v1", limit=5)
        self.assertEqual(calls["n"], 1)
        self.assertEqual([item.video_id for item in first], ["r"])
        self.assertEqual([item.video_id for item in second], ["r"])

    async def test_recommendations_failure_returns_empty(self) -> None:
        catalog = Catalog(YtDlp("yt-dlp"), ttl_seconds=60)
        with patch.object(catalog._ytdlp, "recommendations", side_effect=DownloadError("нет")):
            self.assertEqual(await catalog.recommendations("v1"), [])

    async def test_shorts_feed_uses_hashtag_and_falls_back_to_search(self) -> None:
        ytdlp = YtDlp("yt-dlp")
        catalog = Catalog(ytdlp, ttl_seconds=60)
        calls: dict = {}

        async def fake_list(url, limit=10, *, page=1, extra=None):
            calls["url"] = url
            calls["extra"] = extra
            return [MediaInfo(url="https://youtu.be/s", title="Shorts", source="youtube")]

        with patch.object(ytdlp, "list_url", side_effect=fake_list):
            items = await catalog.shorts("", limit=5)

        self.assertIn("/hashtag/shorts", calls["url"])
        self.assertIsNone(calls["extra"])
        self.assertEqual(items[0].title, "Shorts")

        async def broken_list(*args, **kwargs):
            raise DownloadError("нет ленты")

        async def fallback_search(query, limit=6, page=1):
            self.assertEqual(query, "#shorts")
            return [MediaInfo(url="https://youtu.be/f", title="Fallback", source="youtube")]

        catalog2 = Catalog(ytdlp, ttl_seconds=60)
        with patch.object(ytdlp, "list_url", side_effect=broken_list), \
                patch.object(ytdlp, "search", side_effect=fallback_search):
            items = await catalog2.shorts("", limit=5)
        self.assertEqual([item.title for item in items], ["Fallback"])


class KeepAliveTests(unittest.IsolatedAsyncioTestCase):
    def test_configured_uses_render_url_and_env_switch(self) -> None:
        import keepalive

        with patch.dict(os.environ, {"RENDER_EXTERNAL_URL": "https://youmax.onrender.com/"}, clear=False):
            os.environ.pop("PUBLIC_BASE_URL", None)
            os.environ.pop("KEEPALIVE", None)
            os.environ.pop("KEEPALIVE_INTERVAL", None)
            self.assertEqual(
                keepalive.configured(),
                ("https://youmax.onrender.com/healthz", 600.0),
            )
            os.environ["KEEPALIVE"] = "0"
            self.assertIsNone(keepalive.configured())
            os.environ["KEEPALIVE"] = "1"
            os.environ["KEEPALIVE_INTERVAL"] = "5"
            self.assertEqual(
                keepalive.configured(),
                ("https://youmax.onrender.com/healthz", 60.0),
            )

    async def test_ping_marks_ok_and_counts(self) -> None:
        import keepalive

        class FakeResponse:
            status_code = 200

        class FakeClient:
            def __init__(self) -> None:
                self.urls: list[str] = []

            async def get(self, url: str) -> FakeResponse:
                self.urls.append(url)
                return FakeResponse()

        keepalive._status.update({"pings": 0})
        client = FakeClient()
        ok = await keepalive.ping("https://example.test/healthz", client=client)
        self.assertTrue(ok)
        self.assertEqual(client.urls, ["https://example.test/healthz"])
        self.assertEqual(keepalive._status["pings"], 1)
        self.assertTrue(keepalive._status["ok"])


class RecommendTests(unittest.IsolatedAsyncioTestCase):
    async def test_decay_reduces_old_interest(self) -> None:
        from recommend import _decay

        now = 100 * 86400.0
        fresh = _decay(4.0, now, now)
        old = _decay(4.0, now - 42 * 86400.0, now)
        self.assertAlmostEqual(fresh, 4.0)
        self.assertAlmostEqual(old, 1.0, places=2)

    async def test_collect_personal_limits_one_channel_and_excludes_seen(self) -> None:
        from recommend import collect_personal
        from store import Store

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            store = Store(Path(tmp) / "youmax.db")
            store.add_event(7, "like", video_id="v0", channel="Любимый", weight=3.0)
            channel_items = [
                MediaInfo(url=f"https://youtu.be/c{i}", title=f"Канал {i}",
                          uploader="Любимый", video_id=f"c{i}")
                for i in range(4)
            ]
            filler = [
                MediaInfo(url=f"https://youtu.be/f{i}", title=f"Разное {i}",
                          uploader=f"Автор {i}", video_id=f"f{i}")
                for i in range(6)
            ]
            catalog = FakeCatalog(trending_items=filler, channel_items={"Любимый": channel_items})
            items, _reasons = await collect_personal(
                store, catalog, FakeSearchYtDlp(), 7, limit=5,
            )
            self.assertEqual(len(items), 5)
            self.assertLessEqual(
                sum(1 for item in items if item.uploader == "Любимый"), 2,
            )
            first_ids = {item.video_id for item in items}
            items2, _ = await collect_personal(
                store, catalog, FakeSearchYtDlp(), 7, limit=5, exclude=first_ids,
            )
            self.assertFalse(first_ids & {item.video_id for item in items2})

    async def test_collect_personal_ranks_by_keyword_match(self) -> None:
        from recommend import collect_personal

        class SearchYtDlp(FakeYtDlp):
            async def search(self, query, limit=6, page=1):
                return [
                    MediaInfo(url="https://youtu.be/p", title="Политика и новости",
                              uploader="Новости", video_id="p"),
                    MediaInfo(url="https://youtu.be/k", title="Смешные котики дома",
                              uploader="Питомцы", video_id="k"),
                ]

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            store = Store(Path(tmp) / "youmax.db")
            store.add_event(7, "search", query="животные")
            store.add_history(7, {
                "video_id": "old", "title": "Котики играют", "channel": "Питомцы",
                "url": "https://youtu.be/old",
            })
            store.add_liked(7, {
                "video_id": "old", "title": "Котики играют", "channel": "Питомцы",
                "url": "https://youtu.be/old",
            })
            catalog = FakeCatalog(trending_items=[], channel_items={"Питомцы": []})
            items, _ = await collect_personal(
                store, catalog, SearchYtDlp(), 7, limit=2,
            )
            self.assertEqual(items[0].video_id, "k")

    async def test_collect_similar_skips_hidden_watched_and_current(self) -> None:
        from recommend import collect_similar

        class RecYtDlp(FakeYtDlp):
            async def recommendations(self, video_id, limit=8):
                return [
                    MediaInfo(url="https://youtu.be/v0", title="Текущее", uploader="A", video_id="v0"),
                    MediaInfo(url="https://youtu.be/h", title="Скрытое", uploader="A", video_id="h"),
                    MediaInfo(url="https://youtu.be/w", title="Просмотренное", uploader="A", video_id="w"),
                    MediaInfo(url="https://youtu.be/n1", title="Новое 1", uploader="A", video_id="n1"),
                    MediaInfo(url="https://youtu.be/n2", title="Новое 2", uploader="B", video_id="n2"),
                    MediaInfo(url="https://youtu.be/n3", title="Новое 3", uploader="B", video_id="n3"),
                    MediaInfo(url="https://youtu.be/n4", title="Новое 4", uploader="C", video_id="n4"),
                ]

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            store = Store(Path(tmp) / "youmax.db")
            store.hide(7, "video", "h")
            store.hide(7, "channel", "Скрытый")
            store.add_history(7, {
                "video_id": "w", "title": "Просмотренное", "channel": "A",
                "url": "https://youtu.be/w",
            })
            items = await collect_similar(
                store, FakeCatalog(), RecYtDlp(), 7,
                video_id="v0", title="Текущее", limit=3,
            )
            ids = [item.video_id for item in items]
            self.assertEqual(len(ids), 3)
            for forbidden in ("v0", "h", "w"):
                self.assertNotIn(forbidden, ids)

    async def test_personal_refresh_rotates_items(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            trending = [
                MediaInfo(url=f"https://youtu.be/v{i}", title=f"Ролик {i}",
                          uploader=f"Автор {i}", video_id=f"v{i}")
                for i in range(10)
            ]
            bot = _make_bot(tmp, api, catalog=FakeCatalog(trending_items=trending))
            await bot._send_personal({"user_id": 5})
            first = {item.video_id for item in bot._personal_cache[5][1]}
            self.assertEqual(len(first), 5)
            await bot._on_callback({
                "callback": {"payload": "refreshforyou", "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            pending = list(bot._tasks)
            if pending:
                await asyncio.gather(*pending)
            second = {item.video_id for item in bot._personal_cache[5][1]}
            self.assertEqual(len(second), 5)
            self.assertFalse(first & second)

    async def test_collect_personal_explains_and_skips_hidden(self) -> None:
        from recommend import collect_personal
        from store import Store

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            store = Store(Path(tmp) / "youmax.db")
            store.add_event(7, "like", video_id="v0", channel="Любимый", weight=3.0)
            store.hide(7, "channel", "Скрытый")
            catalog = FakeCatalog(
                trending_items=[
                    MediaInfo(url="https://youtu.be/h", title="Скрытое", uploader="Скрытый", video_id="h"),
                    MediaInfo(url="https://youtu.be/t", title="Популярное", uploader="Разное", video_id="t"),
                ],
                channel_items={
                    "Любимый": [MediaInfo(
                        url="https://youtu.be/n", title="Новое", uploader="Любимый", video_id="n",
                    )],
                    "Скрытый": [MediaInfo(
                        url="https://youtu.be/x", title="Не надо", uploader="Скрытый", video_id="x",
                    )],
                },
            )
            items, reasons = await collect_personal(store, catalog, FakeSearchYtDlp(), 7)
            self.assertEqual([item.video_id for item in items], ["n", "t"])
            self.assertIn("Потому что вам нравится «Любимый»", reasons[0])
            self.assertEqual(reasons[1], "Популярное сейчас")


class UpgradeTests(unittest.IsolatedAsyncioTestCase):
    def test_playlist_urls(self) -> None:
        from ui import playlist_link, playlist_url

        self.assertEqual(
            playlist_url("https://www.youtube.com/playlist?list=PLabc123"),
            "https://www.youtube.com/playlist?list=PLabc123",
        )
        self.assertEqual(
            playlist_url("https://www.youtube.com/watch?v=xyz&list=PLabc123"),
            None,
        )
        self.assertEqual(
            playlist_link("https://www.youtube.com/watch?v=xyz&list=PLabc123"),
            "https://www.youtube.com/playlist?list=PLabc123",
        )
        self.assertIsNone(playlist_url("https://www.youtube.com/watch?v=xyz"))
        self.assertIsNone(playlist_url("https://www.youtube.com/playlist?list=RDxyz"))
        self.assertIsNone(playlist_url("https://vk.com/video-1_2"))

    def test_progress_plate_has_bar_and_queue(self) -> None:
        from ui import download_plate, progress_bar

        self.assertEqual(progress_bar(50), "▰▰▰▰▰▱▱▱▱▱")
        self.assertEqual(progress_bar(0), "▱" * 10)
        self.assertEqual(progress_bar(150), "▰" * 10)
        plate = download_plate("720p", 42.0, elapsed=7.0)
        self.assertIn("42%", plate)
        self.assertIn("7 с", plate)
        self.assertIn("▰", plate)
        self.assertIn("Скачиваю 720p", plate)
        self.assertIn("вы 2-й", download_plate("720p", None, queued=2))
        self.assertIn("попытка 2", download_plate("720p", 10.0, attempt=2))

    def test_store_duration_and_stats(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            store = Store(Path(tmp) / "s.db")
            store.add_history(1, {"video_id": "a", "title": "A", "url": "u", "duration": 120})
            store.add_history(1, {"video_id": "b", "title": "B", "url": "u", "duration": 30})
            store.add_saved(1, {"video_id": "a", "title": "A", "url": "u", "duration": 120})
            store.add_liked(1, {"video_id": "b", "title": "B", "url": "u"})
            store.subscribe(1, "@c", "Канал")
            store.add_event(1, "search", query="коты")
            store.add_event(1, "like", channel="Канал", weight=3.0)
            stats = store.stats(1)
            self.assertEqual(stats["history"], 2)
            self.assertEqual(stats["seconds"], 150)
            self.assertEqual(stats["saved"], 1)
            self.assertEqual(stats["liked"], 1)
            self.assertEqual(stats["subs"], 1)
            self.assertEqual(stats["searches"], 1)
            self.assertEqual(store.top_channels(1), [("Канал", 3.0)])
            self.assertEqual(store.history(1)[0].duration, 30)
            store.close()

    def test_old_database_is_migrated(self) -> None:
        import sqlite3

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            path = Path(tmp) / "old.db"
            db = sqlite3.connect(path)
            db.executescript(
                "CREATE TABLE history (user_id INTEGER NOT NULL, video_id TEXT NOT NULL, "
                "title TEXT NOT NULL, channel TEXT NOT NULL DEFAULT '', url TEXT NOT NULL, "
                "ts REAL NOT NULL, PRIMARY KEY (user_id, ts));"
                "INSERT INTO history VALUES (1, 'v', 'T', '', 'u', 1);"
            )
            db.commit()
            db.close()
            store = Store(path)
            self.assertEqual(store.history(1)[0].duration, 0)
            store.add_history(1, {"video_id": "v2", "title": "T2", "url": "u", "duration": 99})
            self.assertEqual(store.stats(1)["seconds"], 99)
            store.close()

    async def test_playlist_feed_paginates(self) -> None:
        from ui import playlist_url

        class PlaylistCatalog:
            def __init__(self) -> None:
                self.pages: list[int] = []

            async def playlist(self, url, limit=5, page=1):
                self.pages.append(page)
                return [
                    MediaInfo(url=f"https://youtu.be/p{page}", title=f"Ролик {page}",
                              duration=60, video_id=f"p{page}"),
                ]

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            catalog = PlaylistCatalog()
            bot._catalog = catalog  # type: ignore[assignment]
            url = "https://www.youtube.com/playlist?list=PLtest"
            spawned: list[object] = []
            real_spawn = bot._spawn
            bot._spawn = lambda coro: (spawned.append(coro), coro.close())  # type: ignore[method-assign]
            await bot._on_message({
                "body": {"text": url}, "sender": {"user_id": 5},
                "recipient": {"user_id": 5},
            })
            self.assertEqual(len(spawned), 1)
            spawned.clear()
            bot._spawn = real_spawn  # type: ignore[method-assign]
            await bot._send_playlist({"user_id": 5}, url, page=1)
            message = api.sent[-1]
            payloads = [b.get("payload", "") for row in message["keyboard"] for b in row]
            self.assertTrue(any(p.startswith("pl|") and p.endswith("|2") for p in payloads))
            await bot._on_callback({
                "callback": {"payload": next(p for p in payloads if p.endswith("|2")), "callback_id": "cb"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            await asyncio.sleep(0.05)
            self.assertIn(2, catalog.pages)
            self.assertIsNotNone(playlist_url(url))

    async def test_cached_file_is_not_downloaded_twice(self) -> None:
        downloads = {"n": 0}

        class CountingYtDlp(FakeYtDlp):
            async def download(self, url, dest, **kwargs):
                downloads["n"] += 1
                return await super().download(url, dest, **kwargs)

        api = FakeApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = VideoBot(api, CountingYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s-cache", url="https://youtu.be/cache",
                info=MediaInfo(url="https://youtu.be/cache", title="Кэш", video_id="cache"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-1", session, height=720, audio=False)
            await bot._run_job({"chat_id": 1}, "mid-2", session, height=720, audio=False)
            # Другое качество — другой файл, его качаем.
            await bot._run_job({"chat_id": 1}, "mid-3", session, height=480, audio=False)
            self.assertEqual(downloads["n"], 2)
            self.assertEqual(len(api.uploads), 3)
            self.assertTrue(any(
                "уже скачивали" in kwargs.get("text", "")
                for _, kwargs in api.edited
            ))
            # Просроченный кэш не используется и вычищается.
            for item in bot._cache_dir.iterdir():
                os.utime(item, (1, 1))
            self.assertIsNone(bot._cache_lookup(session, 720, False))
            bot._cache_purge()
            self.assertEqual(list(bot._cache_dir.iterdir()), [])

    async def test_stats_screen_shows_numbers(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            bot._store.add_history(5, {"video_id": "v1", "title": "Ролик", "url": "u", "duration": 125})
            bot._store.add_liked(5, {"video_id": "v1", "title": "Ролик", "url": "u"})
            bot._store.add_event(5, "like", channel="Канал", weight=3.0)
            await bot._send_stats({"user_id": 5})
            text = api.sent[-1]["text"]
            self.assertIn("Ваша статистика", text)
            self.assertIn("2:05", text)
            self.assertIn("Канал", text)
            self.assertIn("Понравилось", text)
            payloads = [b.get("payload", "") for row in api.sent[-1]["keyboard"] for b in row]
            self.assertIn("goto|library", payloads)

    async def test_commands_open_sections(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            api = FakeApi()
            bot = _make_bot(tmp, api)
            await bot._on_message({
                "body": {"text": "/stats"}, "sender": {"user_id": 5},
                "recipient": {"user_id": 5},
            })
            await bot._on_message({
                "body": {"text": "/later"}, "sender": {"user_id": 5},
                "recipient": {"user_id": 5},
            })
            await asyncio.sleep(0.05)
            texts = [msg.get("text", "") for msg in api.sent]
            self.assertTrue(any("Ваша статистика" in text for text in texts))
            self.assertTrue(any("Смотреть позже" in text for text in texts))

    async def test_progress_line_stats_and_plate(self) -> None:
        from downloader import DownloadProgress, parse_progress_line
        from ui import download_plate

        stat = parse_progress_line(
            "[download]  42.5% of ~ 123.45MiB at    2.50MiB/s ETA 00:25"
        )
        self.assertIsInstance(stat, DownloadProgress)
        self.assertEqual(stat.percent, 42.5)
        self.assertEqual(stat.total_bytes, int(123.45 * 1024 * 1024))
        self.assertEqual(stat.speed_bps, 2.5 * 1024 * 1024)
        self.assertEqual(stat.eta, 25)
        done = parse_progress_line("[download] 100% of 3.45MiB in 00:02 at 1.50MiB/s")
        self.assertEqual((done.percent, done.eta), (100.0, 0))
        self.assertIsNone(parse_progress_line("[youtube] extracting info"))

        plate = download_plate(
            "720p", 42.0, total_bytes=50 * 1024 * 1024,
            speed_bps=2 * 1024 * 1024, eta=65,
        )
        self.assertIn("50.0 МБ", plate)
        self.assertIn("2.0 МБ/с", plate)
        self.assertIn("осталось 1:05", plate)
        self.assertIn(
            "обрабатываю",
            download_plate("720p", 100.0, stage="postprocess"),
        )

    def test_download_args_audio_and_video(self) -> None:
        ytdlp = YtDlp("yt-dlp", ffmpeg="/usr/bin/ffmpeg")
        video = ytdlp._download_args(
            "https://youtu.be/x", Path("d"), route=None, height=720,
            audio_only=False, section=None, use_cookies=False, player_client=None,
        )
        self.assertIn("--merge-output-format", video)
        self.assertIn("--concurrent-fragments", video)
        self.assertNotIn("--embed-thumbnail", video)
        audio = ytdlp._download_args(
            "https://www.youtube.com/watch?v=x", Path("d"), route=None,
            height=None, audio_only=True, section=None, use_cookies=False,
            player_client=None,
        )
        self.assertIn("--embed-metadata", audio)
        self.assertIn("--embed-thumbnail", audio)
        no_ffmpeg = YtDlp("yt-dlp", ffmpeg="")._download_args(
            "https://www.youtube.com/watch?v=x", Path("d"), route=None,
            height=None, audio_only=True, section=None, use_cookies=False,
            player_client=None,
        )
        self.assertNotIn("--embed-thumbnail", no_ffmpeg)

    async def test_live_stream_is_not_downloaded(self) -> None:
        from downloader import DownloadError

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, FakeApi())
            session = Session(
                sid="live", url="https://youtu.be/live",
                info=MediaInfo(url="https://youtu.be/live", title="Эфир", is_live=True),
                created=0.0,
            )
            with self.assertRaises(DownloadError) as ctx:
                await bot._fetch(
                    session, Path(tmp), {"chat_id": 1}, None, "720p",
                    height=720, audio=False,
                )
            self.assertIn("прямой эфир", ctx.exception.user_message)

    async def test_missing_ytdlp_gives_clear_error(self) -> None:
        from downloader import FinalError

        ytdlp = YtDlp("yt-dlp", ffmpeg="")
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            with patch(
                "downloader.asyncio.create_subprocess_exec",
                side_effect=FileNotFoundError("yt-dlp"),
            ):
                with self.assertRaises(FinalError) as ctx:
                    await ytdlp._download_via(
                        "https://youtu.be/x", Path(tmp), None,
                        height=720, max_bytes=1024, audio_only=False, progress=None,
                    )
            self.assertIn("yt-dlp", ctx.exception.user_message)

    async def test_failed_job_has_retry_button(self) -> None:
        class BrokenYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                raise DownloadError("сеть отвалилась")

        api = FakeApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = VideoBot(api, BrokenYtDlp(), Settings(token="t", work_dir=Path(tmp)))
            session = Session(
                sid="s7", url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="T", video_id="x"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-7", session, height=720, audio=False)
        payloads = [
            b.get("payload", "")
            for row in api.edited[-1][1]["keyboard"] for b in row
        ]
        self.assertIn("retry|s7|720", payloads)


class StabilityUnderLoadTests(unittest.IsolatedAsyncioTestCase):
    async def test_file_bigger_than_cache_limit_is_sent_not_deleted(self) -> None:
        class BigFileYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                path = Path(dest) / "big.mp4"
                path.write_bytes(b"x" * 256)
                return path

        api = FakeApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=BigFileYtDlp())
            bot._cache_max_bytes = 128
            session = Session(
                sid="big", url="https://youtu.be/big",
                info=MediaInfo(url="https://youtu.be/big", title="Большой", video_id="big"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-big", session, height=720, audio=False)
            cached_files = list(bot._cache_dir.glob("*")) if bot._cache_dir.exists() else []
            self.assertEqual(cached_files, [])

        self.assertEqual([kind for kind, _ in api.uploads], ["video"])
        self.assertFalse(any(
            "Что-то пошло не так" in (kwargs.get("text") or "")
            for _, kwargs in api.edited
        ))

    async def test_pinned_cache_file_survives_purge(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, FakeApi())
            bot._cache_dir.mkdir(parents=True, exist_ok=True)
            path = bot._cache_dir / "pinned_720.mp4"
            path.write_bytes(b"x" * 64)
            bot._cache_max_bytes = 1
            bot._cache_pin(path)
            try:
                bot._cache_purge()
                self.assertTrue(path.exists())
            finally:
                bot._cache_unpin(path)
            bot._cache_purge()
            self.assertFalse(path.exists())

    async def test_ten_users_same_video_download_once_and_upload_bounded(self) -> None:
        class SlowCountingYtDlp(FakeYtDlp):
            def __init__(self) -> None:
                self.downloads = 0

            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                self.downloads += 1
                await asyncio.sleep(0.03)
                return await super().download(
                    url, dest, height=height, max_bytes=max_bytes,
                    audio_only=audio_only, progress=progress, section=section,
                )

        class CountingApi(FakeApi):
            def __init__(self) -> None:
                super().__init__()
                self.active_uploads = 0
                self.max_uploads = 0

            async def upload(self, kind, path, mime):
                self.active_uploads += 1
                self.max_uploads = max(self.max_uploads, self.active_uploads)
                await asyncio.sleep(0.02)
                try:
                    return await super().upload(kind, path, mime)
                finally:
                    self.active_uploads -= 1

        api = CountingApi()
        ytdlp = SlowCountingYtDlp()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=ytdlp)
            session = Session(
                sid="same", url="https://youtu.be/same",
                info=MediaInfo(url="https://youtu.be/same", title="Общий", video_id="same"),
                created=0.0,
            )
            await asyncio.gather(*(
                bot._run_job({"chat_id": user}, f"mid-{user}", session, height=720, audio=False)
                for user in range(1, 11)
            ))

        self.assertEqual(ytdlp.downloads, 1)
        self.assertEqual(len(api.uploads), 10)
        self.assertLessEqual(api.max_uploads, 2)
        self.assertEqual(
            sum(1 for msg in api.sent if msg.get("attachments")), 10,
        )
        self.assertFalse(any(
            "Что-то пошло не так" in (kwargs.get("text") or "")
            for _, kwargs in api.edited
        ))

    async def test_audio_too_large_shows_audio_error(self) -> None:
        class AudioTooBigYtDlp(FakeYtDlp):
            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                raise TooLarge(300 * 1024 * 1024, 250 * 1024 * 1024, kind="аудио")

        api = FakeApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=AudioTooBigYtDlp())
            session = Session(
                sid="aud", url="https://youtu.be/aud",
                info=MediaInfo(url="https://youtu.be/aud", title="Аудио", video_id="aud"),
                created=0.0,
            )
            await bot._run_job({"chat_id": 1}, "mid-aud", session, height=None, audio=True)
        final_text = api.edited[-1][1]["text"]
        self.assertIn("Аудио больше", final_text)
        self.assertNotIn("Не удалось скачать видео", final_text)
        self.assertEqual(api.uploads, [])

    async def test_progress_renders_one_plate_under_race(self) -> None:
        class SlowSendApi(FakeApi):
            async def send_message(self, **kwargs):
                await asyncio.sleep(0.02)
                return await super().send_message(**kwargs)

        api = SlowSendApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api)
            reporter = bot._progress_reporter({"chat_id": 1}, None, "720p")
            reporter(50.0)
            reporter(-1.0)
            reporter(-1.0)
            pending = list(bot._tasks)
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        progress_messages = [
            msg for msg in api.sent if "Скачиваю" in (msg.get("text") or "")
        ]
        self.assertEqual(len(progress_messages), 1)
        self.assertGreaterEqual(len(api.edited), 1)

    async def test_catalog_negative_cache_prevents_stampede(self) -> None:
        ytdlp = YtDlp("yt-dlp")
        catalog = Catalog(ytdlp, ttl_seconds=60, fail_ttl_seconds=15)
        calls = {"n": 0}

        async def fail(query, limit=6, page=1):
            calls["n"] += 1
            await asyncio.sleep(0.01)
            raise DownloadError("нет сети")

        with patch.object(ytdlp, "search", side_effect=fail):
            results = await asyncio.gather(*(
                catalog.trending("all", limit=5) for _ in range(10)
            ))
            again = await catalog.trending("all", limit=5)
        self.assertEqual(calls["n"], 1)
        self.assertTrue(all(result == [] for result in [*results, again]))

        # После короткой паузы ошибка не залипла — источник пробуем снова.
        entry = catalog._cache["trend|all|5|1"]
        entry.expires = 0.0

        async def ok(query, limit=6, page=1):
            return [MediaInfo(url="https://youtu.be/ok", title="Снова", video_id="ok")]

        with patch.object(ytdlp, "search", side_effect=ok):
            recovered = await catalog.trending("all", limit=5)
        self.assertEqual([item.title for item in recovered], ["Снова"])

    async def test_ten_users_same_link_probe_once(self) -> None:
        class SlowProbe:
            def __init__(self) -> None:
                self.calls = 0

            async def probe(self, url):
                self.calls += 1
                await asyncio.sleep(0.03)
                return MediaInfo(
                    url=url, title="Общий ролик", video_id="same", heights=[720],
                )

        api = FakeApi()
        probe = SlowProbe()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=probe)
            await asyncio.gather(*(
                bot._show_card({"chat_id": user}, "https://youtu.be/same")
                for user in range(1, 11)
            ))
            sessions = len(bot._sessions)
        self.assertEqual(probe.calls, 1)
        self.assertEqual(sessions, 10)

    async def test_active_jobs_are_bounded(self) -> None:
        api = FakeApi()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api)
            bot._settings = Settings(token="t", work_dir=Path(tmp), max_active_jobs=1)
            bot._active_jobs.add((99, "other", "video"))
            session = Session(
                sid="cap", url="https://youtu.be/cap",
                info=MediaInfo(url="https://youtu.be/cap", title="Предел", video_id="cap"),
                created=0.0,
            )
            launched = bot._launch_job(
                (1, "cap", "video"), {"chat_id": 1}, "mid-cap", session,
                height=720, audio=False,
            )
            self.assertFalse(launched)
            self.assertFalse(bot._tasks)

    async def test_gc_cleans_parents_and_titles_bounded(self) -> None:
        import time
        import bot as bot_module

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, FakeApi())
            now = time.time()
            bot._sessions["old"] = Session(
                sid="old", url="https://youtu.be/x",
                info=MediaInfo(url="https://youtu.be/x", title="Старое"),
                created=now - 10 * 3600,
            )
            bot._parents["old"] = "feed|x"
            bot._gc(now)
            self.assertNotIn("old", bot._sessions)
            self.assertNotIn("old", bot._parents)

            for index in range(bot_module.TITLES_LIMIT + 20):
                bot._remember_title(f"v{index}", f"Название {index}")
            self.assertEqual(len(bot._titles), bot_module.TITLES_LIMIT)
            self.assertIn(f"v{bot_module.TITLES_LIMIT + 19}", bot._titles)
            self.assertNotIn("v0", bot._titles)

    async def test_waiters_do_not_stampede_after_leader_failure(self) -> None:
        class FlakyYtDlp(FakeYtDlp):
            def __init__(self) -> None:
                self.downloads = 0
                self.active = 0
                self.max_active = 0

            async def download(self, url, dest, *, height, max_bytes, audio_only, progress, section=None):
                self.downloads += 1
                self.active += 1
                self.max_active = max(self.max_active, self.active)
                try:
                    await asyncio.sleep(0.02)
                    if self.downloads == 1:
                        raise DownloadError("источник временно недоступен")
                    path = Path(dest) / "video.mp4"
                    path.write_bytes(b"x" * 128)
                    return path
                finally:
                    self.active -= 1

        api = FakeApi()
        ytdlp = FlakyYtDlp()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=ytdlp)
            session = Session(
                sid="flaky", url="https://youtu.be/flaky",
                info=MediaInfo(url="https://youtu.be/flaky", title="Сбой", video_id="flaky"),
                created=0.0,
            )
            await asyncio.gather(*(
                bot._run_job({"chat_id": user}, f"mid-{user}", session, height=720, audio=False)
                for user in range(1, 11)
            ))
            self.assertEqual(bot._inflight, {})
            self.assertEqual(bot._cache_pins, {})
        # Первый лидер упал, но остальные не бросились качать все разом:
        # один новый лидер повторил загрузку и отдал файл остальным.
        self.assertEqual(ytdlp.downloads, 2)
        self.assertEqual(ytdlp.max_active, 1)
        self.assertEqual(sum(1 for msg in api.sent if msg.get("attachments")), 9)
        self.assertFalse(any(
            "Что-то пошло не так" in (kwargs.get("text") or "")
            for _, kwargs in api.edited
        ))

    async def test_probe_failure_releases_all_waiters(self) -> None:
        class FailingProbe:
            def __init__(self) -> None:
                self.calls = 0

            async def probe(self, url):
                self.calls += 1
                await asyncio.sleep(0.02)
                raise DownloadError("источник недоступен")

        api = FakeApi()
        probe = FailingProbe()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=probe)
            await asyncio.wait_for(asyncio.gather(*(
                bot._show_card({"chat_id": user}, "https://youtu.be/same")
                for user in range(1, 11)
            )), timeout=5)
            self.assertEqual(bot._probe_inflight, {})
            self.assertEqual(bot._sessions, {})
            self.assertEqual(len(api.sent), 10)  # плашки «Загружаю…»
            self.assertEqual(len(api.edited), 10)  # все заменены на ошибку
            self.assertTrue(all(
                "источник недоступен" in kwargs.get("text", "")
                for _, kwargs in api.edited
            ))
        self.assertEqual(probe.calls, 1)

    async def test_ten_users_same_search_query_one_ytdlp_call(self) -> None:
        class SlowSearchYtDlp(FakeYtDlp):
            def __init__(self) -> None:
                self.calls = 0

            async def search(self, query, limit=6, page=1):
                self.calls += 1
                await asyncio.sleep(0.03)
                return [MediaInfo(
                    url="https://youtu.be/s1", title=f"Результат: {query}",
                    video_id="s1", uploader="Канал",
                )]

        api = FakeApi()
        ytdlp = SlowSearchYtDlp()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, api, ytdlp=ytdlp)
            await asyncio.gather(*(
                bot._search({"chat_id": user}, "котики")
                for user in range(1, 11)
            ))
            self.assertEqual(bot._pending_searches, set())
        self.assertEqual(ytdlp.calls, 1)
        self.assertEqual(len(api.edited), 10)
        self.assertTrue(all(
            "Результаты" in kwargs.get("text", "")
            for _, kwargs in api.edited
        ))

    async def test_personal_caches_are_bounded(self) -> None:
        import bot as bot_module

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot = _make_bot(tmp, FakeApi())
            limit = bot_module.PERSONAL_USERS_LIMIT
            for user in range(limit + 10):
                bot._personal_cache[user] = (0.0, [], [])
                bot._personal_seen[user] = ["x"]
                bot._personal_turn[user] = user
            bot._trim_personal()
            self.assertEqual(len(bot._personal_cache), limit)
            self.assertEqual(len(bot._personal_seen), limit)
            self.assertEqual(len(bot._personal_turn), limit)
            self.assertNotIn(0, bot._personal_cache)
            self.assertIn(limit + 9, bot._personal_turn)

            # «Обновить» увеличивает номер варианта, а не сбрасывает его в 1.
            bot._personal_turn[5] = 4
            spawned: list[object] = []
            bot._spawn = lambda coro: (spawned.append(coro), coro.close())  # type: ignore[method-assign]
            await bot._on_callback({
                "callback": {"payload": "refreshforyou", "callback_id": "cb-refresh"},
                "message": {"body": {"mid": "m1"}, "recipient": {"user_id": 5}},
            })
            self.assertEqual(bot._personal_turn[5], 5)
            self.assertEqual(len(spawned), 1)

    async def test_cert_fallback_keeps_concurrent_requests_alive(self) -> None:
        calls = 0

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            if calls <= 2:
                await asyncio.sleep(0.01)
                raise httpx.ConnectError("CERTIFICATE_VERIFY_FAILED", request=request)
            return httpx.Response(200, json={"message": {"body": {"mid": "ok"}}})

        client = MaxClient(
            "token", "https://custom.example", timeout=42.0,
            transport=httpx.MockTransport(handler), ready_delays=(0,),
        )
        try:
            first, second = await asyncio.gather(
                client.send_message(chat_id=1, text="1"),
                client.send_message(chat_id=2, text="2"),
            )
            self.assertFalse(client._verify)
            self.assertEqual(len(client._retired_clients), 1)
            self.assertEqual(client._base_url, "https://custom.example")
            self.assertEqual(client._timeout, 42.0)
        finally:
            await client.aclose()
        self.assertEqual(first["body"]["mid"], "ok")
        self.assertEqual(second["body"]["mid"], "ok")


if __name__ == "__main__":
    unittest.main(verbosity=2)
