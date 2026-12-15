"""Запуск HTTP-сервера мини-приложения отдельным процессом.

    python miniapp/server.py            # http://127.0.0.1:8080
    python miniapp/server.py --port 9000

Для MAX нужен https: поставьте сервер за обратный прокси (Caddy, nginx)
или туннель, и укажите публичный адрес в настройках бота.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from aiohttp import web  # noqa: E402

from bot import Settings, build_ytdlp, load_dotenv  # noqa: E402
from miniapp.server import build_app  # noqa: E402

log = logging.getLogger("miniapp")


def main() -> None:
    parser = argparse.ArgumentParser(description="Мини-приложение: лента видео")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    load_dotenv(ROOT / ".env")
    logging.basicConfig(
        level="INFO",
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    settings = Settings.from_env()
    app = build_app(build_ytdlp(settings))
    log.info("Мини-приложение: http://%s:%s", args.host, args.port)
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
