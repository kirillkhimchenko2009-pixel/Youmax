#!/usr/bin/env bash
# Точка входа для хостинга: один процесс отдаёт и вебхуки MAX, и мини-апп.
# Render запускает start.sh из корня репозитория (см. render.yaml: startCommand).
set -euo pipefail
cd "$(dirname "$0")/max-video-bot"
# Render передаёт порт в PORT; по умолчанию 8080.
exec python -X utf8 bot.py --webhook
