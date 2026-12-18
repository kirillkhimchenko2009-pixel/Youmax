#!/usr/bin/env bash
# Точка входа для хостинга: один процесс отдаёт и вебхуки MAX, и мини-апп.
# Render запускает start.sh из корня репозитория (см. render.yaml).
set -euo pipefail
cd "$(dirname "$0")"
# Deno нужен yt-dlp-ejs для выполнения YouTube JS challenge. Если сборка
# Render не выполнила buildCommand из render.yaml, ставим его при старте.
if ! command -v deno >/dev/null 2>&1 && [ ! -x "$PWD/.deno/bin/deno" ]; then
    python -X utf8 deno_bootstrap.py || echo "ВНИМАНИЕ: Deno не установлен — часть форматов YouTube может быть недоступна" >&2
fi
export PATH="$PWD/.deno/bin:$HOME/.deno/bin:$PATH"
# Render передаёт порт в PORT; по умолчанию 8080.
exec python -X utf8 bot.py --webhook
