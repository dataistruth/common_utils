#!/bin/bash
set -e

PORT=8094

echo "🔴 Stopping existing Airflow processes..."

pkill -f "airflow webserver" || true
pkill -f "airflow scheduler" || true
pkill -f "gunicorn" || true

# Kill port if stuck
lsof -ti:$PORT | xargs kill -9 2>/dev/null || true

sleep 2

echo "🧹 Initializing DB..."
poetry run airflow db init

echo "🚀 Starting Airflow on port $PORT..."

poetry run airflow scheduler > scheduler.log 2>&1 &
poetry run airflow webserver -p $PORT > webserver.log 2>&1 &

sleep 3

echo "✅ Airflow restarted!"
echo "🌐 Web UI: http://localhost:$PORT"
