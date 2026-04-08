#!/bin/bash

echo "🔴 Stopping existing Airflow processes..."

# Kill existing Airflow processes
pkill -f "airflow api-server"
pkill -f "airflow scheduler"
pkill -f "airflow dag-processor"

# Extra safety (optional)
pkill -f "poetry run airflow"

echo "⏳ Waiting for cleanup..."
sleep 3

# Define logs directory
LOGS_DIR="./airflow_logs"

# Create logs directory if it does not exist
if [ ! -d "$LOGS_DIR" ]; then
  echo "📂 Creating logs directory: $LOGS_DIR"
  mkdir -p "$LOGS_DIR"
fi

echo "🟢 Starting Airflow services..."

# Start API Server
echo "Starting API Server..."
nohup poetry run airflow api-server > "$LOGS_DIR/api-server.log" 2>&1 &

# Start Scheduler
echo "Starting Scheduler..."
nohup poetry run airflow scheduler > "$LOGS_DIR/scheduler.log" 2>&1 &

# Start DAG Processor
echo "Starting DAG Processor..."
nohup poetry run airflow dag-processor > "$LOGS_DIR/dag-processor.log" 2>&1 &

sleep 2

echo "✅ Airflow services started!"
echo "📂 Logs available in: $LOGS_DIR"
echo "👉 To monitor logs:"
echo "   tail -f $LOGS_DIR/api-server.log"
echo "   tail -f $LOGS_DIR/scheduler.log"
echo "   tail -f $LOGS_DIR/dag-processor.log"