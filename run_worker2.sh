#!/bin/bash

# --- Worker 2 Configuration ---
export KAFKA_BOOTSTRAP=""
export TASKS_TOPIC="tasks"
export RESULTS_TOPIC="results"
export HEARTBEATS_TOPIC="heartbeats"
export GROUP_ID="img-workers"
export HEARTBEAT_SEC="5"
export WORKER_ID="worker2"

echo "--- Starting Worker 2 ---"
python3 worker2.py
