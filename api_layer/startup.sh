#!/bin/bash

# Azure Web App startup script for DeltaShare API + Queue Worker
#
# Launches two processes:
#   1. Queue worker (python -m dbrx_api.worker) — drains Azure Storage Queue
#   2. Uvicorn API server — handles HTTP requests
#
# If EITHER process exits, the other is killed and the script exits non-zero.
# Azure detects the exit and restarts the container. This prevents the worker
# from dying silently while uvicorn keeps serving health checks.

echo "=========================================="
echo "Starting DeltaShare API + Worker..."
echo "=========================================="

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Add src directory to PYTHONPATH for proper package imports
export PYTHONPATH="${SCRIPT_DIR}/src:${PYTHONPATH}"

# Oryx (Azure) lays out the virtualenv at ./antenv. Only site-packages is added to PYTHONPATH by
# the platform; antenv/bin (ddtrace-run, uvicorn, etc.) is often not on PATH for `bash startup.sh`.
if [ -d "${SCRIPT_DIR}/antenv/bin" ]; then
  export PATH="${SCRIPT_DIR}/antenv/bin:${PATH}"
fi

echo "Working directory: $(pwd)"
echo "PYTHONPATH: $PYTHONPATH"
echo "Python version: $(python --version 2>&1)"

# Check if .env file exists (local development)
if [ -f ".env" ]; then
    echo "Environment: Local (.env file found)"
else
    echo "Environment: Azure Web App (using App Settings)"
fi

echo "=========================================="

# Prefer Oryx venv interpreter so ``python -m`` matches site-packages (same as ``antenv/bin/uvicorn``).
PYTHON_CMD="python"
if [ -x "${SCRIPT_DIR}/antenv/bin/python" ]; then
  PYTHON_CMD="${SCRIPT_DIR}/antenv/bin/python"
fi

# Datadog: same behavior as ``ddtrace-run``, but ``python -m`` works when setuptools omits the
# ``ddtrace-run`` entrypoint under ``antenv/bin`` (package can still be installed).
_ENABLE_DATADOG_APM="$(printf '%s' "${ENABLE_DATADOG_APM:-false}" | tr '[:upper:]' '[:lower:]')"
if [ "$_ENABLE_DATADOG_APM" = "true" ] || [ "$_ENABLE_DATADOG_APM" = "1" ]; then
  DDTRACE_RUN=("$PYTHON_CMD" -m ddtrace.commands.ddtrace_run)
else
  DDTRACE_RUN=()
fi

# Start queue worker in background
"${DDTRACE_RUN[@]}" python -m dbrx_api.worker &
WORKER_PID=$!
echo "Queue worker started (PID $WORKER_PID)"

# Start uvicorn in background
"${DDTRACE_RUN[@]}" uvicorn app:app --host 0.0.0.0 --port 8000 --workers 3 --timeout-keep-alive 12 --log-level info &
UVICORN_PID=$!
echo "Uvicorn started (PID $UVICORN_PID)"

# Wait for EITHER process to exit. If one dies, kill the other and exit non-zero.
# This forces Azure to restart the entire container — no silent worker death.
wait -n $WORKER_PID $UVICORN_PID
EXIT_CODE=$?

echo "=========================================="
echo "One process exited (code=$EXIT_CODE). Killing the other..."
kill $WORKER_PID $UVICORN_PID 2>/dev/null
wait
echo "All processes stopped. Exiting with code $EXIT_CODE."
echo "=========================================="
exit $EXIT_CODE
