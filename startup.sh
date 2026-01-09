#!/bin/bash

# Azure Web App startup script for DeltaShare API
set -e  # Exit on any error

echo "=========================================="
echo "Starting DeltaShare API..."
echo "=========================================="

# Debug: Show current location and contents
echo "Current directory: $(pwd)"
echo "Contents of /home/site/wwwroot:"
ls -la /home/site/wwwroot/ 2>/dev/null || echo "Cannot list wwwroot"

# Navigate to api_layer directory
cd /home/site/wwwroot/api_layer || { echo "ERROR: api_layer directory not found!"; exit 1; }

echo "Changed to: $(pwd)"
echo "Contents of api_layer:"
ls -la

# Add src directory to PYTHONPATH for proper package imports
export PYTHONPATH="$(pwd)/src:${PYTHONPATH}"

echo "PYTHONPATH: $PYTHONPATH"
echo "Python version: $(python --version 2>&1)"

# Verify app.py exists
if [ ! -f "app.py" ]; then
    echo "ERROR: app.py not found in api_layer!"
    exit 1
fi

echo "Found app.py - starting server..."
echo "=========================================="

# Start the application
exec uvicorn app:app --host 0.0.0.0 --port 8000 --workers 2
