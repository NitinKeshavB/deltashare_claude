#!/bin/bash

# Azure Web App startup script for DeltaShare API
# This script is executed by Azure when the web app starts

echo "=========================================="
echo "Starting DeltaShare API..."
echo "=========================================="

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Change to the api_layer directory
cd "$SCRIPT_DIR"

# Add src directory to PYTHONPATH for proper package imports
export PYTHONPATH="${SCRIPT_DIR}/src:${PYTHONPATH}"

echo "PYTHONPATH: $PYTHONPATH"
echo "Working directory: $(pwd)"
echo "Python version: $(python --version 2>&1)"
echo "=========================================="

# Start uvicorn with the application
# app:app refers to app.py file and app variable
exec uvicorn app:app --host 0.0.0.0 --port 8000 --workers 2
