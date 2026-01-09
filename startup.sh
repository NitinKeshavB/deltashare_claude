#!/bin/bash

# Azure Web App startup script for DeltaShare API
# This script is at the repo root and navigates to api_layer/

echo "=========================================="
echo "Starting DeltaShare API..."
echo "=========================================="

# Get the directory where this script is located (repo root)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Navigate to api_layer directory
cd "$SCRIPT_DIR/api_layer" || { echo "Error: api_layer directory not found"; exit 1; }

# Add src directory to PYTHONPATH for proper package imports
export PYTHONPATH="$(pwd)/src:${PYTHONPATH}"

echo "Working directory: $(pwd)"
echo "PYTHONPATH: $PYTHONPATH"
echo "Python version: $(python --version 2>&1)"

# Check environment
if [ -n "$WEBSITE_INSTANCE_ID" ]; then
    echo "Environment: Azure Web App"
else
    echo "Environment: Local"
fi

echo "=========================================="

# Start the application
uvicorn app:app --host 0.0.0.0 --port 8000 --workers 2
