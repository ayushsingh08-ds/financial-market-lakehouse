#!/usr/bin/env bash
# ==============================================================================
# FINANCIAL MARKET LAKEHOUSE - LOCAL BOOTSTRAP SCRIPT
# ==============================================================================
# Initializes local workspace configuration, creates storage directories,
# sets shell script permissions, and optionally starts Docker infrastructure.
# ==============================================================================

set -euo pipefail

START_CONTAINERS=false

# Parse command line flags
for arg in "$@"; do
    case $arg in
        --up|--start-containers)
            START_CONTAINERS=true
            shift
            ;;
    esac
done

echo "======================================================================"
echo "[INFO] Bootstrapping Financial Market Lakehouse Repository"
echo "======================================================================"

# 1. Copy .env.example to .env if .env does not exist
if [ ! -f ".env" ]; then
    echo "[INFO] Creating local '.env' file from '.env.example'..."
    cp .env.example .env
else
    echo "[INFO] Local '.env' file already exists."
fi

# 2. Create required local directory structure
echo "[INFO] Creating local lakehouse storage and metadata directories..."
mkdir -p storage/bronze
mkdir -p storage/silver
mkdir -p storage/gold
mkdir -p metadata
mkdir -p airflow/logs

# Ensure .gitkeep files exist in storage folders
touch storage/bronze/.gitkeep
touch storage/silver/.gitkeep
touch storage/gold/.gitkeep

# 3. Set executable permissions on shell scripts
echo "[INFO] Setting executable permissions on shell scripts..."
chmod +x scripts/bootstrap.sh || true
chmod +x infrastructure/minio/bucket_init.sh || true

# 4. Optionally launch Docker containers if --up flag provided
if [ "${START_CONTAINERS}" = true ]; then
    echo "[INFO] Launching local Docker Compose infrastructure..."
    docker compose up -d
fi

echo "======================================================================"
echo "[SUCCESS] Workspace Bootstrap Completed Successfully!"
echo "======================================================================"
echo ""
echo "Next step commands:"
echo "----------------------------------------------------------------------"
echo "  1. Start infrastructure:   make up"
echo "  2. Run historical backfill: make backfill"
echo "  3. Run daily incremental:  make daily"
echo "  4. Run test suite:         make test"
echo "  5. Run linter checks:      make lint"
echo "----------------------------------------------------------------------"
