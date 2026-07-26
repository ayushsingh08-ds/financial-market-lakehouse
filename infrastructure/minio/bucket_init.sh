#!/usr/bin/env bash
# ==============================================================================
# FINANCIAL MARKET LAKEHOUSE - MINIO BUCKET INITIALIZATION SCRIPT
# ==============================================================================
# Idempotent provisioning script for creating object storage buckets.
# ==============================================================================

set -euo pipefail

MINIO_ALIAS="myminio"
MINIO_HOST="${MINIO_ENDPOINT:-http://minio:9000}"
MINIO_USER="${MINIO_ROOT_USER:-minioadmin}"
MINIO_PASS="${MINIO_ROOT_PASSWORD:-minioadmin}"
BUCKET_NAME="${MINIO_BUCKET_NAME:-financial-market-lakehouse}"

echo "======================================================================"
echo "Initializing MinIO Object Storage Setup"
echo "Target Host: ${MINIO_HOST}"
echo "Bucket Name: ${BUCKET_NAME}"
echo "======================================================================"

# 1. Configure mc alias
/usr/bin/mc alias set "${MINIO_ALIAS}" "${MINIO_HOST}" "${MINIO_USER}" "${MINIO_PASS}"

# 2. Idempotently create main lakehouse bucket
echo "Creating main bucket '${BUCKET_NAME}'..."
/usr/bin/mc mb "${MINIO_ALIAS}/${BUCKET_NAME}" --ignore-existing

# 3. Create layer directory prefixes (bronze, silver, gold)
for layer in bronze silver gold; do
    echo "Provisioning layer folder '${layer}/' inside bucket '${BUCKET_NAME}'..."
    /usr/bin/mc cp /dev/null "${MINIO_ALIAS}/${BUCKET_NAME}/${layer}/.gitkeep" > /dev/null 2>&1 || true
done

echo "======================================================================"
echo "MinIO Bucket Initialization Complete!"
echo "======================================================================"
