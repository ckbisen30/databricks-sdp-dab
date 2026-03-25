#!/usr/bin/env bash
# upload_sample_data.sh
# One-time script: uploads orders.csv to the ADLS Gen2 landing zone.
#
# Prerequisites:
#   - Azure CLI installed and logged in (`az login`)
#   - Storage account names set in the variables below
#
# Usage:
#   bash scripts/upload_sample_data.sh [dev|prod]   (default: dev)

set -euo pipefail

TARGET="${1:-dev}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CSV_FILE="$SCRIPT_DIR/../data/orders.csv"

case "$TARGET" in
  dev)
    STORAGE_ACCOUNT="<your-dev-adls>"
    ;;
  prod)
    STORAGE_ACCOUNT="<your-prod-adls>"
    ;;
  *)
    echo "Usage: $0 [dev|prod]"
    exit 1
    ;;
esac

CONTAINER="landing"
BLOB_PATH="orders/orders.csv"

echo "Uploading $CSV_FILE → abfss://$CONTAINER@${STORAGE_ACCOUNT}.dfs.core.windows.net/$BLOB_PATH"

az storage blob upload \
  --account-name "$STORAGE_ACCOUNT" \
  --container-name "$CONTAINER" \
  --name "$BLOB_PATH" \
  --file "$CSV_FILE" \
  --auth-mode login \
  --overwrite

echo "Upload complete."
