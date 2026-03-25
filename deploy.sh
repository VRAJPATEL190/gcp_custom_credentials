#!/usr/bin/env bash
set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration — edit these values directly
# ---------------------------------------------------------------------------
S3_BUCKET="finomics-custom-recommendations-helper"
S3_PREFIX="prod/bronze"
ENTRY_SCRIPT="glue_entry.py"
LIB_DIR="bronze"
ZIP_NAME="bronze_yash.zip"

# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR"' EXIT

echo "==> Packaging ${LIB_DIR}/ into ${ZIP_NAME}..."
cd "$SCRIPT_DIR"
zip -r "$WORK_DIR/$ZIP_NAME" "$LIB_DIR" -x "*__pycache__*" "*.pyc"

echo "==> Uploading to s3://${S3_BUCKET}/${S3_PREFIX}/"
aws s3 cp "$WORK_DIR/$ZIP_NAME" "s3://${S3_BUCKET}/${S3_PREFIX}/${ZIP_NAME}"
aws s3 cp "$SCRIPT_DIR/$ENTRY_SCRIPT" "s3://${S3_BUCKET}/${S3_PREFIX}/${ENTRY_SCRIPT}"

echo "==> Done."
echo "    Script:    s3://${S3_BUCKET}/${S3_PREFIX}/${ENTRY_SCRIPT}"
echo "    Library:   s3://${S3_BUCKET}/${S3_PREFIX}/${ZIP_NAME}"
echo ""
echo "Glue job config:"
echo "    --extra-py-files  s3://${S3_BUCKET}/${S3_PREFIX}/${ZIP_NAME}"
echo "    ScriptLocation    s3://${S3_BUCKET}/${S3_PREFIX}/${ENTRY_SCRIPT}"
