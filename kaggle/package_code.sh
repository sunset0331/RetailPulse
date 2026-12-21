#!/usr/bin/env bash
# Package the committed code (HEAD) as a private Kaggle dataset for the kernels.
#
#   kaggle/package_code.sh                                   # owner defaults to firefox0331
#   kaggle datasets create  -p dist/retailpulse-src           # first time
#   kaggle datasets version -p dist/retailpulse-src -m "code" # afterwards
#
# Only committed files are packaged; COMMIT records the hash, so every result can be
# traced to the code that produced it.
set -euo pipefail

OWNER="${KAGGLE_OWNER:-firefox0331}"
ROOT="$(git rev-parse --show-toplevel)"
OUTDIR="$ROOT/dist/retailpulse-src"

if [ -n "$(git -C "$ROOT" status --porcelain --untracked-files=no)" ]; then
  echo "warning: uncommitted changes are NOT included; only HEAD is packaged" >&2
fi
mkdir -p "$OUTDIR"
git -C "$ROOT" archive --format=tar.gz -o "$OUTDIR/retailpulse-src.tar.gz" HEAD
git -C "$ROOT" rev-parse HEAD > "$OUTDIR/COMMIT"
cat > "$OUTDIR/dataset-metadata.json" <<META
{
  "title": "retailpulse-src",
  "id": "$OWNER/retailpulse-src",
  "licenses": [{"name": "unknown"}]
}
META
echo "packaged commit $(cut -c1-7 "$OUTDIR/COMMIT") into $OUTDIR"
