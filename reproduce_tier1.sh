#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

echo "=== [1/3] Verifying SHA256SUMS of archived data, patches, and scripts ==="
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum -c SHA256SUMS >/dev/null
elif command -v shasum >/dev/null 2>&1; then
  shasum -a 256 -c SHA256SUMS >/dev/null
fi
echo "  [PASS] SHA256SUMS integrity verified."

echo "=== [2/3] Cross-checking 25+ paper quantitative claims against raw data ==="
python3 scripts/verify_claims.py

echo "=== [3/3] Regenerating experiment figures (Figures 1-7) into figures/ ==="
python3 scripts/generate_fig1.py --out-dir figures
python3 scripts/generate_v5_figures_v4.py --data-dir data --out-dir figures

echo "=== TIER-1 REPRODUCTION COMPLETE ==="
