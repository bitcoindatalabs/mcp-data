#!/usr/bin/env bash
set -euo pipefail
cd /home/sorukumar/dev/github/mcp-data
PREV_PARQUET_SIG=$(python3 -c "import json; m=json.load(open(\"manifest.json\")); print(\",\".join(f\"{k}:{v['sha256']}\" for k,v in sorted((m.get(\"tables\") or {}).items())))" 2>/dev/null || true)
PREV_TAG=$(python3 -c "import json; print(json.load(open(\"manifest.json\")).get(\"parquet_release_tag\",\"\"))" 2>/dev/null || true)
TODAY_TAG="data-$(date -u +%Y-%m-%d)"

BDL_PARQUET_RELEASE_TAG="$TODAY_TAG" python3 builder/build_all.py
python3 builder/validate_facts.py

NEW_PARQUET_SIG=$(python3 -c "import json; m=json.load(open(\"manifest.json\")); print(\",\".join(f\"{k}:{v['sha256']}\" for k,v in sorted((m.get(\"tables\") or {}).items())))")

if [[ "$NEW_PARQUET_SIG" != "$PREV_PARQUET_SIG" ]] || ! gh release view "$PREV_TAG" --repo bitcoindatalabs/mcp-data >/dev/null 2>&1; then
  echo "Parquet tables changed — publishing immutable GitHub Release $TODAY_TAG..."
  if gh release view "$TODAY_TAG" --repo bitcoindatalabs/mcp-data >/dev/null 2>&1; then
    gh release upload "$TODAY_TAG" --repo bitcoindatalabs/mcp-data --clobber parquets_staging/*.parquet
  else
    gh release create "$TODAY_TAG" \
      --repo bitcoindatalabs/mcp-data \
      --title "Bitcoin Data Labs Parquet Release $TODAY_TAG" \
      --notes "14 allowlisted, PII-scrubbed ZSTD Parquet tables for bitcoindatalabs-mcp local DuckDB SQL." \
      parquets_staging/*.parquet
  fi
else
  # Preserve previous release tag in manifest.json so existing SHA-256 URLs remain immutable & cached
  if [[ -n "$PREV_TAG" && "$PREV_TAG" != "$TODAY_TAG" ]]; then
    BDL_PARQUET_RELEASE_TAG="$PREV_TAG" python3 builder/build_all.py
    python3 builder/validate_facts.py
  fi
fi

if [ -n "$(git status --porcelain)" ]; then
  git add facts manifest.json builder .gitignore
  git commit -m "data: automated daily mcp-data refresh ($(date -u +%Y-%m-%d))"
  git push origin main
fi

# Live production canary check
curl -fsS --max-time 15 https://mcp.bitcoindatalabs.org/health | grep -q "\"status\": \"ok\""
echo "mcp-data publish + live canary OK at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
