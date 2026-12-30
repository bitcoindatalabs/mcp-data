#!/usr/bin/env bash
set -euo pipefail
cd /home/sorukumar/dev/github/mcp-data
python3 builder/build_all.py
python3 builder/validate_facts.py
if [ -n "$(git status --porcelain)" ]; then
  git add facts manifest.json
  git commit -m "data: automated daily mcp-data refresh ($(date -u +%Y-%m-%d))"
  git push origin main
fi
# Live production canary check
curl -fsS --max-time 15 https://mcp.bitcoindatalabs.org/health | grep -q "\"status\": \"ok\""
echo "mcp-data publish + live canary OK at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
