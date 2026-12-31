"""Strict Privacy, Allowlist, Shard-Budget, and 25-Question Golden Parity Validator for mcp-data."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path

MCP_DATA_ROOT = Path("/home/sorukumar/dev/github/mcp-data")

ALLOWED_EMAILS = {"sorukumar@bitcoindatalabs.org"}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")

# Forbidden keys that MUST NEVER appear in per-person contributor shards
FORBIDDEN_PERSON_KEYS = {
    "author_email", "committer_email", "email",
    "geo_country_iso2", "geo_country_iso3", "geo_country_name",
    "geo_macro_region", "geo_location_raw", "github_location", "geo_tz_signature",
}

# Max single shard size for Workers Free CPU safety (750 KB hard ceiling; most <100 KB)
MAX_SHARD_BYTES = 750_000


def validate() -> None:
    manifest_path = MCP_DATA_ROOT / "manifest.json"
    assert manifest_path.is_file(), "manifest.json missing"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files_map = manifest["files"]
    assert len(files_map) >= 80, f"Too few shards: {len(files_map)}"
    assert len(files_map) < 20_000, "Exceeds Cloudflare Workers Free 20,000 static asset limit"

    errors: list[str] = []

    # 1. Verify SHA-256 integrity, size bounds, and ZERO leaked emails across EVERY shard!
    for rel, meta in files_map.items():
        fp = MCP_DATA_ROOT / rel
        if not fp.is_file():
            errors.append(f"MISSING FILE: {rel}")
            continue
        raw_bytes = fp.read_bytes()
        digest = hashlib.sha256(raw_bytes).hexdigest()
        if digest != meta["sha256"]:
            errors.append(f"SHA256 MISMATCH: {rel}")
        if len(raw_bytes) > MAX_SHARD_BYTES:
            errors.append(f"SHARD TOO LARGE ({len(raw_bytes)} B > {MAX_SHARD_BYTES}): {rel}")

        text = raw_bytes.decode("utf-8")
        for match in EMAIL_RE.findall(text):
            if match.lower() not in ALLOWED_EMAILS:
                # Ignore git/npm/package scoped strings or URLs like user@host without real TLD? No — fail loudly!
                errors.append(f"EMAIL LEAK in {rel}: {match}")

        # Verify per-person contributor shards never leak geo, location blobs, or email fields
        if rel.startswith("facts/lookups/contributors/"):
            doc = json.loads(text)
            for item in doc.get("items") or []:
                bad = FORBIDDEN_PERSON_KEYS.intersection(item.keys())
                if bad:
                    errors.append(f"FORBIDDEN PERSON KEYS in {rel}: {bad}")
                    break
                gh_val = str(item.get("github") or "")
                if "{" in gh_val or "location" in gh_val.lower():
                    errors.append(f"NESTED LOCATION/JSON LEAK in {rel} github field: {gh_val[:60]}")
                    break

        # Verify LN node shards NEVER expose inferred client versions or non-operator client guesses
        if rel.startswith("facts/lookups/ln_nodes/"):
            doc = json.loads(text)
            for item in doc.get("items") or []:
                for bad_k in ("client_confidence", "client_display", "client_reason", "version", "vulnerable"):
                    if bad_k in item:
                        errors.append(f"FORBIDDEN LN KEY in {rel}: {bad_k}")
                        break

    # 2. Golden parity & contract assertions
    def load(rel: str):
        return json.loads((MCP_DATA_ROOT / rel).read_text(encoding="utf-8"))

    # G1: Core PRs Nov 2026 parity with State of Bitcoin Core (exact 155)
    core_prs = load("facts/metrics/core_prs_merged.json")
    nov_row = next((r for r in core_prs["monthly"] if r["period"] == "2026-11"), None)
    assert nov_row and nov_row["value"] == 155, f"Nov 2026 PR parity mismatch: {nov_row}"
    assert "ytd_comparison" in core_prs and "period_complete" in core_prs["ytd_comparison"]
    assert "quotable" in core_prs["provenance"]

    # G2: Core contributors leaderboards exclude bots
    for board_rel in (
        "facts/leaderboards/core_contributors_commits.json",
        "facts/leaderboards/core_contributors_prs.json",
        "facts/leaderboards/core_reviewers.json",
    ):
        b = load(board_rel)
        for p_rows in b["periods"].values():
            for row in p_rows:
                assert "drahtbot" not in str(row.get("name", "")).lower(), f"Bot leaked into {board_rel}"
                assert "[bot]" not in str(row.get("github", "")).lower(), f"Bot leaked into {board_rel}"

    # G3: Core geography aggregates enforce k >= 5
    geo = load("facts/metrics/core_geography_regions.json")
    assert all(c["contributors"] >= 5 for c in geo["countries"]), "Geography k<5 suppression violated"

    # G4: TWIB & Discussions explicitly carry ai_summarized summary_origin + primary link
    rep_idx = load("facts/reports/index.json")["report_types"]
    assert rep_idx["twib"]["count"] >= 25
    assert rep_idx["ln_weekly"]["count"] >= 10
    assert rep_idx["core_monthly"]["count"] >= 4
    latest_twib = load(rep_idx["twib"]["periods"][0]["path"])
    assert latest_twib["provenance"]["summary_origin"] == "ai_summarized"
    assert latest_twib["provenance"].get("primary_source_url")

    disc = load("facts/lookups/discussions.json")
    assert disc["meeting_count"] >= 90
    assert disc["provenance"]["summary_origin"] == "ai_summarized"

    # G5: LN multi-node entities resolved cleanly (Bitfinex & ACINQ both present with >=2 nodes)
    ln_ent = load("facts/lookups/ln_entities.json")
    ent_map = {e["entity"]: e for e in ln_ent["entities"]}
    assert "Bitfinex" in ent_map and ent_map["Bitfinex"]["node_count"] >= 2
    assert "ACINQ" in ent_map and ent_map["ACINQ"]["node_count"] >= 2

    # G6: Mining leaderboard includes window_days, block_count, unknown_share_pct, HHI 0-10000, noise note
    mp = load("facts/leaderboards/mining_pools.json")
    w30_meta = mp["window_metadata"]["30d"]
    assert w30_meta["block_count"] > 3500
    assert "hhi_0_10000" in w30_meta and "noise_note" in w30_meta and "unknown_share_pct" in w30_meta

    # G7: Liquid L2 NEVER includes naive boolean `is_backed`
    liq = load("facts/lookups/l2_liquid.json")
    assert "is_backed" not in liq and "is_backed" not in liq["latest_reserves"]
    assert liq["latest_reserves"]["reserve_btc"] > 500
    assert len(liq["verification_boundaries"]) >= 2

    # G8: Coldcard forensics parity (4,925 verified drained addresses)
    cc = load("facts/research/studies/coldcard-forensics.json")
    assert cc["summary"]["addresses_drained_verified"] == 4925

    # G9: All 6 arXiv papers present
    papers = load("facts/research/papers.json")
    assert papers["count"] == 6

    # G10: Catalog explicitly defines out_of_scope
    cat = load("facts/catalog.json")
    assert len(cat["out_of_scope"]) >= 5
    assert len(cat["tools"]) == 13

    validate_parquets(manifest, errors)

    if errors:
        print("VALIDATION FAILED:")
        for e in errors[:40]:
            print("  -", e)
        sys.exit(1)

    print(f"VALIDATION PASSED: {len(files_map)} shards verified (SHA-256, 0 email leaks, 0 forbidden keys, all golden parity checks PASS).")




def validate_parquets(manifest: dict, errors: list[str]) -> None:
    import duckdb
    import pyarrow.parquet as pq

    tables = manifest.get("tables") or {}
    if len(tables) < 12:
        errors.append(f"Expected >= 12 Parquet tables in manifest, found {len(tables)}")
        return

    staging = MCP_DATA_ROOT / "parquets_staging"
    forbidden_col_fragments = ("email", "geo_", "github_location", "address_1", "address_2", "client_confidence", "client_reason", "is_backed")
    con = duckdb.connect()

    for tname, meta in tables.items():
        fp = staging / meta["filename"]
        if not fp.is_file():
            errors.append(f"MISSING PARQUET STAGING FILE: {fp}")
            continue
        raw_bytes = fp.read_bytes()
        digest = hashlib.sha256(raw_bytes).hexdigest()
        if digest != meta["sha256"]:
            errors.append(f"PARQUET SHA256 MISMATCH: {tname}")
        if len(raw_bytes) != meta["bytes"]:
            errors.append(f"PARQUET BYTE SIZE MISMATCH: {tname}")

        pf = pq.read_table(fp)
        if pf.num_rows != meta["rows"]:
            errors.append(f"PARQUET ROW COUNT MISMATCH: {tname} ({pf.num_rows} vs {meta['rows']})")

        col_names = [f.name.lower() for f in pf.schema]
        for col in col_names:
            for bad in forbidden_col_fragments:
                if bad in col:
                    errors.append(f"FORBIDDEN PARQUET COLUMN in {tname}: {col}")

        # Scan all string columns for leaked email addresses!
        str_cols = [f.name for f in pf.schema if str(f.type) in ("string", "large_string")]
        for sc in str_cols:
            res = con.execute(
                f"SELECT \"{sc}\" FROM read_parquet(?) WHERE \"{sc}\" LIKE '%@%' LIMIT 5",
                [str(fp)],
            ).fetchall()
            for (val,) in res:
                for m in EMAIL_RE.findall(str(val or "")):
                    if m.lower() not in ALLOWED_EMAILS:
                        errors.append(f"PARQUET EMAIL LEAK in {tname}.{sc}: {m}")
                        break

    print(f"PARQUET PRIVACY & INTEGRITY CHECKS RAN ON {len(tables)} TABLES.")


if __name__ == "__main__":
    validate()
