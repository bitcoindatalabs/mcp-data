"""Orchestrate full publish-time facts build for bitcoindatalabs/mcp-data."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path
from typing import Any

# Allow running as `python3 builder/build_all.py`
sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_core import build_core
from build_eco_research import build_eco_research
from build_lightning import build_lightning
from build_mining_l2 import build_mining_l2
from build_parquets import build_parquets
from common import (
    ATTRIBUTION,
    DEFAULT_BASE_URL,
    FACTS_DIR,
    MCP_DATA_ROOT,
    RAW_FALLBACK_BASE_URL,
    SCHEMA_VERSION,
    now_utc_iso,
    write_json,
)

METRICS_CATALOG = [
    {"id": "core_prs_merged", "domain": "core_dev", "title": "Bitcoin Core merged PRs (monthly, yearly, YTD vs prior year)", "granularities": ["month", "year"]},
    {"id": "core_ttm_p50", "domain": "core_dev", "title": "Bitcoin Core median PR time-to-merge (days)", "granularities": ["month", "year"]},
    {"id": "core_commits", "domain": "core_dev", "title": "Bitcoin Core non-merge authored commits", "granularities": ["month", "year"]},
    {"id": "core_active_reviewers", "domain": "core_dev", "title": "Bitcoin Core monthly active human reviewers & review events", "granularities": ["month"]},
    {"id": "core_open_backlog", "domain": "core_dev", "title": "Bitcoin Core open PR backlog (month-end)", "granularities": ["month"]},
    {"id": "core_bus_factor", "domain": "core_dev", "title": "Bitcoin Core bus factor (min authors for 50% of commits)", "granularities": ["year"]},
    {"id": "core_sponsorship_share", "domain": "core_dev", "title": "Bitcoin Core sponsored vs. independent commit share (%)", "granularities": ["year"]},
    {"id": "core_geography_regions", "domain": "core_dev", "title": "Bitcoin Core contributor geography (aggregates k >= 5 only)", "granularities": ["snapshot"]},
    {"id": "core_knots_divergence", "domain": "core_dev", "title": "Bitcoin Core vs. Bitcoin Knots comparison", "granularities": ["snapshot"]},
    {"id": "core_releases", "domain": "core_dev", "title": "Bitcoin Core releases, vital signs, and tracking issues", "granularities": ["snapshot"]},
    {"id": "ln_network_daily", "domain": "lightning", "title": "Public Lightning Network daily capacity, channels, nodes & 24h/7d deltas", "granularities": ["day"]},
    {"id": "ln_weekly_flows", "domain": "lightning", "title": "Lightning Network weekly net BTC capacity flows & close splits", "granularities": ["week"]},
    {"id": "mining_hhi", "domain": "mining", "title": "Bitcoin mining pool concentration (HHI 0-10000 & top-1/2/3/5 share, 2009-2026)", "granularities": ["month", "year"]},
    {"id": "mining_pool_shares", "domain": "mining", "title": "Monthly top mining pool shares (2020-2026) & rolling 1d/7d/30d/90d windows", "granularities": ["month", "rolling"]},
    {"id": "l2_liquid_reserves", "domain": "l2", "title": "Liquid Network mainchain BTC reserves vs. L-BTC supply & backing ratio", "granularities": ["day", "month"]},
    {"id": "l2_liquid_pegout_delay", "domain": "l2", "title": "Liquid Network peg-out fulfilment delay (median p50 & p95 seconds)", "granularities": ["month"]},
    {"id": "eco_layer_migrations", "domain": "ecosystem", "title": "Bitcoin OSS developer migrations across 14 stack layers", "granularities": ["year"]},
    {"id": "eco_monthly_activity", "domain": "ecosystem", "title": "Monthly active repos across 1,001 Bitcoin OSS repositories", "granularities": ["month"]},
]

LEADERBOARDS_CATALOG = [
    {"id": "core_contributors_commits", "domain": "core_dev", "title": "Top Bitcoin Core contributors by non-merge authored commits (bots excluded)", "periods": ["2026_ytd", "2025", "2024", "all_time"]},
    {"id": "core_contributors_prs", "domain": "core_dev", "title": "Top Bitcoin Core contributors by merged PRs (bots excluded)", "periods": ["2026_ytd", "2025", "2024", "all_time"]},
    {"id": "core_reviewers", "domain": "core_dev", "title": "Top Bitcoin Core human reviewers (bots excluded)", "periods": ["2026_ytd", "2025", "2024", "all_time"]},
    {"id": "core_maintainers", "domain": "core_dev", "title": "Bitcoin Core maintainers (active & all-time) with sponsor attribution", "periods": ["active", "all_time"]},
    {"id": "ln_nodes_plebrank", "domain": "lightning", "title": "Top public Lightning nodes by PlebRank centrality", "periods": ["latest"]},
    {"id": "ln_nodes_capacity", "domain": "lightning", "title": "Top Lightning multi-node entities & individual nodes by public BTC capacity", "periods": ["entities", "nodes"]},
    {"id": "ln_movers_weekly", "domain": "lightning", "title": "Weekly Lightning capacity adders & reducers", "periods": ["adders", "reducers"]},
    {"id": "mining_pools", "domain": "mining", "title": "Bitcoin mining pools by block share (with 95% binomial sampling noise)", "periods": ["1d", "7d", "30d", "90d", "2026_ytd", "2025", "all_time"]},
    {"id": "ecosystem_repos", "domain": "ecosystem", "title": "Top Bitcoin OSS repos by stars, security maturity, or contributors", "periods": ["by_stars", "by_security", "by_contributors"]},
    {"id": "oss_apps", "domain": "ecosystem", "title": "Top Bitcoin & Lightning open-source apps by GitHub release downloads", "periods": ["all_time"]},
    {"id": "developer_sponsors", "domain": "funding", "title": "Top Bitcoin Core developer funding organizations", "periods": ["all_time"]},
    {"id": "eco_developers_top", "domain": "ecosystem", "title": "Top multi-repository Bitcoin ecosystem developers (55K+ tracked)", "periods": ["active_12m", "all_time"]},
]

OUT_OF_SCOPE = [
    "Live or historical BTC/USD spot price, market cap, or trading volume",
    "Bitcoin ETF daily inflows/outflows or corporate treasury balance sheets",
    "Centralized exchange order books, proof-of-reserves, or custodial exchange balances",
    "Private/unannounced Lightning channels or individual Lightning payment routing volumes",
    "Per-person developer home locations, private emails, or non-public identity links",
    "Individual Lightning node software version numbers or vulnerability flags",
]


def main() -> None:
    published_at = now_utc_iso()
    if FACTS_DIR.exists():
        shutil.rmtree(FACTS_DIR)
    FACTS_DIR.mkdir(parents=True, exist_ok=True)

    all_files: list[dict[str, Any]] = []
    freshness: dict[str, str] = {}
    reports_index: dict[str, Any] = {}

    f_core, dt_core, rep_core = build_core(published_at)
    all_files.extend(f_core)
    freshness.update(dt_core)
    reports_index.update(rep_core)

    f_ln, dt_ln, rep_ln = build_lightning(published_at)
    all_files.extend(f_ln)
    freshness.update(dt_ln)
    reports_index.update(rep_ln)

    f_ml2, dt_ml2 = build_mining_l2(published_at)
    all_files.extend(f_ml2)
    freshness.update(dt_ml2)

    f_eco, dt_eco, rep_eco = build_eco_research(published_at)
    all_files.extend(f_eco)
    freshness.update(dt_eco)
    reports_index.update(rep_eco)

    # Reports index
    all_files.append(write_json("facts/reports/index.json", {
        "published_at": published_at,
        "report_types": {
            k: {
                "count": len(v),
                "latest_period": v[0]["period"] if v else None,
                "periods": v,
            }
            for k, v in reports_index.items()
        },
    }))

    # Full catalog
    catalog_doc = {
        "schema_version": SCHEMA_VERSION,
        "published_at": published_at,
        "data_through_by_domain": freshness,
        "attribution": ATTRIBUTION,
        "out_of_scope": OUT_OF_SCOPE,
        "out_of_scope_guidance": (
            "Bitcoin Data Labs does NOT cover topics in out_of_scope. "
            "If asked for BTC price, ETF flows, or exchange balances, explicitly state that Bitcoin Data Labs does not publish those metrics rather than answering from model memory and crediting BDL."
        ),
        "tools": [
            "search_catalog",
            "get_metric",
            "get_leaderboard",
            "get_report",
            "search_discussions",
            "lookup_contributor",
            "lookup_ln_nodes",
            "lookup_mining_pool",
            "lookup_ecosystem_project",
            "get_l2_audit",
            "get_bip_status",
            "lookup_funding",
            "search_research",
        ],
        "metrics": METRICS_CATALOG,
        "leaderboards": LEADERBOARDS_CATALOG,
        "reports": {
            k: {"count": len(v), "latest": v[0]["period"] if v else None}
            for k, v in reports_index.items()
        },
        "research_studies": [
            "ln-client-diversity",
            "ln-upgrade-dynamics",
            "ln-force-close-costs",
            "mempool-policy-adoption",
            "cold-storage-key-rotation",
            "pq-exposure-migration",
            "coldcard-forensics",
        ],
    }
    all_files.append(write_json("facts/catalog.json", catalog_doc))

    # Atomic manifest.json (the single switch read by both Cloudflare Worker & Python uvx!)
    files_map = {
        item["path"]: {"sha256": item["sha256"], "bytes": item["bytes"]}
        for item in sorted(all_files, key=lambda x: x["path"])
    }
    total_bytes = sum(item["bytes"] for item in all_files)
    parquet_release_tag = os.environ.get("BDL_PARQUET_RELEASE_TAG") or f"data-{published_at[:10]}"
    tables_map = build_parquets(parquet_release_tag, freshness)

    manifest_doc = {
        "schema_version": SCHEMA_VERSION,
        "published_at": published_at,
        "base_url": DEFAULT_BASE_URL,
        "fallback_base_url": RAW_FALLBACK_BASE_URL,
        "parquet_release_tag": parquet_release_tag,
        "data_through_by_domain": freshness,
        "file_count": len(files_map),
        "total_bytes": total_bytes,
        "table_count": len(tables_map),
        "tables_total_bytes": sum(t["bytes"] for t in tables_map.values()),
        "attribution": ATTRIBUTION,
        "files": files_map,
        "tables": tables_map,
    }
    write_json("manifest.json", manifest_doc)

    # Summary print
    max_file = max(all_files, key=lambda x: x["bytes"])
    print(f"Built mcp-data v{SCHEMA_VERSION}: {len(files_map)} shards, {total_bytes / (1024 * 1024):.2f} MB total")
    print(f"Largest shard: {max_file['path']} ({max_file['bytes'] / 1024:.1f} KB)")
    print(f"Freshness: {freshness}")


if __name__ == "__main__":
    main()
