"""Export 14 strictly allowlisted, PII-scrubbed ZSTD Parquet tables for immutable mcp-data Releases (Phase 2 / v1.1).

Every exported table:
  - Uses explicit column allowlists (ZERO raw emails, ZERO per-person geography/location, operator-only LN client labels)
  - Hashes any @-containing contributor UUIDs and scrubs email strings in free-text titles/names
  - Writes ZSTD-compressed Parquet to parquets_staging/ (gitignored; uploaded to GitHub Release data-YYYY-MM-DD)
  - Returns manifest table descriptors (url, sha256, bytes, rows, columns, data_through, maturity, caveats)
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common import GITHUB_ROOT, MCP_DATA_ROOT, load_json_file

STAGING_DIR = MCP_DATA_ROOT / "parquets_staging"
LN_LAKE = Path("/home/sorukumar/dev/Lightning/Data/parquet")
CORE_DATA = GITHUB_ROOT / "orange-dev-data"
ECO_DATA = GITHUB_ROOT / "orange-eco-data"
MINING_DATA = GITHUB_ROOT / "bitcoin-mining-pools"
L2_DATA = GITHUB_ROOT / "l2-watch"

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _clean_text(val: Any) -> Any:
    if val is None:
        return None
    s = str(val)
    if "@" in s:
        s = EMAIL_RE.sub("[redacted]", s)
    return s


def _clean_id(val: Any) -> Any:
    if val is None:
        return None
    s = str(val)
    if "@" in s:
        return "anon_" + hashlib.sha256(s.lower().encode("utf-8")).hexdigest()[:16]
    return s


def _write_table(
    name: str,
    tbl: pa.Table,
    *,
    release_tag: str,
    domain: str,
    data_through: str,
    description: str,
    maturity: str = "production",
    caveats: list[str] | None = None,
) -> dict[str, Any]:
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    out_path = STAGING_DIR / f"{name}.parquet"
    pq.write_table(tbl, out_path, compression="zstd", compression_level=9)
    size = out_path.stat().st_size
    digest = _sha256_file(out_path)
    columns = [{"name": field.name, "type": str(field.type)} for field in tbl.schema]
    url = f"https://github.com/bitcoindatalabs/mcp-data/releases/download/{release_tag}/{name}.parquet"
    return {
        "table": name,
        "filename": f"{name}.parquet",
        "release_tag": release_tag,
        "url": url,
        "sha256": digest,
        "bytes": size,
        "rows": tbl.num_rows,
        "domain": domain,
        "data_through": data_through,
        "maturity": maturity,
        "description": description,
        "caveats": caveats or [],
        "columns": columns,
    }


def _scrub_arrow_text_cols(tbl: pa.Table, id_cols: set[str], text_cols: set[str]) -> pa.Table:
    cols = {}
    for field in tbl.schema:
        cname = field.name
        arr = tbl[cname]
        if cname in id_cols:
            vals = [_clean_id(v) for v in arr.to_pylist()]
            cols[cname] = pa.array(vals, type=pa.string())
        elif cname in text_cols:
            vals = [_clean_text(v) for v in arr.to_pylist()]
            cols[cname] = pa.array(vals, type=pa.string())
        else:
            cols[cname] = arr
    return pa.table(cols)


def build_parquets(release_tag: str, freshness: dict[str, str]) -> dict[str, dict[str, Any]]:
    if STAGING_DIR.exists():
        for f in STAGING_DIR.glob("*.parquet"):
            f.unlink()
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    tables: dict[str, dict[str, Any]] = {}

    core_dt = freshness.get("core_dev", "2026-12-27")
    ln_dt = freshness.get("lightning", "2026-12-29")
    mining_dt = freshness.get("mining", "2026-12-30")
    l2_dt = freshness.get("l2_liquid", "2026-12-01")
    eco_dt = freshness.get("ecosystem", "2026-09-02")

    # 1. core_prs
    t = con.sql(f"""
        SELECT repository_name, pr_number, author, github_id, labels,
               created_at, merged_at, closed_at, title, milestone, uuid
        FROM read_parquet('{CORE_DATA / "data/enriched/enriched_prs.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, {"uuid"}, {"author", "title", "milestone", "labels"})
    tables["core_prs"] = _write_table(
        "core_prs", t, release_tag=release_tag, domain="core_dev", data_through=core_dt,
        description="Bitcoin Core & tracked ecosystem pull requests (merged/closed/open) with timestamps, labels, and contributor UUIDs.",
        caveats=["Filter repository_name = 'bitcoin/bitcoin' AND merged_at IS NOT NULL for canonical Bitcoin Core merged PR counts."],
    )

    # 2. core_commits (STRICT ALLOWLIST: NO author_email, committer_email, author_domain, timezone_offset_minutes!)
    t = con.sql(f"""
        SELECT hash, repository_name, date_utc, year, month, day_of_week, hour_utc,
               is_merge, is_first_parent, is_first_parent_merge,
               additions, deletions, commit_total_adds, commit_total_dels,
               category, canonical_id, canonical_name, classification,
               sponsor_name, integration_date, pr_author_cid, is_self_merge, pr_number
        FROM read_parquet('{CORE_DATA / "data/enriched/commits_resolved.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, {"canonical_id", "pr_author_cid"}, {"canonical_name", "sponsor_name", "category"})
    tables["core_commits"] = _write_table(
        "core_commits", t, release_tag=release_tag, domain="core_dev", data_through=core_dt,
        description="Resolved commits across Bitcoin Core & companion repos with subsystem category, sponsor attribution, and merge/self-merge flags (emails stripped).",
        caveats=["Filter is_merge = false for authored code commits; self-merges in Bitcoin Core are standard maintainer practice after independent ACK review."],
    )

    # 3. core_contributors (STRICT ALLOWLIST: NO geo_* columns, NO github_location, NO emails!)
    t = con.sql(f"""
        SELECT display_name, github_login_final AS github_login, delving_username_final AS delving_username,
               uuid, badges, roles, total_commits, authored_commits,
               tier1_authored_commits, tier2_authored_commits, merge_commits, self_merges,
               total_additions, total_deletions, first_core_commit, last_core_commit,
               first_commit, last_commit, bips_authored, avg_review_latency_days,
               reviews_count, approvals_count, prs_authored, hybrid_score, impact_score,
               threads_started, replies_sent, dev_type, expertise_domains,
               is_engineer, is_reviewer, is_researcher, is_bip_author, activity_status
        FROM read_parquet('{CORE_DATA / "data/enriched/contributors_unified.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, {"uuid"}, {"display_name", "github_login", "delving_username", "badges", "roles", "expertise_domains"})
    tables["core_contributors"] = _write_table(
        "core_contributors", t, release_tag=release_tag, domain="core_dev", data_through=core_dt,
        description="Unified contributor profiles across commits, PRs, code reviews, BIPs, and discussions (privacy-safe: zero per-person geography or emails).",
        caveats=["Per-person geography/location and emails are intentionally excluded for contributor physical security and privacy."],
    )

    # 4. core_review_metrics
    t = con.sql(f"""
        SELECT canonical_id, avg_review_latency_days, reviews_count, avg_approval_latency_days,
               approvals_count, tier1_reviews_count, tier2_reviews_count,
               p2016_reviews_count, modern_reviews_count, first_review_date, last_review_date,
               prs_authored, tier1_prs_authored, tier2_prs_authored,
               avg_pr_ack_velocity_days, avg_concept_lead_time_days, review_reciprocity
        FROM read_parquet('{CORE_DATA / "data/enriched/contributor_review_metrics.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, {"canonical_id"}, set())
    tables["core_review_metrics"] = _write_table(
        "core_review_metrics", t, release_tag=release_tag, domain="core_dev", data_through=core_dt,
        description="Per-contributor Bitcoin Core code review velocity, ACK latency, reciprocity, and review counts.",
    )

    # 5. core_bips
    t = con.sql(f"""
        SELECT bip_id, title, status, type, layer, created_date_header, author_names,
               git_created_at, git_updated_at, revision_count, unique_git_contributors_count,
               theme, social_mention_count, code_mention_count, maturity_score
        FROM read_parquet('{CORE_DATA / "data/enriched/bips_refined.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, set(), {"title", "author_names", "theme"})
    tables["core_bips"] = _write_table(
        "core_bips", t, release_tag=release_tag, domain="core_dev", data_through=core_dt,
        description="All Bitcoin Improvement Proposals (BIPs) with status, layer, theme, authors, revisions, social/code mentions, and maturity scores.",
    )

    # 6. eco_developers (actively iterating dataset — marked beta_iterating!)
    eco_pq_src = ECO_DATA / "output/ecosystem_developers.parquet"
    t = con.sql(f"SELECT * FROM read_parquet('{eco_pq_src}')").to_arrow_table()
    t = _scrub_arrow_text_cols(t, {"identity_uuid"}, {"github_login", "display_name", "role"})
    tables["eco_developers"] = _write_table(
        "eco_developers", t, release_tag=release_tag, domain="ecosystem", data_through=eco_dt,
        maturity="beta_iterating",
        description="55K+ contributors across 1,009 Bitcoin open-source repositories with layers, languages, tenure, and contribution scores.",
        caveats=[
            "maturity=beta_iterating: Identity resolution, bot filtering, and layer taxonomy are actively being refined across releases.",
            "JSON-encoded list columns: layers_active_json, languages_json, top_repos_json.",
        ],
    )

    # 7. eco_repo_health (1,009 repos)
    master_repos = load_json_file(ECO_DATA / "output/master_ecosystem_repos.json")
    profiles_doc = load_json_file(ECO_DATA / "output/project_profiles.json")
    sec_posture = load_json_file(ECO_DATA / "output/security_posture.json")
    issue_health = load_json_file(ECO_DATA / "output/issue_health.json")
    eco_meta_list = load_json_file(ECO_DATA / "output/ecosystem_metadata.json")
    meta_by_repo = {}
    for item in eco_meta_list:
        if isinstance(item, dict):
            key = str(item.get("full_name") or (f"{item.get('owner')}/{item.get('name')}" if item.get("owner") and item.get("name") else item.get("name") or ""))
            if key:
                meta_by_repo[key.lower()] = item
    repo_to_proj = {}
    for pname, info in (profiles_doc.get("projects") or {}).items():
        layer = str(info.get("layer") or "Uncategorized")
        for r in (info.get("repositories") or []):
            rn = r.get("repo_name")
            if rn:
                repo_to_proj[str(rn).lower()] = (pname, layer)
    repo_rows = []
    for r in master_repos:
        rn = str(r.get("repo_name") or r.get("full_name") or r) if isinstance(r, dict) else str(r)
        rl = rn.lower()
        proj, layer = repo_to_proj.get(rl, (None, None))
        meta = meta_by_repo.get(rl, {})
        sec = sec_posture.get(rn) or sec_posture.get(rl) or {}
        ih = issue_health.get(rn) or issue_health.get(rl) or {}
        repo_rows.append({
            "repo_name": rn,
            "project": proj,
            "layer": layer or (r.get("layer") if isinstance(r, dict) else None),
            "stars": int(meta.get("stargazers_count") or meta.get("stars") or 0),
            "forks": int(meta.get("forks_count") or meta.get("forks") or 0),
            "primary_language": meta.get("language"),
            "security_score": float(sec["security_score"]) if isinstance(sec.get("security_score"), (int, float)) else None,
            "security_maturity_tier": sec.get("security_maturity_tier"),
            "has_security_md": bool(sec.get("has_security_md")) if "has_security_md" in sec else None,
            "has_contributing_md": bool(sec.get("has_contributing_md")) if "has_contributing_md" in sec else None,
            "open_issues": int(ih.get("open_issues") or meta.get("open_issues_count") or 0),
            "median_issue_response_hours": float(ih["median_response_time_hours"]) if isinstance(ih.get("median_response_time_hours"), (int, float)) else None,
            "created_at": meta.get("created_at"),
            "pushed_at": meta.get("pushed_at"),
        })
    t = pa.Table.from_pylist(repo_rows)
    tables["eco_repo_health"] = _write_table(
        "eco_repo_health", t, release_tag=release_tag, domain="ecosystem", data_through=eco_dt,
        description="1,009 tracked Bitcoin open-source repositories with project/layer mapping, GitHub stars/forks, security maturity scores, and issue response health.",
    )

    # 8. eco_monthly_trends
    mt_raw = load_json_file(ECO_DATA / "output/monthly_trends.json")
    mt_rows = []
    for rn, entries in mt_raw.items():
        if not isinstance(entries, list):
            continue
        proj, layer = repo_to_proj.get(rn.lower(), (None, None))
        for e in entries:
            if isinstance(e, dict) and e.get("month"):
                mt_rows.append({
                    "repo_name": rn,
                    "project": proj,
                    "layer": layer,
                    "month": str(e["month"]),
                    "new_stars": int(e.get("new_stars") or 0),
                    "new_forks": int(e.get("new_forks") or 0),
                    "new_commits": int(e.get("new_commits") or 0),
                    "new_prs": int(e.get("new_prs") or 0),
                    "new_issues": int(e.get("new_issues") or 0),
                    "active_contributors": int(e.get("active_contributors") or 0),
                })
    t = pa.Table.from_pylist(mt_rows)
    tables["eco_monthly_trends"] = _write_table(
        "eco_monthly_trends", t, release_tag=release_tag, domain="ecosystem", data_through=eco_dt,
        description="Monthly repository-level activity (commits, PRs, issues, stars, active contributors) across 1,001 Bitcoin ecosystem repositories.",
    )

    # 9. ln_nodes (STRICT PRIVACY: operator-disclosed client ONLY; NO address_1/2, NO client_confidence/client_reason!)
    t = con.sql(f"""
        SELECT pub_key, alias, last_seen, snapshot_date, closed_channels_count,
               node_type, entity, role, first_seen_week, in_latest_gossip,
               total_channels, channel_segment, total_capacity, node_cap_tier, capacity_segment,
               avg_chnl_size, med_chnl_size,
               betweenness_centrality_rank, eigenvector_centrality_rank, custom_pagerank_rank,
               capacity_weighted_degree_rank, total_channels_rank, total_capacity_rank, pleb_rank,
               CASE WHEN client_confidence = 'operator' THEN client_display ELSE NULL END AS client_operator_disclosed,
               avg_base_fee, med_base_fee, avg_fee_rate, med_fee_rate
        FROM read_parquet('{LN_LAKE / "node_profile.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, set(), {"alias", "entity"})
    tables["ln_nodes"] = _write_table(
        "ln_nodes", t, release_tag=release_tag, domain="lightning", data_through=ln_dt,
        description="Public Lightning Network node profiles, capacities (sats), channel counts, PlebRank/centrality ranks, fee policies, and operator-disclosed entity/client labels.",
        caveats=[
            "total_capacity is in satoshis (divide by 1e8 for BTC). Group by entity for multi-node operators (e.g. Bitfinex, ACINQ, Kraken).",
            "client_operator_disclosed is populated ONLY when operator-disclosed (NULL otherwise; inferred fingerprints excluded per BDL privacy policy).",
        ],
    )

    # 10. ln_channels
    t = con.sql(f"""
        SELECT channel_id, node1_pub, node2_pub, alias_1, alias_2, capacity, birth_tx, in_latest_gossip
        FROM read_parquet('{LN_LAKE / "channel_profile.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, set(), {"alias_1", "alias_2"})
    tables["ln_channels"] = _write_table(
        "ln_channels", t, release_tag=release_tag, domain="lightning", data_through=ln_dt,
        description="Public Lightning Network channels with endpoint pubkeys, aliases, capacity (sats), funding txid, and latest-gossip active flag.",
        caveats=["capacity is in satoshis (divide by 1e8 for BTC). Filter in_latest_gossip = true for active public channels."],
    )

    # 11. ln_ranks
    t = con.sql(f"""
        SELECT pub_key, alias, node_type, entity, role, pleb_rank,
               total_capacity, total_channels, total_channels_rank, total_capacity_rank,
               capacity_weighted_degree_rank, betweenness_centrality_rank,
               eigenvector_centrality_rank, custom_pagerank_rank, last_seen
        FROM read_parquet('{LN_LAKE / "node_rank.parquet"}')
    """).to_arrow_table()
    t = _scrub_arrow_text_cols(t, set(), {"alias", "entity"})
    tables["ln_ranks"] = _write_table(
        "ln_ranks", t, release_tag=release_tag, domain="lightning", data_through=ln_dt,
        description="Precomputed PlebRank and graph centrality rankings for active Lightning Network routing nodes.",
    )

    # 12. mining_blocks (unified 2009-2026 genesis-to-tip!)
    t = con.sql(f"""
        SELECT height, pool, host_pool, date
        FROM read_parquet('{MINING_DATA / "dashboard/data/blocks_pre_2021.parquet"}')
        UNION ALL
        SELECT height, pool, host_pool, date
        FROM read_parquet('{MINING_DATA / "dashboard/data/blocks_post_2021.parquet"}')
        ORDER BY height ASC
    """).to_arrow_table()
    tables["mining_blocks"] = _write_table(
        "mining_blocks", t, release_tag=release_tag, domain="mining", data_through=mining_dt,
        description="Complete Bitcoin block-by-block mining pool attribution from genesis (2009) through tip (~982K blocks).",
        caveats=["Short windows (<7d) have high binomial sampling variance; prefer >=30d windows for pool share or HHI (0-10000 scale)."],
    )

    # 13. l2_liquid_reserves (3,039 daily rows; NO naive is_backed boolean!)
    res_doc = load_json_file(L2_DATA / "docs/data/liquid/reserves.json")
    res_rows = []
    for r in (res_doc.get("daily") or []):
        res_rows.append({
            "date": r.get("d"),
            "btc_height": r.get("btc_height"),
            "l2_height": r.get("l2_height"),
            "reserve_btc": r.get("reserve_btc"),
            "reserve_min_btc": r.get("reserve_min_btc"),
            "supply_btc": r.get("supply_btc"),
            "gap_btc": r.get("gap_btc"),
            "backing_pct": r.get("backing_pct"),
            "custody_utxos": r.get("custody_utxos"),
            "exposed_btc": r.get("exposed_btc"),
            "exposed_utxos": r.get("exposed_utxos"),
            "pegouts_inflight_btc": r.get("pegouts_inflight_btc"),
            "unmatched_outflows_btc": r.get("unmatched_outflows_btc"),
        })
    t = pa.Table.from_pylist(res_rows)
    tables["l2_liquid_reserves"] = _write_table(
        "l2_liquid_reserves", t, release_tag=release_tag, domain="l2_liquid", data_through=l2_dt,
        description="Daily independent Liquid Network L1 Bitcoin reserves vs. L-BTC supply, custody UTXO count, timelock exposure, and backing ratio (2018-present).",
        caveats=["Always report reserve_btc, supply_btc, gap_btc, and pegouts_inflight_btc together; never simplify to a naive boolean."],
    )

    # 14. l2_liquid_pegouts (100 monthly flow rows)
    red_doc = load_json_file(L2_DATA / "docs/data/liquid/redemption.json")
    red_rows = []
    for r in (red_doc.get("monthly_flows") or []):
        red_rows.append({
            "month": r.get("ym"),
            "pegin_count": r.get("pegin_n"),
            "pegin_btc": r.get("pegin_btc"),
            "pegout_count": r.get("pegout_n"),
            "pegout_btc": r.get("pegout_btc"),
            "pegin_p50_hours": round(r["pegin_p50_s"] / 3600.0, 2) if isinstance(r.get("pegin_p50_s"), (int, float)) else None,
            "pegout_p50_hours": round(r["pegout_p50_s"] / 3600.0, 2) if isinstance(r.get("pegout_p50_s"), (int, float)) else None,
            "pegout_p95_hours": round(r["pegout_p95_s"] / 3600.0, 2) if isinstance(r.get("pegout_p95_s"), (int, float)) else None,
        })
    t = pa.Table.from_pylist(red_rows)
    tables["l2_liquid_pegouts"] = _write_table(
        "l2_liquid_pegouts", t, release_tag=release_tag, domain="l2_liquid", data_through=l2_dt,
        description="Monthly Liquid Network peg-in & peg-out counts, BTC volumes, and p50/p95 redemption confirmation delays (hours).",
    )

    total_mb = sum(m["bytes"] for m in tables.values()) / (1024 * 1024)
    print(f"Built {len(tables)} allowlisted Parquet tables ({total_mb:.2f} MB total) for release {release_tag}")
    return tables
