"""Build Mining Pools (2009-2026) and Layer 2 Watch (Liquid reserve audit) metrics, leaderboards, and lookups."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

import duckdb

from common import (
    GITHUB_ROOT,
    load_json_file,
    make_provenance,
    scrub_text,
    write_json,
)

MINING_DATA = GITHUB_ROOT / "mining-pools-data"
L2_DATA = GITHUB_ROOT / "l2-data"


def _binomial_95_noise_pp(share_pct: float, n_blocks: int) -> float | None:
    """Approximate 95% binomial sampling noise (± percentage points) around a pool share."""
    if n_blocks <= 0:
        return None
    p = max(0.0, min(1.0, share_pct / 100.0))
    return round(1.96 * math.sqrt(p * (1.0 - p) / n_blocks) * 100.0, 2)


def _summarize_block_window(rows: list[tuple[str, int]], slug_to_name: dict[str, str], window_label: str, window_days: float | None) -> dict[str, Any]:
    total = sum(int(c) for _, c in rows)
    if total == 0:
        return {"window": window_label, "block_count": 0, "pools": [], "hhi_0_10000": None}
    unknown_blocks = sum(int(c) for slug, c in rows if str(slug or "").lower() in ("unknown", "", "none"))
    unknown_pct = round(unknown_blocks * 100.0 / total, 2)
    pools_out = []
    hhi = 0.0
    for idx, (slug, cnt) in enumerate(rows):
        share_pct = cnt * 100.0 / total
        if str(slug or "").lower() not in ("unknown", "", "none"):
            hhi += share_pct * share_pct
        pools_out.append({
            "rank": idx + 1,
            "pool_slug": slug or "unknown",
            "pool_name": slug_to_name.get(str(slug), slug or "Unknown"),
            "blocks": int(cnt),
            "share_pct": round(share_pct, 2),
            "noise_95_pp": _binomial_95_noise_pp(share_pct, total),
        })
    known_pools = [p for p in pools_out if p["pool_slug"].lower() != "unknown"]
    top1 = round(known_pools[0]["share_pct"], 2) if known_pools else 0.0
    top2 = round(sum(p["share_pct"] for p in known_pools[:2]), 2)
    top3 = round(sum(p["share_pct"] for p in known_pools[:3]), 2)
    top5 = round(sum(p["share_pct"] for p in known_pools[:5]), 2)
    return {
        "window": window_label,
        "window_days": window_days,
        "block_count": total,
        "unknown_blocks": unknown_blocks,
        "unknown_share_pct": unknown_pct,
        "hhi_0_10000": round(hhi, 1),
        "hhi_scale": "0-10000 (DOJ/FTC scale; <1500 unconcentrated, 1500-2500 moderate, >2500 high; computed over attributed pools)",
        "top1_share_pct": top1,
        "top2_share_pct": top2,
        "top3_share_pct": top3,
        "top5_share_pct": top5,
        "noise_note": f"Over {total:,} blocks, a true 50% share has 95% Poisson/binomial variance of ±{_binomial_95_noise_pp(50.0, total)} percentage points.",
        "pools": pools_out[:30],
    }


def build_mining_l2(published_at: str) -> tuple[list[dict[str, Any]], dict[str, str]]:
    manifest_files: list[dict[str, Any]] = []
    con = duckdb.connect()

    # ── 1. MINING POOLS ──
    slug_to_name = load_json_file(MINING_DATA / "registry/lookup_slug_to_name.json")
    pool_facts = load_json_file(MINING_DATA / "metrics/pool_facts.json")
    pool_metrics = load_json_file(MINING_DATA / "metrics/pool_metrics.json")
    pool_growth = load_json_file(MINING_DATA / "metrics/pool_growth.json")
    pool_profiles_doc = load_json_file(MINING_DATA / "registry/pool_profiles.json")
    unknown_clusters = load_json_file(MINING_DATA / "status/unknown_clusters.json")

    blocks_glob = str(MINING_DATA / "attribution/blocks_*.parquet")
    max_ts, max_height = con.execute(
        f"SELECT MAX(time), MAX(height) FROM read_parquet('{blocks_glob}')"
    ).fetchone()
    mining_through = datetime.fromtimestamp(int(max_ts), tz=timezone.utc).strftime("%Y-%m-%d")

    # Rolling windows: 1d, 7d, 30d, 90d, 2026_ytd, 2025, all_time
    window_summaries: dict[str, dict[str, Any]] = {}
    for wkey, wdays, sql_where in [
        ("1d", 1, f"time >= {int(max_ts) - 86400}"),
        ("7d", 7, f"time >= {int(max_ts) - 7 * 86400}"),
        ("30d", 30, f"time >= {int(max_ts) - 30 * 86400}"),
        ("90d", 90, f"time >= {int(max_ts) - 90 * 86400}"),
        ("2026_ytd", None, "strftime(to_timestamp(time), '%Y') = '2026'"),
        ("2025", 365, "strftime(to_timestamp(time), '%Y') = '2025'"),
        ("all_time", None, "1=1"),
    ]:
        rows = con.execute(
            f"""
            SELECT COALESCE(NULLIF(pool, ''), 'unknown') AS p, COUNT(*) AS cnt
            FROM read_parquet('{blocks_glob}')
            WHERE {sql_where}
            GROUP BY 1
            ORDER BY cnt DESC
            """
        ).fetchall()
        window_summaries[wkey] = _summarize_block_window(rows, slug_to_name, wkey, wdays)

    w30 = window_summaries["30d"]
    top2_names = " + ".join(p["pool_name"] for p in w30["pools"][:2] if p["pool_slug"] != "unknown")
    manifest_files.append(write_json("facts/leaderboards/mining_pools.json", {
        "board": "mining_pools",
        "title": "Bitcoin Mining Pool Block Share & Concentration Leaderboard",
        "default_period": "30d",
        "available_periods": list(window_summaries.keys()),
        "tip_height": int(max_height),
        "window_metadata": {
            k: {mk: mv for mk, mv in v.items() if mk != "pools"}
            for k, v in window_summaries.items()
        },
        "periods": {k: v["pools"] for k, v in window_summaries.items()},
        "provenance": make_provenance(
            data_through=mining_through,
            definition="Block attribution from genesis through latest tip height (coinbase tags + payout scripts). HHI uses the 0-10,000 scale over attributed pools; always check window_days, block_count, unknown_share_pct, and 95% sampling noise before quoting short windows.",
            dashboard_url="https://bitcoindatalabs.org/bitcoin-mining-pools/",
            fact_rel_path="facts/leaderboards/mining_pools.json",
            quotable=f"Over the 30 days through {mining_through} ({w30['block_count']:,} blocks), the top 2 pools ({top2_names}) mined {w30['top2_share_pct']}% of blocks and top 3 mined {w30['top3_share_pct']}% (HHI: {w30['hhi_0_10000']}/10,000; unknown: {w30['unknown_share_pct']}%). Source: Bitcoin Data Labs (bitcoindatalabs.org).",
            caveats=["Short windows (1d/7d) have high Poisson block-finding variance (±8pp at 1d, ±3pp at 7d for a 50% share); use 30d or 90d for structural concentration claims."],
            published_at=published_at,
        ),
    }))

    # Yearly 2009-2026 & Monthly 2020-2026 HHI and Top-N Concentration Metric
    yearly_hhi = []
    yr_rows = con.execute(
        f"""
        SELECT strftime(to_timestamp(time), '%Y') AS yr,
               COALESCE(NULLIF(pool, ''), 'unknown') AS p,
               COUNT(*) AS cnt
        FROM read_parquet('{blocks_glob}')
        GROUP BY 1, 2
        ORDER BY 1 ASC, cnt DESC
        """
    ).fetchall()
    by_yr: dict[str, list[tuple[str, int]]] = {}
    for yr, p, cnt in yr_rows:
        by_yr.setdefault(yr, []).append((p, int(cnt)))
    for yr in sorted(by_yr.keys()):
        s = _summarize_block_window(by_yr[yr], slug_to_name, yr, None)
        yearly_hhi.append({
            "period": yr,
            "value": s["hhi_0_10000"],
            "block_count": s["block_count"],
            "top1_share_pct": s["top1_share_pct"],
            "top2_share_pct": s["top2_share_pct"],
            "top3_share_pct": s["top3_share_pct"],
            "top5_share_pct": s["top5_share_pct"],
            "unknown_share_pct": s["unknown_share_pct"],
            "leader": s["pools"][0]["pool_name"] if s["pools"] else None,
        })

    monthly_hhi = []
    mo_rows = con.execute(
        f"""
        SELECT strftime(to_timestamp(time), '%Y-%m') AS ym,
               COALESCE(NULLIF(pool, ''), 'unknown') AS p,
               COUNT(*) AS cnt
        FROM read_parquet('{blocks_glob}')
        WHERE time >= 1577836800
        GROUP BY 1, 2
        ORDER BY 1 ASC, cnt DESC
        """
    ).fetchall()
    by_mo: dict[str, list[tuple[str, int]]] = {}
    for ym, p, cnt in mo_rows:
        by_mo.setdefault(ym, []).append((p, int(cnt)))
    monthly_top_pools = []
    for ym in sorted(by_mo.keys()):
        s = _summarize_block_window(by_mo[ym], slug_to_name, ym, 30)
        monthly_hhi.append({
            "period": ym,
            "value": s["hhi_0_10000"],
            "block_count": s["block_count"],
            "top1_share_pct": s["top1_share_pct"],
            "top2_share_pct": s["top2_share_pct"],
            "top3_share_pct": s["top3_share_pct"],
            "unknown_share_pct": s["unknown_share_pct"],
        })
        monthly_top_pools.append({
            "period": ym,
            "block_count": s["block_count"],
            "unknown_share_pct": s["unknown_share_pct"],
            "top_pools": [
                {"pool": p["pool_name"], "share_pct": p["share_pct"], "blocks": p["blocks"]}
                for p in s["pools"][:8]
            ],
        })

    manifest_files.append(write_json("facts/metrics/mining_hhi.json", {
        "metric_id": "mining_hhi",
        "title": "Bitcoin Mining Pool Concentration (HHI 0-10,000 Scale & Top-N Share)",
        "unit": "HHI (0-10000)",
        "tip_height": int(max_height),
        "latest_30d": {k: v for k, v in w30.items() if k != "pools"},
        "latest": monthly_hhi[-1] if monthly_hhi else None,
        "monthly": monthly_hhi,
        "yearly": yearly_hhi,
        "provenance": make_provenance(
            data_through=mining_through,
            definition="Herfindahl-Hirschman Index (0-10,000 scale) and Top-1/2/3/5 market shares over attributed Bitcoin mining pools, 2009-2026.",
            dashboard_url="https://bitcoindatalabs.org/bitcoin-mining-pools/",
            fact_rel_path="facts/metrics/mining_hhi.json",
            published_at=published_at,
        ),
    }))

    manifest_files.append(write_json("facts/metrics/mining_pool_shares.json", {
        "metric_id": "mining_pool_shares",
        "title": "Bitcoin Mining Pool Monthly Market Shares (2020-2026) & Rolling Windows",
        "unit": "percent",
        "tip_height": int(max_height),
        "rolling_windows": {k: window_summaries[k] for k in ("1d", "7d", "30d", "90d")},
        "monthly": monthly_top_pools,
        "provenance": make_provenance(
            data_through=mining_through,
            definition="Monthly top-8 mining pool block shares since 2020 plus rolling 1d/7d/30d/90d windows with 95% binomial sampling noise.",
            dashboard_url="https://bitcoindatalabs.org/bitcoin-mining-pools/",
            fact_rel_path="facts/metrics/mining_pool_shares.json",
            published_at=published_at,
        ),
    }))

    # Mining Pool Profiles Lookup
    profiles_map = pool_profiles_doc.get("pools") or {}
    facts_pools = pool_facts.get("pools") or {}
    all_slugs = sorted(set(list(profiles_map.keys()) + list(facts_pools.keys()) + list(slug_to_name.keys())))
    # Compute all-time block counts per pool_slug
    at_counts = {
        str(slug): {"blocks_all_time": int(cnt), "first_height": int(fh), "last_height": int(lh)}
        for slug, cnt, fh, lh in con.execute(
            f"SELECT COALESCE(NULLIF(pool,''),'unknown'), COUNT(*), MIN(height), MAX(height) FROM read_parquet('{blocks_glob}') GROUP BY 1"
        ).fetchall()
    }
    w30_map = {p["pool_slug"]: p for p in w30["pools"]}
    pools_lookup = []
    for slug in all_slugs:
        if not slug or slug == "unknown":
            continue
        prof = profiles_map.get(slug) if isinstance(profiles_map, dict) else {}
        prof = prof if isinstance(prof, dict) else {}
        name = prof.get("name") or slug_to_name.get(slug) or slug
        fct = facts_pools.get(slug) or facts_pools.get(name) or {}
        fct = fct if isinstance(fct, dict) else {}
        met = pool_metrics.get(name) or pool_metrics.get(slug) or {}
        met = met if isinstance(met, dict) else {}
        at = at_counts.get(slug) or {}
        cur30 = w30_map.get(slug)
        if not at and not prof and not fct:
            continue
        pools_lookup.append({
            "slug": slug,
            "name": name,
            "status": prof.get("status") or fct.get("status"),
            "country": prof.get("country") or prof.get("jurisdiction"),
            "payout_method": prof.get("payout_method"),
            "website": prof.get("website") or prof.get("link"),
            "summary": scrub_text(prof.get("summary") or prof.get("description"), 260),
            "blocks_all_time": at.get("blocks_all_time", 0),
            "first_height": at.get("first_height"),
            "last_height": at.get("last_height"),
            "share_30d_pct": cur30["share_pct"] if cur30 else 0.0,
            "blocks_30d": cur30["blocks"] if cur30 else 0,
            "facts": {k: v for k, v in list(fct.items())[:10]} if fct else None,
        })
    pools_lookup.sort(key=lambda x: (-x["blocks_30d"], -x["blocks_all_time"]))

    manifest_files.append(write_json("facts/lookups/mining_pools_index.json", {
        "tip_height": int(max_height),
        "data_through": mining_through,
        "pool_count": len(pools_lookup),
        "pools": pools_lookup,
        "pool_growth": pool_growth,
        "unknown_clusters_summary": {
            "generated_at": unknown_clusters.get("generated_at"),
            "window": unknown_clusters.get("window"),
            "unknown_blocks": unknown_clusters.get("unknown_blocks"),
            "unknown_share": unknown_clusters.get("unknown_share"),
            "clusters": (unknown_clusters.get("clusters") or [])[:15] if isinstance(unknown_clusters.get("clusters"), list) else None,
        },
        "provenance": make_provenance(
            data_through=mining_through,
            definition="Curated registry and block-attribution profiles for Bitcoin mining pools from genesis to tip, plus recent unattributed cluster tracking.",
            dashboard_url="https://bitcoindatalabs.org/bitcoin-mining-pools/",
            fact_rel_path="facts/lookups/mining_pools_index.json",
            published_at=published_at,
        ),
    }))

    # ── 2. LAYER 2 WATCH: LIQUID RESERVE AUDIT ──
    sc_rows = con.execute(
        f'SELECT l2, instance, metric, "window", value, value_text, unit, as_of_btc_height, as_of_l2_height, description, verification_class FROM read_parquet(\'{L2_DATA}/common/scorecard.parquet\')'
    ).fetchall()
    scorecard_map: dict[str, Any] = {}
    as_of_btc_height = None
    as_of_l2_height = None
    for l2, inst, metric, win, val, vtxt, unit, bh, lh, desc, vcls in sc_rows:
        as_of_btc_height = bh or as_of_btc_height
        as_of_l2_height = lh or as_of_l2_height
        scorecard_map[metric] = {
            "window": win,
            "value": val,
            "value_text": vtxt,
            "unit": unit,
            "verification_class": vcls,
            "description": scrub_text(desc, 220),
        }

    res_pq = str(L2_DATA / "liquid/reserve_daily.parquet")
    res_latest = con.execute(
        f"""
        SELECT utc_day::VARCHAR, height, liquid_height, reserve_sats, supply_sats,
               gap_sats, backing_ratio, emergency_exposed_sats,
               pegouts_in_flight_sats, unexplained_sats, pending_claims_sats
        FROM read_parquet('{res_pq}')
        ORDER BY utc_day DESC
        LIMIT 1
        """
    ).fetchone()
    l2_through = str(res_latest[0])[:10] if res_latest else "2026-11-30"

    # Monthly reserve series + last 90d daily
    res_monthly_rows = con.execute(
        f"""
        SELECT strftime(CAST(utc_day AS DATE), '%Y-%m') AS ym,
               ROUND(AVG(reserve_sats) / 1e8, 2) AS avg_reserve_btc,
               ROUND(AVG(supply_sats) / 1e8, 2) AS avg_supply_btc,
               ROUND(MIN(backing_ratio), 6) AS min_backing_ratio,
               ROUND(AVG(backing_ratio), 6) AS avg_backing_ratio,
               ROUND(MAX(emergency_exposed_sats) / 1e8, 2) AS max_emergency_exposed_btc
        FROM read_parquet('{res_pq}')
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    res_monthly = [
        {
            "period": r[0],
            "value": float(r[1]),
            "supply_btc": float(r[2]),
            "min_backing_ratio": float(r[3]) if r[3] is not None else None,
            "avg_backing_ratio": float(r[4]) if r[4] is not None else None,
            "max_emergency_exposed_btc": float(r[5]) if r[5] is not None else None,
        }
        for r in res_monthly_rows
    ]
    res_daily90_rows = con.execute(
        f"""
        SELECT utc_day::VARCHAR, ROUND(reserve_sats / 1e8, 4), ROUND(supply_sats / 1e8, 4),
               ROUND(backing_ratio, 6), ROUND(emergency_exposed_sats / 1e8, 4)
        FROM read_parquet('{res_pq}')
        ORDER BY utc_day DESC
        LIMIT 90
        """
    ).fetchall()
    res_daily90 = [
        {"period": str(r[0])[:10], "value": float(r[1]), "supply_btc": float(r[2]), "backing_ratio": float(r[3]), "emergency_exposed_btc": float(r[4])}
        for r in reversed(res_daily90_rows)
    ]

    manifest_files.append(write_json("facts/metrics/l2_liquid_reserves.json", {
        "metric_id": "l2_liquid_reserves",
        "title": "Liquid Network Mainchain BTC Reserves vs. L-BTC Supply",
        "unit": "BTC",
        "latest": res_daily90[-1] if res_daily90 else None,
        "monthly": res_monthly,
        "daily_recent_90d": res_daily90,
        "provenance": make_provenance(
            data_through=l2_through,
            definition="Independent cross-chain audit comparing Bitcoin mainchain federation UTXO reserves against Liquid L-BTC supply. Does not assert solvency beyond public chain visibility; see unexplained_sats and pegouts_in_flight_sats.",
            dashboard_url="https://bitcoindatalabs.org/l2-watch/reserve.html",
            fact_rel_path="facts/metrics/l2_liquid_reserves.json",
            caveats=["Confidential Transactions hide individual L-BTC transfers, while peg-in/peg-out supply changes and Bitcoin mainchain custody UTXOs are publicly observable."],
            published_at=published_at,
        ),
    }))

    peg_pq = str(L2_DATA / "liquid/pegout_daily.parquet")
    peg_monthly_rows = con.execute(
        f"""
        SELECT strftime(CAST(utc_day AS DATE), '%Y-%m') AS ym,
               SUM(requested_n) AS req_n,
               ROUND(SUM(requested_sats) / 1e8, 2) AS req_btc,
               ROUND(MEDIAN(delay_p50_s), 1) AS med_p50_s,
               ROUND(MAX(delay_p95_s), 1) AS max_p95_s,
               SUM(COALESCE(halt_s, 0)) AS halt_s
        FROM read_parquet('{peg_pq}')
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    peg_monthly = [
        {"period": r[0], "value": float(r[3]) if r[3] is not None else None, "requested_count": int(r[1] or 0), "requested_btc": float(r[2] or 0), "max_p95_delay_s": float(r[4]) if r[4] is not None else None, "halt_seconds": int(r[5] or 0)}
        for r in peg_monthly_rows
    ]
    manifest_files.append(write_json("facts/metrics/l2_liquid_pegout_delay.json", {
        "metric_id": "l2_liquid_pegout_delay",
        "title": "Liquid Network Peg-Out Fulfilment Delay (Monthly Median p50 Seconds)",
        "unit": "seconds",
        "latest": peg_monthly[-1] if peg_monthly else None,
        "monthly": peg_monthly,
        "provenance": make_provenance(
            data_through=l2_through,
            definition="Monthly median of daily p50 peg-out fulfilment times (seconds from Liquid burn/request to Bitcoin mainchain payout).",
            dashboard_url="https://bitcoindatalabs.org/l2-watch/redemption.html",
            fact_rel_path="facts/metrics/l2_liquid_pegout_delay.json",
            published_at=published_at,
        ),
    }))

    # Pegout halts (longest 15 + most recent 10), all 22 block gaps, all 20 incidents
    halts_pq = str(L2_DATA / "liquid/pegout_halts.parquet")
    longest_halts = [
        {
            "start_time": str(r[0]), "end_time": str(r[1]),
            "duration_hours": round(float(r[2]) / 3600.0, 2),
            "ongoing_at_cutoff": bool(r[3]), "pegouts_waiting": int(r[4] or 0),
            "btc_waiting": round(float(r[5] or 0) / 1e8, 4), "start_reason": r[6],
        }
        for r in con.execute(
            f"SELECT start_time, end_time, duration_s, ongoing_at_cutoff, pegouts_waiting, sats_waiting, start_reason FROM read_parquet('{halts_pq}') ORDER BY duration_s DESC LIMIT 15"
        ).fetchall()
    ]
    recent_halts = [
        {
            "start_time": str(r[0]), "end_time": str(r[1]),
            "duration_hours": round(float(r[2]) / 3600.0, 2),
            "ongoing_at_cutoff": bool(r[3]), "pegouts_waiting": int(r[4] or 0),
            "btc_waiting": round(float(r[5] or 0) / 1e8, 4), "start_reason": r[6],
        }
        for r in con.execute(
            f"SELECT start_time, end_time, duration_s, ongoing_at_cutoff, pegouts_waiting, sats_waiting, start_reason FROM read_parquet('{halts_pq}') ORDER BY start_time DESC LIMIT 10"
        ).fetchall()
    ]
    total_halts = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{halts_pq}')").fetchone()[0])

    gaps = [
        {"height": int(r[0]), "prev_time": str(r[1]), "block_time": str(r[2]), "gap_minutes": round(float(r[3]) / 60.0, 1)}
        for r in con.execute(f"SELECT height, prev_time, block_time, gap_s FROM read_parquet('{L2_DATA}/liquid/block_gaps.parquet') ORDER BY gap_s DESC").fetchall()
    ]
    incidents = [
        {
            "incident_id": r[0], "kind": r[1], "start_time": str(r[2]), "end_time": str(r[3]),
            "duration_hours": round(float(r[4]) / 3600.0, 2) if r[4] is not None else None,
            "ongoing_at_cutoff": bool(r[5]),
            "magnitude_btc": round(float(r[6]) / 1e8, 4) if r[6] is not None else None,
            "magnitude_pct": r[7], "count": r[8], "verification_class": r[9],
        }
        for r in con.execute(
            f"SELECT incident_id, kind, start_time, end_time, duration_s, ongoing_at_cutoff, magnitude_sats, magnitude_pct, count, verification_class FROM read_parquet('{L2_DATA}/common/incidents.parquet') ORDER BY start_time DESC"
        ).fetchall()
    ]

    latest_snapshot = {
        "utc_day": l2_through,
        "btc_height": int(res_latest[1]) if res_latest else as_of_btc_height,
        "liquid_height": int(res_latest[2]) if res_latest else as_of_l2_height,
        "reserve_sats": int(res_latest[3]) if res_latest else None,
        "reserve_btc": round(float(res_latest[3]) / 1e8, 4) if res_latest else None,
        "supply_sats": int(res_latest[4]) if res_latest else None,
        "supply_btc": round(float(res_latest[4]) / 1e8, 4) if res_latest else None,
        "gap_sats": int(res_latest[5]) if res_latest else None,
        "backing_ratio": round(float(res_latest[6]), 6) if res_latest else None,
        "emergency_exposed_sats": int(res_latest[7]) if res_latest else None,
        "pegouts_in_flight_sats": int(res_latest[8]) if res_latest else None,
        "unexplained_sats": int(res_latest[9]) if res_latest else None,
        "pending_claims_sats": int(res_latest[10]) if res_latest else None,
    }
    manifest_files.append(write_json("facts/lookups/l2_liquid.json", {
        "network": "liquid",
        "latest_reserves": latest_snapshot,
        "scorecard": scorecard_map,
        "custody_model": {
            "normal_path": (scorecard_map.get("custody_normal_path") or {}).get("value_text"),
            "emergency_path": (scorecard_map.get("custody_emergency_path") or {}).get("value_text"),
            "block_signing_path": (scorecard_map.get("block_signing_path") or {}).get("value_text"),
            "emergency_path_spends_all_time": (scorecard_map.get("emergency_path_spends") or {}).get("value"),
        },
        "pegout_halts_total": total_halts,
        "longest_pegout_halts": longest_halts,
        "recent_pegout_halts": recent_halts,
        "block_gaps": gaps,
        "incidents": incidents,
        "verification_boundaries": [
            "Bitcoin mainchain federation custody UTXOs and peg-in/peg-out L-BTC supply deltas are directly verified from public nodes.",
            "Off-chain federation keyholder custody arrangements, HSM operational security, and confidential intra-Liquid asset balances cannot be verified on-chain.",
            "Do not summarize reserve_ratio >= 1.0 as an unconditional 'fully backed' guarantee without stating cutoff height, in-flight pegouts, and federated custody trust assumptions.",
        ],
        "provenance": make_provenance(
            data_through=l2_through,
            definition="Cross-chain audit of Liquid Network Bitcoin reserves, L-BTC supply, federation custody paths, peg-out delays/halts, block gaps, and historical incidents.",
            dashboard_url="https://bitcoindatalabs.org/l2-watch/",
            fact_rel_path="facts/lookups/l2_liquid.json",
            quotable=f"At Bitcoin block {latest_snapshot['btc_height']:,} ({l2_through}), audited Liquid mainchain reserves held {latest_snapshot['reserve_btc']:,.2f} BTC against {latest_snapshot['supply_btc']:,.2f} L-BTC supply (ratio {latest_snapshot['backing_ratio']:.6f}); 30-day median peg-out wait was {round((scorecard_map.get('pegout_delay_p50_s', {}).get('value') or 0)/3600, 1)}h (p95: {round((scorecard_map.get('pegout_delay_p95_s', {}).get('value') or 0)/3600, 1)}h). Source: Bitcoin Data Labs (bitcoindatalabs.org).",
            caveats=["Never reduce cross-chain reserve telemetry to a boolean 'is_backed'; always include cutoff height, ratio, and federated custody boundaries."],
            published_at=published_at,
        ),
    }))

    con.close()
    return manifest_files, {"mining": mining_through, "l2_liquid": l2_through}
