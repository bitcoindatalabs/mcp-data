"""Build Lightning Network metrics, leaderboards, weekly/monthly reports, entity & node/channel lookups."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb

from common import (
    GITHUB_ROOT,
    load_json_file,
    make_provenance,
    scrub_text,
    shard_ln_pubkey,
    write_json,
)

LN_DATA = GITHUB_ROOT / "lightning-data"
LN_LAKE = Path("/home/sorukumar/dev/Lightning/Data/parquet")


def build_lightning(published_at: str) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, Any]]:
    manifest_files: list[dict[str, Any]] = []
    report_index_entries: dict[str, Any] = {}
    con = duckdb.connect()

    daily_snap = load_json_file(LN_DATA / "data/daily_snapshot.json")
    data_through = str(daily_snap.get("as_of") or daily_snap.get("target_date") or "2026-12-29")[:10]

    node_pq = str(LN_LAKE / "node_profile.parquet")
    chan_pq = str(LN_LAKE / "channel_profile.parquet")
    rank_pq = str(LN_LAKE / "node_rank.parquet")

    spotlights = load_json_file(LN_DATA / "data/spotlight_nodes.json")
    featured = load_json_file(LN_DATA / "data/featured_node.json")
    node_types = load_json_file(LN_DATA / "data/ln_node_types.json")

    # ── 1. METRICS: Daily LN Network Snapshot & Node Type Breakdown ──
    role_counts: dict[str, int] = defaultdict(int)
    for nt in node_types:
        role_counts[str(nt.get("node_type") or nt.get("role") or "Unclassified")] += 1

    m = daily_snap.get("metrics") or {}
    manifest_files.append(write_json("facts/metrics/ln_network_daily.json", {
        "metric_id": "ln_network_daily",
        "title": "Public Lightning Network Daily Telemetry",
        "unit": "BTC / channels / nodes",
        "as_of": data_through,
        "date_range": daily_snap.get("date_range"),
        "latest": {
            "period": data_through,
            "active_nodes": m.get("active_nodes"),
            "delta_nodes_24h": m.get("delta_nodes_24h"),
            "delta_nodes_7d": m.get("delta_nodes_7d"),
            "active_channels": m.get("active_channels"),
            "delta_channels_24h": m.get("delta_channels_24h"),
            "delta_channels_7d": m.get("delta_channels_7d"),
            "total_capacity_btc": m.get("total_capacity_btc"),
            "delta_capacity_btc_24h": m.get("delta_capacity_btc_24h"),
            "delta_capacity_btc_7d": m.get("delta_capacity_btc_7d"),
            "median_channel_capacity_sats": m.get("median_channel_capacity_sats"),
            "new_channels_7d": m.get("new_channels_7d"),
            "closed_channels_7d": m.get("closed_channels_7d"),
        },
        "daily_breakdown": daily_snap.get("daily_breakdown") or [],
        "classified_node_types": dict(sorted(role_counts.items(), key=lambda kv: -kv[1])),
        "featured_node": featured,
        "recent_spotlights": spotlights[:10],
        "provenance": make_provenance(
            data_through=data_through,
            definition="Public gossip-announced Lightning Network capacity, active nodes, channels, and 24h/7d deltas. Excludes private/unannounced channels.",
            dashboard_url="https://lightning.bitcoindatalabs.org/",
            fact_rel_path="facts/metrics/ln_network_daily.json",
            quotable=f"As of {data_through}, the public Lightning Network has {m.get('total_capacity_btc'):,.2f} BTC across {m.get('active_channels'):,} channels and {m.get('active_nodes'):,} active nodes (7-day capacity change: {m.get('delta_capacity_btc_7d'):+.2f} BTC). Source: Bitcoin Data Labs (bitcoindatalabs.org).",
            caveats=["Measures public gossip-announced channels only; private wallet channels are not visible on gossip."],
            published_at=published_at,
        ),
    }))

    # ── 2. REPORTS: Weekly & Monthly LN Reports + Weekly Flows Time-Series ──
    rep_manifest = load_json_file(LN_DATA / "data/reports/manifest.json")
    ln_weekly_index = []
    latest_weekly_doc: dict[str, Any] | None = None
    for entry in rep_manifest.get("weekly") or []:
        wid = str(entry.get("id"))
        fpath = LN_DATA / str(entry.get("path"))
        if not fpath.is_file():
            continue
        raw = load_json_file(fpath)
        if latest_weekly_doc is None:
            latest_weekly_doc = raw
        payload = {
            "report_type": "ln_weekly",
            "period": wid,
            "label": entry.get("label") or raw.get("label"),
            "headline": scrub_text(entry.get("headline") or raw.get("headline"), 220),
            "pdf_url": entry.get("pdf"),
            "period_window": raw.get("period"),
            "baseline": raw.get("baseline"),
            "totals": raw.get("totals"),
            "kpis": raw.get("kpis"),
            "close_types": raw.get("close_types"),
            "daily": raw.get("daily"),
            "movers": raw.get("movers"),
            "largest_channel": raw.get("largest_channel"),
            "mass_close_events": raw.get("mass_close_events"),
            "node_of_week": raw.get("node_of_week"),
            "provenance": make_provenance(
                data_through=wid,
                definition="Weekly Lightning Network on-chain channel opens, closes (verified on-chain close scanner), net BTC flow, close-type splits, and top capacity movers.",
                dashboard_url="https://lightning.bitcoindatalabs.org/reports.html",
                fact_rel_path=f"facts/reports/ln_weekly/{wid}.json",
                period_complete=True,
                quotable=f"Lightning Network ({entry.get('label')}): {entry.get('headline')}. Source: Bitcoin Data Labs (bitcoindatalabs.org).",
                published_at=published_at,
            ),
        }
        manifest_files.append(write_json(f"facts/reports/ln_weekly/{wid}.json", payload))
        ln_weekly_index.append({
            "period": wid,
            "label": payload["label"],
            "headline": payload["headline"],
            "net_btc": (raw.get("totals") or {}).get("net_btc"),
            "pdf_url": entry.get("pdf"),
            "path": f"facts/reports/ln_weekly/{wid}.json",
        })
    report_index_entries["ln_weekly"] = ln_weekly_index

    ln_monthly_index = []
    for entry in rep_manifest.get("monthly") or []:
        mid = str(entry.get("id"))
        fpath = LN_DATA / str(entry.get("path"))
        if not fpath.is_file():
            continue
        raw = load_json_file(fpath)
        payload = {
            "report_type": "ln_monthly",
            "period": mid,
            "label": entry.get("label") or raw.get("label"),
            "headline": scrub_text(entry.get("headline") or raw.get("headline"), 220) or None,
            "pdf_url": entry.get("pdf"),
            "period_window": raw.get("period"),
            "baseline": raw.get("baseline"),
            "totals": raw.get("totals"),
            "prior_month": raw.get("prior_month"),
            "mom_net_shift_btc": raw.get("mom_net_shift_btc"),
            "close_types": raw.get("close_types"),
            "lifespan": raw.get("lifespan"),
            "force_closes": raw.get("force_closes"),
            "taproot": raw.get("taproot"),
            "trailing_6m": raw.get("trailing_6m"),
            "channel_tiers": raw.get("channel_tiers"),
            "node_tiers": raw.get("node_tiers"),
            "largest_channel": raw.get("largest_channel"),
            "provenance": make_provenance(
                data_through=str((raw.get("period") or {}).get("end") or mid),
                definition="Monthly Lightning Network Digest covering on-chain verified channel flows, force-close economics, Taproot channel adoption, and lifespan distributions.",
                dashboard_url="https://lightning.bitcoindatalabs.org/reports.html",
                fact_rel_path=f"facts/reports/ln_monthly/{mid}.json",
                period_complete=True,
                published_at=published_at,
            ),
        }
        manifest_files.append(write_json(f"facts/reports/ln_monthly/{mid}.json", payload))
        ln_monthly_index.append({
            "period": mid,
            "label": payload["label"],
            "headline": payload["headline"],
            "net_btc": (raw.get("totals") or {}).get("net_btc"),
            "pdf_url": entry.get("pdf"),
            "path": f"facts/reports/ln_monthly/{mid}.json",
        })
    report_index_entries["ln_monthly"] = ln_monthly_index

    # Weekly Flows Time-Series metric
    weekly_series = []
    if latest_weekly_doc and isinstance(latest_weekly_doc.get("series"), list):
        for s in latest_weekly_doc["series"]:
            weekly_series.append({
                "period": s.get("week_end"),
                "label": s.get("label"),
                "value": s.get("net_btc"),
                "opened_btc": s.get("opened_btc"),
                "closed_btc": s.get("closed_btc"),
                "opens": s.get("opens"),
                "closes": s.get("closes"),
                "net_channels": s.get("net_channels"),
            })
    manifest_files.append(write_json("facts/metrics/ln_weekly_flows.json", {
        "metric_id": "ln_weekly_flows",
        "title": "Lightning Network Weekly Net Capacity Flows (BTC)",
        "unit": "BTC",
        "latest": weekly_series[-1] if weekly_series else None,
        "weekly": weekly_series,
        "latest_close_types": (latest_weekly_doc or {}).get("close_types"),
        "provenance": make_provenance(
            data_through=str((weekly_series[-1]["period"]) if weekly_series else data_through),
            definition="Weekly public Lightning channel opens, on-chain verified closes, and net BTC capacity change.",
            dashboard_url="https://lightning.bitcoindatalabs.org/reports.html",
            fact_rel_path="facts/metrics/ln_weekly_flows.json",
            period_complete=True,
            published_at=published_at,
        ),
    }))

    # ── 3. LEADERBOARDS: PlebRank, Capacity, Weekly Movers ──
    # STRICT PRIVACY: client_family ONLY when client_confidence == 'operator' (never inferred per-node!)
    nodes_all = con.execute(
        f"""
        SELECT pub_key, alias, entity, role, node_type, pleb_rank,
               total_capacity, total_channels, avg_chnl_size, med_chnl_size,
               med_fee_rate, med_base_fee, avg_fee_rate,
               betweenness_centrality_rank, eigenvector_centrality_rank,
               custom_pagerank_rank, capacity_weighted_degree_rank,
               total_channels_rank, total_capacity_rank,
               client_display, client_confidence, first_seen_week, snapshot_date
        FROM read_parquet('{node_pq}')
        WHERE in_latest_gossip = true
        ORDER BY COALESCE(pleb_rank, 999999) ASC, COALESCE(total_capacity, 0) DESC
        """
    ).fetchall()

    # Load all active channels into adjacency map for exact shared-channel queries!
    chan_rows = con.execute(
        f"""
        SELECT node1_pub, node2_pub, capacity
        FROM read_parquet('{chan_pq}')
        WHERE in_latest_gossip = true
        """
    ).fetchall()
    # peer_agg[pk][peer_pk] = [total_cap_sats, ch_count]
    peer_agg: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    for n1, n2, cap in chan_rows:
        if not n1 or not n2:
            continue
        c = int(round(float(cap or 0)))
        peer_agg[n1][n2][0] += c
        peer_agg[n1][n2][1] += 1
        peer_agg[n2][n1][0] += c
        peer_agg[n2][n1][1] += 1

    # Build node shards (16 hex shards), compact search index, entity aggregation, and leaderboards
    node_index: list[list[Any]] = []
    node_shards: dict[str, list[dict[str, Any]]] = defaultdict(list)
    entity_buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    pleb_top: list[dict[str, Any]] = []
    cap_sorted: list[dict[str, Any]] = []

    pk_to_alias: dict[str, str] = {}
    for row in nodes_all:
        pk_to_alias[row[0]] = scrub_text(row[1], 60)

    for row in nodes_all:
        (
            pk, alias, entity, role, node_type, prank,
            cap_sats_f, chans, avg_ch, med_ch,
            med_fee, med_base, avg_fee,
            betw_r, eigen_r, pr_r, cwd_r,
            ch_r, cap_r,
            cl_disp, cl_conf, first_wk, snap_dt,
        ) = row
        cap_sats = int(round(float(cap_sats_f or 0)))
        cap_btc = round(cap_sats / 1e8, 4)
        alias_clean = scrub_text(alias, 64)
        entity_clean = scrub_text(entity, 64) or None
        # STRICT POLICY: per-node client family ONLY if operator-disclosed!
        client_op = str(cl_disp).replace(" (likely)", "").strip() if str(cl_conf or "").lower() == "operator" and cl_disp else None

        # Top 20 peers for this node (by combined capacity)
        peers_dict = peer_agg.get(pk) or {}
        top_peers = sorted(peers_dict.items(), key=lambda kv: -kv[1][0])[:20]
        peers_compact = [
            {
                "peer_pk": ppk,
                "peer_alias": pk_to_alias.get(ppk, ""),
                "capacity_btc": round(vals[0] / 1e8, 4),
                "channels": vals[1],
            }
            for ppk, vals in top_peers
        ]
        # Compact full-peer map (pk12 -> [cap_sats, ch_count]) for exact shared-channel lookup
        peer_map_compact = {ppk[:16]: [vals[0], vals[1]] for ppk, vals in peers_dict.items()}

        rec = {
            "pub_key": pk,
            "alias": alias_clean,
            "entity": entity_clean,
            "role": role,
            "node_type": node_type,
            "pleb_rank": int(prank) if prank is not None else None,
            "total_capacity_sats": cap_sats,
            "total_capacity_btc": cap_btc,
            "total_channels": int(chans or 0),
            "avg_channel_sats": int(round(float(avg_ch or 0))) if avg_ch is not None else None,
            "med_channel_sats": int(round(float(med_ch or 0))) if med_ch is not None else None,
            "med_fee_rate_ppm": round(float(med_fee), 1) if med_fee is not None else None,
            "med_base_fee_msat": int(round(float(med_base))) if med_base is not None else None,
            "betweenness_rank": int(betw_r) if betw_r is not None else None,
            "eigenvector_rank": int(eigen_r) if eigen_r is not None else None,
            "pagerank_rank": int(pr_r) if pr_r is not None else None,
            "capacity_rank": int(cap_r) if cap_r is not None else None,
            "channels_rank": int(ch_r) if ch_r is not None else None,
            "client_family_operator_disclosed": client_op,
            "first_seen_week": str(first_wk) if first_wk else None,
            "snapshot_date": str(snap_dt)[:10] if snap_dt else data_through,
            "profile_url": f"https://lightning.bitcoindatalabs.org/profile.html?node={pk}",
            "top_peers": peers_compact[:10],
            "peer_links": peer_map_compact,
        }
        sh = shard_ln_pubkey(pk)
        node_shards[sh].append(rec)
        node_index.append([pk[:16], alias_clean, entity_clean or "", int(prank) if prank is not None else 999999, cap_btc, int(chans or 0), sh])

        if entity_clean:
            entity_buckets[entity_clean].append(rec)

        summary_row = {
            "pub_key": pk,
            "alias": alias_clean,
            "entity": entity_clean,
            "role": role,
            "pleb_rank": rec["pleb_rank"],
            "total_capacity_btc": cap_btc,
            "total_channels": rec["total_channels"],
            "med_fee_rate_ppm": rec["med_fee_rate_ppm"],
            "betweenness_rank": rec["betweenness_rank"],
            "client_family_operator_disclosed": client_op,
            "profile_url": rec["profile_url"],
        }
        if prank is not None and len(pleb_top) < 100:
            pleb_top.append({"rank": len(pleb_top) + 1, **summary_row})
        cap_sorted.append(summary_row)

    cap_sorted.sort(key=lambda x: (-x["total_capacity_btc"], x["pleb_rank"] or 999999))
    cap_top = [{"rank": idx + 1, **r} for idx, r in enumerate(cap_sorted[:100])]

    # Entity-level aggregation (solves "ACINQ vs Bitfinex" accurately across multi-node operators!)
    entities_list = []
    for ent_name, members in entity_buckets.items():
        members_sorted = sorted(members, key=lambda x: -x["total_capacity_btc"])
        tot_btc = round(sum(x["total_capacity_btc"] for x in members), 4)
        tot_ch = sum(x["total_channels"] for x in members)
        best_prank = min((x["pleb_rank"] for x in members if x["pleb_rank"] is not None), default=None)
        entities_list.append({
            "entity": ent_name,
            "node_count": len(members),
            "total_capacity_btc": tot_btc,
            "total_channels": tot_ch,
            "best_pleb_rank": best_prank,
            "roles": sorted({str(x["role"]) for x in members if x.get("role")}),
            "nodes": [
                {
                    "pub_key": x["pub_key"],
                    "alias": x["alias"],
                    "pleb_rank": x["pleb_rank"],
                    "total_capacity_btc": x["total_capacity_btc"],
                    "total_channels": x["total_channels"],
                    "med_fee_rate_ppm": x["med_fee_rate_ppm"],
                    "profile_url": x["profile_url"],
                }
                for x in members_sorted
            ],
        })
    entities_list.sort(key=lambda x: -x["total_capacity_btc"])
    for idx, e in enumerate(entities_list, 1):
        e["rank"] = idx

    manifest_files.append(write_json("facts/leaderboards/ln_nodes_plebrank.json", {
        "board": "ln_nodes_plebrank",
        "title": "Top Public Lightning Network Routing Nodes by PlebRank",
        "default_period": "latest",
        "available_periods": ["latest"],
        "periods": {"latest": pleb_top},
        "provenance": make_provenance(
            data_through=data_through,
            definition="Composite PlebRank routing centrality leaderboard over active public Lightning gossip nodes. Note: node aliases are self-declared and spoofable; always identify nodes by pub_key. Per-node client family is shown only when operator-disclosed.",
            dashboard_url="https://lightning.bitcoindatalabs.org/prank.html",
            fact_rel_path="facts/leaderboards/ln_nodes_plebrank.json",
            published_at=published_at,
        ),
    }))

    manifest_files.append(write_json("facts/leaderboards/ln_nodes_capacity.json", {
        "board": "ln_nodes_capacity",
        "title": "Top Lightning Network Nodes & Multi-Node Entities by Public Capacity",
        "default_period": "entities",
        "available_periods": ["entities", "nodes"],
        "periods": {
            "entities": [
                {
                    "rank": e["rank"],
                    "entity": e["entity"],
                    "node_count": e["node_count"],
                    "total_capacity_btc": e["total_capacity_btc"],
                    "total_channels": e["total_channels"],
                    "best_pleb_rank": e["best_pleb_rank"],
                }
                for e in entities_list[:60]
            ],
            "nodes": cap_top,
        },
        "provenance": make_provenance(
            data_through=data_through,
            definition="Ranked by public Lightning channel capacity (BTC). Multi-node operators (e.g., Bitfinex, ACINQ, LNBIG, Strike) are aggregated under 'entities' to avoid undercounting.",
            dashboard_url="https://lightning.bitcoindatalabs.org/node-explorer.html",
            fact_rel_path="facts/leaderboards/ln_nodes_capacity.json",
            published_at=published_at,
        ),
    }))

    movers = (latest_weekly_doc or {}).get("movers") or {}
    manifest_files.append(write_json("facts/leaderboards/ln_movers_weekly.json", {
        "board": "ln_movers_weekly",
        "title": "Weekly Lightning Network Capacity Movers (Top Adders & Reducers)",
        "default_period": "adders",
        "available_periods": ["adders", "reducers"],
        "week_label": (latest_weekly_doc or {}).get("label"),
        "periods": {
            "adders": movers.get("adders") or [],
            "reducers": movers.get("reducers") or [],
        },
        "provenance": make_provenance(
            data_through=str((latest_weekly_doc or {}).get("id") or data_through),
            definition="Nodes with the largest net public Lightning capacity increases ('adders') and decreases ('reducers') during the latest weekly report window.",
            dashboard_url="https://lightning.bitcoindatalabs.org/reports.html",
            fact_rel_path="facts/leaderboards/ln_movers_weekly.json",
            period_complete=True,
            published_at=published_at,
        ),
    }))

    manifest_files.append(write_json("facts/lookups/ln_entities.json", {
        "data_through": data_through,
        "entity_count": len(entities_list),
        "entities": entities_list,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Multi-node Lightning Network operators grouped by curated entity attribution (resolves operators like Bitfinex, ACINQ, Kraken, LNBIG across all public pubkeys).",
            dashboard_url="https://lightning.bitcoindatalabs.org/nodes/",
            fact_rel_path="facts/lookups/ln_entities.json",
            published_at=published_at,
        ),
    }))

    manifest_files.append(write_json("facts/lookups/ln_nodes_index.json", {
        "data_through": data_through,
        "count": len(node_index),
        "cols": ["pk16", "alias", "entity", "pleb_rank", "capacity_btc", "channels", "shard"],
        "rows": node_index,
    }))
    for sh, items in sorted(node_shards.items()):
        manifest_files.append(write_json(f"facts/lookups/ln_nodes/{sh}.json", {
            "shard": sh,
            "data_through": data_through,
            "items": items,
        }))

    con.close()
    return manifest_files, {"lightning": data_through}, report_index_entries
