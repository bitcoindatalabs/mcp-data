"""Build Orange Eco (1,009 repos, 55K devs, migrations), OSS App Stats, Deep Dives, and Research Papers facts."""

from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any

from common import (
    ATTRIBUTION,
    GITHUB_ROOT,
    is_bot,
    load_json_file,
    make_provenance,
    scrub_text,
    shard_letter,
    write_json,
)

ECO_DATA = GITHUB_ROOT / "orange-eco-data"
OSS_STATS = GITHUB_ROOT / "oss-app-stats"
DEEP_DIVES = GITHUB_ROOT / "deep-dives"


def _clean_tex(val: Any) -> Any:
    if isinstance(val, str):
        return scrub_text(val.replace("\\textendash", "-").replace("\\textpercent", "%"), 500)
    if isinstance(val, dict):
        return {k: _clean_tex(v) for k, v in val.items()}
    if isinstance(val, list):
        return [_clean_tex(v) for v in val]
    return val


PAPERS: list[dict[str, Any]] = [
    {
        "id": "ln-client-diversity",
        "num": "01",
        "title": "Does Client Diversity Protect the Lightning Network? Evidence from the 2026 Core Lightning Shutdown",
        "authors": "Saurabh Kumar",
        "arxiv": "2610.20952",
        "doi": "10.48550/arXiv.2610.20952",
        "date": "2026-10-11",
        "repo": "https://github.com/bitcoindatalabs/ln-client-diversity",
        "url": "https://arxiv.org/abs/2610.20952",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-11-client-diversity-explained/",
        "finding": "Software failure impact on Lightning depends on whether it hits high-centrality routing hubs rather than total node count; Core Lightning's August 2026 shutdown advisory took 19.6% of CLN nodes dark with rapid 3-7 day recovery.",
        "bibtex": "@misc{kumar2026lnclientdiversity,\n  author = {Kumar, Saurabh},\n  title = {Does Client Diversity Protect the Lightning Network? Evidence from the 2026 Core Lightning Shutdown},\n  year = {2026},\n  eprint = {2610.20952},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2610.20952}\n}",
    },
    {
        "id": "ln-upgrade-dynamics",
        "num": "02",
        "title": "Who Patches the Lightning Network? Evidence from Release Lines in Gossip, 2023-2026",
        "authors": "Saurabh Kumar",
        "arxiv": "2610.30350",
        "doi": "10.48550/arXiv.2610.30350",
        "date": "2026-10-20",
        "repo": "https://github.com/bitcoindatalabs/ln-upgrade-dynamics",
        "url": "https://arxiv.org/abs/2610.30350",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-11-who-patches-lightning/",
        "finding": "Across 814 usable daily gossip snapshots and 12 security disclosures, Lightning nodes upgrade on release and downstream packager schedules rather than security advisory publication dates.",
        "bibtex": "@misc{kumar2026lnupgradedynamics,\n  author = {Kumar, Saurabh},\n  title = {Who Patches the Lightning Network? Evidence from Release Lines in Gossip, 2023--2026},\n  year = {2026},\n  eprint = {2610.30350},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2610.30350}\n}",
    },
    {
        "id": "ln-force-close-costs",
        "num": "03",
        "title": "What Does It Cost to Force-Close a Lightning Channel? Evidence from 974,000 Channel Closes, 2018-2026",
        "authors": "Saurabh Kumar",
        "arxiv": "2611.16311",
        "doi": "10.48550/arXiv.2611.16311",
        "date": "2026-11-05",
        "repo": "https://github.com/bitcoindatalabs/ln-force-close-costs",
        "url": "https://arxiv.org/abs/2611.16311",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-11-lightning-force-closes/",
        "finding": "Tracing 973,581 channel closes (523,815 force closes) through block 974,041 shows fee spikes did not trigger waves of Lightning force closes, while a force close costs 2x to 6x a cooperative close.",
        "bibtex": "@misc{kumar2026lnforceclose,\n  author = {Kumar, Saurabh},\n  title = {What Does It Cost to Force-Close a Lightning Channel? Evidence from 974,000 Channel Closes, 2018--2026},\n  year = {2026},\n  eprint = {2611.16311},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2611.16311}\n}",
    },
    {
        "id": "mempool-policy-adoption",
        "num": "04",
        "title": "Who Sets Bitcoin's Mempool Policy? Evidence from Blocks and Node Snapshots, 2024-2026",
        "authors": "Saurabh Kumar",
        "arxiv": "2611.39760",
        "doi": "10.48550/arXiv.2611.39760",
        "date": "2026-11-20",
        "repo": "https://github.com/bitcoindatalabs/mempool-policy-adoption",
        "url": "https://arxiv.org/abs/2611.39760",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-11-who-sets-mempool-policy/",
        "finding": "Across 7 mempool policy changes (2024-2026) and 22 mining pools, miners adopted revenue-positive config-only rules rapidly while Lightning-safety rules (TRUC/1p1c/ephemeral anchors) took 8-20 months to reach 50% hashrate.",
        "bibtex": "@misc{kumar2026mempoolpolicy,\n  author = {Kumar, Saurabh},\n  title = {Who Sets Bitcoin's Mempool Policy? Evidence from Blocks and Node Snapshots, 2024--2026},\n  year = {2026},\n  eprint = {2611.39760},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2611.39760}\n}",
    },
    {
        "id": "cold-storage-key-rotation",
        "num": "05",
        "title": "When Do Bitcoin Holders Rotate Their Keys? Evidence from Wallet Vulnerability Disclosures, 2013-2026",
        "authors": "Saurabh Kumar and Marisha Sahay",
        "arxiv": "2612.21075",
        "doi": "10.48550/arXiv.2612.21075",
        "date": "2026-12-10",
        "repo": "https://github.com/bitcoindatalabs/cold-storage-key-rotation",
        "url": "https://arxiv.org/abs/2612.21075",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-12-when-holders-rotate-keys/",
        "finding": "Holders rotated rapidly under active theft (3.177x week-1 rise in Android 2013; 4.349x and 114,003 BTC excess in Coldcard 2026), while 2023 non-theft flaws stayed below detection floors; multisig took 5-6 days with 0 outputs drained.",
        "bibtex": "@misc{kumar2026coldstorage,\n  author = {Kumar, Saurabh and Sahay, Marisha},\n  title = {When Do Bitcoin Holders Rotate Their Keys? Evidence from Wallet Vulnerability Disclosures, 2013--2026},\n  year = {2026},\n  eprint = {2612.21075},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2612.21075}\n}",
    },
    {
        "id": "pq-exposure-migration",
        "num": "06",
        "title": "Do Bitcoin Holders Move Quantum-Exposed Coins? Evidence from Key-Level Exposure and Flows, 2009-2026",
        "authors": "Saurabh Kumar and Marisha Sahay",
        "arxiv": "2612.26891",
        "doi": "10.48550/arXiv.2612.26891",
        "date": "2026-12-16",
        "repo": "https://github.com/bitcoindatalabs/pq-exposure-migration",
        "url": "https://arxiv.org/abs/2612.26891",
        "explainer_url": "https://bitcoindatalabs.org/deep-dives/analyses/2026-12-do-holders-move-quantum-coins/",
        "finding": "Through Nov 30, 2026, 7.24M BTC (35.96% of supply) sat quantum-exposed at rest (73.3% via reused hashes); 0 of 12 2024-2026 milestones moved dormant coins; early Dec 2026 rotation cut exposed supply by 878,277 BTC to 31.59% while 98.8% of P2PK remained unspent.",
        "bibtex": "@misc{kumar2026pqexposure,\n  author = {Kumar, Saurabh and Sahay, Marisha},\n  title = {Do Bitcoin Holders Move Quantum-Exposed Coins? Evidence from Key-Level Exposure and Flows, 2009--2026},\n  year = {2026},\n  eprint = {2612.26891},\n  archivePrefix = {arXiv},\n  primaryClass = {cs.CR},\n  doi = {10.48550/arXiv.2612.26891}\n}",
    },
]


def build_eco_research(published_at: str) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, Any]]:
    manifest_files: list[dict[str, Any]] = []
    report_index_entries: dict[str, Any] = {}

    # ── 1. ORANGE ECO: 1,009 Repos, 109 Projects, Security, Issue Health, Migrations, Monthly Trends, Top Eco Devs ──
    master_repos = load_json_file(ECO_DATA / "output/master_ecosystem_repos.json")
    profiles_doc = load_json_file(ECO_DATA / "output/project_profiles.json")
    sec_posture = load_json_file(ECO_DATA / "output/security_posture.json")
    issue_health = load_json_file(ECO_DATA / "output/issue_health.json")
    eco_meta_list = load_json_file(ECO_DATA / "output/ecosystem_metadata.json")
    repo_contrib = load_json_file(ECO_DATA / "output/repo_contributor_profiles.json")
    migrations = load_json_file(ECO_DATA / "output/developer_migrations.json")
    monthly_trends_raw = load_json_file(ECO_DATA / "output/monthly_trends.json")
    eco_pq = ECO_DATA / "output/ecosystem_developers.parquet"
    eco_meta_fp = ECO_DATA / "output/ecosystem_developers_meta.json"
    if eco_pq.is_file():
        import json as _json
        import pyarrow.parquet as _pq
        _rows = _pq.read_table(eco_pq).to_pylist()
        for _r in _rows:
            for _jk, _lk in (("layers_active_json", "layers_active"), ("languages_json", "languages"), ("top_repos_json", "top_repos")):
                if _jk in _r and _lk not in _r:
                    try:
                        _r[_lk] = _json.loads(_r[_jk]) if _r[_jk] else []
                    except Exception:
                        _r[_lk] = []
        _meta = load_json_file(eco_meta_fp) if eco_meta_fp.is_file() else {"total_developers": len(_rows)}
        eco_devs_doc = {"_meta": _meta, "developers": _rows}
    else:
        eco_devs_doc = load_json_file(ECO_DATA / "output/ecosystem_developers.json")

    eco_through = str((profiles_doc.get("_meta") or {}).get("generated_at") or (eco_devs_doc.get("_meta") or {}).get("generated_at") or "2026-10-24")[:10]

    # Map repo_name -> metadata
    meta_by_repo: dict[str, dict[str, Any]] = {}
    for item in eco_meta_list:
        if isinstance(item, dict):
            key = str(item.get("full_name") or (f"{item.get('owner')}/{item.get('name')}" if item.get("owner") and item.get("name") else item.get("name") or ""))
            if key:
                meta_by_repo[key.lower()] = item

    # Curated projects map & repo -> project/layer reverse index
    projects_map = profiles_doc.get("projects") or {}
    repo_to_project: dict[str, tuple[str, str]] = {}
    projects_list = []
    layer_counts = Counter()
    for pname, info in projects_map.items():
        layer = str(info.get("layer") or "Uncategorized")
        layer_counts[layer] += 1
        repos = [str(r.get("repo_name")) for r in (info.get("repositories") or []) if r.get("repo_name")]
        for rn in repos:
            repo_to_project[rn.lower()] = (pname, layer)
        agg = info.get("aggregate_metrics") or {}
        projects_list.append({
            "project": pname,
            "layer": layer,
            "github": info.get("github"),
            "website": info.get("website"),
            "description": scrub_text(info.get("description"), 240),
            "repo_count": len(repos),
            "total_stars": int(agg.get("total_stars") or 0),
            "total_code_contributors": agg.get("total_code_contributors"),
            "total_code_reviewers": agg.get("total_code_reviewers"),
            "primary_language": agg.get("primary_language"),
            "repositories": repos[:12],
        })
    projects_list.sort(key=lambda x: (-x["total_stars"], x["project"].lower()))

    tier_counts = Counter(str(v.get("security_maturity_tier") or "unknown") for v in sec_posture.values())
    sec_md_cnt = sum(1 for v in sec_posture.values() if v.get("has_security_md"))
    contrib_md_cnt = sum(1 for v in sec_posture.values() if v.get("has_contributing_md"))
    sec_scores = [v["security_score"] for v in sec_posture.values() if isinstance(v.get("security_score"), (int, float))]
    eco_summary = {
        "total_tracked_repos": len(master_repos),
        "total_curated_projects": len(projects_list),
        "total_ecosystem_developers": (eco_devs_doc.get("_meta") or {}).get("total_developers"),
        "security_tier_counts": dict(sorted(tier_counts.items())),
        "has_security_md_count": sec_md_cnt,
        "has_security_md_pct": round(sec_md_cnt * 100.0 / max(1, len(sec_posture)), 1),
        "has_contributing_md_count": contrib_md_cnt,
        "has_contributing_md_pct": round(contrib_md_cnt * 100.0 / max(1, len(sec_posture)), 1),
        "mean_security_score": round(sum(sec_scores) / len(sec_scores), 1) if sec_scores else None,
        "layers": dict(sorted(layer_counts.items(), key=lambda kv: (-kv[1], kv[0]))),
    }

    manifest_files.append(write_json("facts/lookups/eco_projects.json", {
        "data_through": eco_through,
        "summary": eco_summary,
        "projects": projects_list,
        "provenance": make_provenance(
            data_through=eco_through,
            definition="109 curated Bitcoin ecosystem projects and aggregate security posture across 1,009 tracked open-source repositories.",
            dashboard_url="https://bitcoindatalabs.org/orange-ecosystem-map/",
            fact_rel_path="facts/lookups/eco_projects.json",
            published_at=published_at,
        ),
    }))

    # Unified 1,009-repo shards + search index + ecosystem_repos leaderboard
    all_repo_names = sorted(set(list(master_repos) + list(sec_posture.keys()) + list(repo_contrib.keys())))
    repo_shards: dict[str, list[dict[str, Any]]] = defaultdict(list)
    repo_index: list[list[Any]] = []
    repo_all_records: list[dict[str, Any]] = []
    for rn in all_repo_names:
        low = rn.lower()
        md = meta_by_repo.get(low) or {}
        sec = sec_posture.get(rn) or {}
        ih = issue_health.get(rn) or {}
        rc = repo_contrib.get(rn) or {}
        proj_name, layer = repo_to_project.get(low, (None, None))
        stars = int(md.get("stargazers_count") or 0)
        rec = {
            "repo": rn,
            "project": proj_name,
            "layer": layer or "Uncategorized",
            "description": scrub_text(md.get("description"), 200),
            "language": md.get("language"),
            "license": md.get("license"),
            "archived": bool(md.get("archived", False)),
            "stars": stars,
            "forks": int(md.get("forks_count") or 0),
            "open_issues": int(md.get("open_issues_count") or 0),
            "total_downloads": md.get("total_downloads"),
            "pushed_at": str(md.get("pushed_at"))[:10] if md.get("pushed_at") else None,
            "security_score": sec.get("security_score"),
            "security_maturity_tier": sec.get("security_maturity_tier"),
            "has_security_md": sec.get("has_security_md"),
            "has_contributing_md": sec.get("has_contributing_md"),
            "security_advisories_count": sec.get("security_advisories_count"),
            "code_contributors": rc.get("code_contributors"),
            "recent_code_contributors": rc.get("recent_code_contributors"),
            "code_reviewers": rc.get("code_reviewers"),
            "bus_factor_tier": rc.get("bus_factor_tier"),
            "review_culture_ratio": rc.get("review_culture_ratio"),
            "total_issue_events": ih.get("total_issue_events"),
            "avg_commenters_per_month": ih.get("avg_commenters_per_month"),
        }
        sh = shard_letter(rn.split("/")[-1] if "/" in rn else rn)
        repo_shards[sh].append(rec)
        repo_index.append([rn, proj_name or "", rec["layer"], stars, rec["security_score"] or 0, rec["security_maturity_tier"] or "", sh])
        repo_all_records.append(rec)

    manifest_files.append(write_json("facts/lookups/eco_repos_index.json", {
        "data_through": eco_through,
        "count": len(repo_index),
        "cols": ["repo", "project", "layer", "stars", "security_score", "tier", "shard"],
        "rows": repo_index,
    }))
    for sh, items in sorted(repo_shards.items()):
        manifest_files.append(write_json(f"facts/lookups/eco_repos/{sh}.json", {
            "shard": sh,
            "data_through": eco_through,
            "items": items,
        }))

    # Ecosystem Repos Leaderboard (by_stars, by_security, by_contributors)
    by_stars = sorted(repo_all_records, key=lambda x: (-x["stars"], x["repo"].lower()))[:100]
    by_sec = sorted(repo_all_records, key=lambda x: (-(x["security_score"] or 0), -x["stars"]))[:100]
    by_cont = sorted(repo_all_records, key=lambda x: (-(x["code_contributors"] or 0), -x["stars"]))[:100]
    for arr in (by_stars, by_sec, by_cont):
        for i, item in enumerate(arr, 1):
            item["rank"] = i
    manifest_files.append(write_json("facts/leaderboards/ecosystem_repos.json", {
        "board": "ecosystem_repos",
        "title": "Top Bitcoin Open-Source Ecosystem Repositories (1,009 Tracked)",
        "default_period": "by_stars",
        "available_periods": ["by_stars", "by_security", "by_contributors"],
        "summary": eco_summary,
        "periods": {
            "by_stars": [{k: v for k, v in r.items() if k != "description"} for r in by_stars],
            "by_security": [{k: v for k, v in r.items() if k != "description"} for r in by_sec],
            "by_contributors": [{k: v for k, v in r.items() if k != "description"} for r in by_cont],
        },
        "provenance": make_provenance(
            data_through=eco_through,
            definition="Bitcoin open-source repositories tracked in orange-eco-data ranked by GitHub stars, security maturity score, or code contributors.",
            dashboard_url="https://bitcoindatalabs.org/orange-ecosystem-map/",
            fact_rel_path="facts/leaderboards/ecosystem_repos.json",
            published_at=published_at,
        ),
    }))

    # Ecosystem Layer Migrations & Monthly Activity Metrics
    manifest_files.append(write_json("facts/metrics/eco_layer_migrations.json", {
        "metric_id": "eco_layer_migrations",
        "title": "Bitcoin Ecosystem Developer Migrations Across Stack Layers",
        "unit": "developers",
        "yearly_layer_totals": migrations.get("yearly_layer_totals"),
        "top_flows": sorted(migrations.get("flows") or [], key=lambda f: -(f.get("count") or f.get("value") or 0))[:60],
        "provenance": make_provenance(
            data_through=eco_through,
            definition="Annual developer counts by Bitcoin stack layer and cross-layer migration flows across 1,009 Bitcoin OSS repositories.",
            dashboard_url="https://bitcoindatalabs.org/orange-ecosystem-map/",
            fact_rel_path="facts/metrics/eco_layer_migrations.json",
            published_at=published_at,
        ),
    }))

    # Aggregate monthly activity across 1,001 repos
    agg_mo: dict[str, dict[str, int]] = defaultdict(lambda: {"repos_active": 0, "commits": 0, "prs": 0, "issues": 0})
    for rn, series in monthly_trends_raw.items():
        if isinstance(series, dict):
            for ym, vals in series.items():
                if isinstance(vals, dict):
                    agg_mo[ym]["repos_active"] += 1
                    agg_mo[ym]["commits"] += int(vals.get("commits") or vals.get("push_events") or 0)
                    agg_mo[ym]["prs"] += int(vals.get("prs") or vals.get("pr_events") or 0)
                    agg_mo[ym]["issues"] += int(vals.get("issues") or vals.get("issue_events") or 0)
                elif isinstance(vals, (int, float)):
                    agg_mo[ym]["repos_active"] += 1
                    agg_mo[ym]["commits"] += int(vals)
        elif isinstance(series, list):
            for row in series:
                if isinstance(row, dict) and row.get("month"):
                    ym = str(row["month"])
                    agg_mo[ym]["repos_active"] += 1
                    agg_mo[ym]["commits"] += int(row.get("commits") or row.get("events") or row.get("total") or 0)
    eco_monthly_list = [
        {"period": ym, "value": v["repos_active"], **v}
        for ym, v in sorted(agg_mo.items())
    ]
    manifest_files.append(write_json("facts/metrics/eco_monthly_activity.json", {
        "metric_id": "eco_monthly_activity",
        "title": "Bitcoin OSS Ecosystem Monthly Active Repositories & Activity",
        "unit": "active repos",
        "latest": eco_monthly_list[-1] if eco_monthly_list else None,
        "monthly": eco_monthly_list[-120:],
        "provenance": make_provenance(
            data_through=eco_through,
            definition="Monthly active repository count and aggregate GitHub activity across 1,001 Bitcoin ecosystem repositories.",
            dashboard_url="https://bitcoindatalabs.org/orange-ecosystem-map/",
            fact_rel_path="facts/metrics/eco_monthly_activity.json",
            published_at=published_at,
        ),
    }))

    # Top 200 Multi-Repo Ecosystem Developers (ALLOWLISTED public GitHub handles only — replaces 84 MB JSON!)
    eco_devs_raw = eco_devs_doc.get("developers") or []
    eco_devs_clean = []
    for d in eco_devs_raw:
        if not isinstance(d, dict):
            continue
        login = str(d.get("github_login") or "").strip()
        dname = scrub_text(d.get("display_name") or login, 60)
        if is_bot(login) or is_bot(dname):
            continue
        score = float(d.get("ecosystem_contribution_score") or 0)
        if score <= 0:
            continue
        eco_devs_clean.append({
            "github": login,
            "name": dname,
            "score": round(score, 1),
            "repos_touched": int(d.get("repos_touched") or 0),
            "repos_committed_to": int(d.get("repos_committed_to") or 0),
            "repos_reviewed": int(d.get("repos_reviewed") or 0),
            "primary_layer": d.get("primary_layer"),
            "layers_active": (d.get("layers_active") or [])[:5],
            "primary_language": d.get("primary_language"),
            "tenure_months": d.get("tenure_months"),
            "is_active_last_12m": bool(d.get("is_active_last_12m", False)),
        })
    eco_devs_clean.sort(key=lambda x: (-x["score"], -x["repos_committed_to"]))
    active_eco_devs = [d for d in eco_devs_clean if d["is_active_last_12m"]][:150]
    for arr in (eco_devs_clean[:150], active_eco_devs):
        for i, item in enumerate(arr, 1):
            item["rank"] = i
    manifest_files.append(write_json("facts/leaderboards/eco_developers_top.json", {
        "board": "eco_developers_top",
        "title": "Top Multi-Repository Bitcoin Ecosystem Developers (55K+ Tracked)",
        "default_period": "active_12m",
        "available_periods": ["active_12m", "all_time"],
        "total_ecosystem_developers": (eco_devs_doc.get("_meta") or {}).get("total_developers"),
        "periods": {
            "active_12m": active_eco_devs[:100],
            "all_time": eco_devs_clean[:100],
        },
        "provenance": make_provenance(
            data_through=eco_through,
            definition="Top multi-repository contributors across 1,009 Bitcoin open-source repositories ranked by orange-eco-data ecosystem contribution score (bots excluded).",
            dashboard_url="https://bitcoindatalabs.org/orange-ecosystem-map/",
            fact_rel_path="facts/leaderboards/eco_developers_top.json",
            published_at=published_at,
        ),
    }))

    # ── 2. OSS APP STATS LEADERBOARD ──
    oss_idx = load_json_file(OSS_STATS / "docs/data/index.json")
    oss_through = str(oss_idx.get("generated_at") or "2026-07-30")[:10]
    oss_projects = []
    for p in oss_idx.get("projects") or []:
        rec = dict(p)
        fpath = OSS_STATS / "docs/data" / str(p.get("file") or "")
        if p.get("file") and fpath.is_file():
            det = load_json_file(fpath)
            rels = det.get("releases") or []
            rec["recent_releases"] = [
                {"tag": r.get("tag"), "published_at": str(r.get("published_at") or "")[:10], "total_downloads": r.get("total_downloads")}
                for r in rels[:3]
            ]
        oss_projects.append(rec)
    oss_projects.sort(key=lambda x: -(x.get("total_downloads") or 0))
    for i, item in enumerate(oss_projects, 1):
        item["rank"] = i
    manifest_files.append(write_json("facts/leaderboards/oss_apps.json", {
        "board": "oss_apps",
        "title": "Bitcoin & Lightning Open-Source App Downloads & Release Cadence",
        "default_period": "all_time",
        "available_periods": ["all_time"],
        "periods": {"all_time": oss_projects},
        "provenance": make_provenance(
            data_through=oss_through,
            definition="GitHub release downloads, stars, and release cadence across 29+ Bitcoin and Lightning open-source software projects.",
            dashboard_url="https://bitcoindatalabs.org/oss-app-stats/",
            fact_rel_path="facts/leaderboards/oss_apps.json",
            published_at=published_at,
        ),
    }))

    # ── 3. DEEP DIVES REPORT CATALOG ──
    dd_entries = []
    for p in sorted((DEEP_DIVES / "analyses").glob("*/README.md")):
        slug = p.parent.name
        if slug.startswith("_"):
            continue
        lines = [l.strip() for l in p.read_text(encoding="utf-8", errors="ignore").splitlines() if l.strip()]
        title = scrub_text(lines[0].lstrip("# ").strip(), 160) if lines else slug
        summary_lines = [scrub_text(l.lstrip("> "), 240) for l in lines[1:5] if not l.startswith("![")]
        dd_entries.append({
            "slug": slug,
            "date": slug[:7],
            "title": title,
            "summary": " ".join(summary_lines)[:420],
            "url": f"https://bitcoindatalabs.org/deep-dives/analyses/{slug}/",
        })
    dd_entries.sort(key=lambda x: x["slug"], reverse=True)
    manifest_files.append(write_json("facts/reports/deep_dives.json", {
        "report_type": "deep_dives",
        "count": len(dd_entries),
        "analyses": dd_entries,
        "provenance": make_provenance(
            data_through=dd_entries[0]["date"] if dd_entries else "2026-12",
            definition="Published empirical investigations, incident audits, and plain-English explainers from Bitcoin Data Labs.",
            dashboard_url="https://bitcoindatalabs.org/deep-dives/",
            fact_rel_path="facts/reports/deep_dives.json",
            published_at=published_at,
        ),
    }))
    report_index_entries["deep_dives"] = [
        {"period": d["slug"], "label": d["title"], "url": d["url"], "path": "facts/reports/deep_dives.json"}
        for d in dd_entries
    ]

    # ── 4. RESEARCH PAPERS & EMPIRICAL STUDIES (6 arXiv cs.CR + Coldcard Forensics) ──
    manifest_files.append(write_json("facts/research/papers.json", {
        "count": len(PAPERS),
        "papers": PAPERS,
        "attribution": ATTRIBUTION,
        "provenance": make_provenance(
            data_through="2026-12-16",
            definition="Peer-accessible Bitcoin Data Labs arXiv cs.CR empirical security studies with canonical DOIs, explainer URLs, and BibTeX.",
            dashboard_url="https://bitcoindatalabs.org/research.html",
            fact_rel_path="facts/research/papers.json",
            published_at=published_at,
        ),
    }))

    # Study 1: ln-client-diversity
    cd_sup = load_json_file(GITHUB_ROOT / "ln-client-diversity/data/supporting_numbers.json")
    cd_cen = load_json_file(GITHUB_ROOT / "ln-client-diversity/data/client_census_monthly.json")
    manifest_files.append(write_json("facts/research/studies/ln-client-diversity.json", {
        "study": "ln-client-diversity",
        "paper": PAPERS[0],
        "data_cutoff": cd_sup.get("data_cutoff"),
        "summary": {
            "data": cd_sup.get("data"),
            "outage_summary": {
                "dark_rate_CLN": (cd_sup.get("outage") or {}).get("dark_rate_CLN"),
                "dark_rate_LND": (cd_sup.get("outage") or {}).get("dark_rate_LND"),
                "recovery_back_within_3_7_days": (cd_sup.get("outage") or {}).get("recovery_back_within_3_7_days"),
            },
        },
        "sections": {"outage": cd_sup.get("outage"), "hubs": cd_sup.get("hubs"), "census": cd_cen},
        "provenance": make_provenance(
            data_through=str(cd_sup.get("data_cutoff") or "2026-10-04"),
            definition="Empirical aggregates from arXiv:2610.20952 (857 gossip snapshots, 132,360 closes). Aggregates only — no individual node is named or ranked for vulnerability.",
            dashboard_url=PAPERS[0]["explainer_url"],
            fact_rel_path="facts/research/studies/ln-client-diversity.json",
            published_at=published_at,
        ),
    }))

    # Study 2: ln-upgrade-dynamics
    ud_sup = _clean_tex(load_json_file(GITHUB_ROOT / "ln-upgrade-dynamics/data/supporting_numbers.json"))
    ud_adv = load_json_file(GITHUB_ROOT / "ln-upgrade-dynamics/data/advisory_exposure.json")
    ud_pan = load_json_file(GITHUB_ROOT / "ln-upgrade-dynamics/data/panel_manifest.json")
    ud_keys = ["DataUsableDays", "DataFirstDay", "NLiveLndCutoff", "NAnchorClient", "PrecLND", "RecLND", "PrecCLN", "RecCLN", "CohortLLBatch", "CohortStillLLBatch", "PctCohortStillLLBatch", "CohortClnGossipd", "PctCohortStillClnGossipd"]
    manifest_files.append(write_json("facts/research/studies/ln-upgrade-dynamics.json", {
        "study": "ln-upgrade-dynamics",
        "paper": PAPERS[1],
        "summary": {"highlights": {k: ud_sup[k] for k in ud_keys if k in ud_sup}, "total_number_keys": len(ud_sup)},
        "sections": {"advisories": ud_adv, "panel": ud_pan, "all_numbers": ud_sup},
        "provenance": make_provenance(
            data_through="2026-10-13",
            definition="Empirical release-line inference and advisory patch-lag aggregates from arXiv:2610.30350 (814 daily snapshots, 12 disclosures).",
            dashboard_url=PAPERS[1]["explainer_url"],
            fact_rel_path="facts/research/studies/ln-upgrade-dynamics.json",
            published_at=published_at,
        ),
    }))

    # Study 3: ln-force-close-costs
    fc_man = load_json_file(GITHUB_ROOT / "ln-force-close-costs/data/snapshot_manifest.json")
    fc_sup = _clean_tex(load_json_file(GITHUB_ROOT / "ln-force-close-costs/data/supporting_numbers.json"))
    fc_bw = load_json_file(GITHUB_ROOT / "ln-force-close-costs/data/breach_wave.json")
    fc_pa = load_json_file(GITHUB_ROOT / "ln-force-close-costs/data/pre_anchor_2026.json")
    manifest_files.append(write_json("facts/research/studies/ln-force-close-costs.json", {
        "study": "ln-force-close-costs",
        "paper": PAPERS[2],
        "summary": {
            "cutoff_utc": fc_man.get("cutoff_utc"),
            "cutoff_height": fc_man.get("cutoff_height"),
            "counts": fc_man.get("counts"),
            "sample_metrics": {k: fc_sup[k] for k in sorted(fc_sup.keys()) if any(p in k for p in ("AllForce", "Anchors", "AnchorValue", "Htlc", "Spike", "Ratio"))},
        },
        "sections": {"breach_wave": fc_bw, "pre_anchor": fc_pa, "all_numbers": fc_sup},
        "provenance": make_provenance(
            data_through=str(fc_man.get("cutoff_utc") or "2026-10-31")[:10],
            definition="Empirical channel-close aggregates across 973,581 traced Lightning closes from arXiv:2611.16311.",
            dashboard_url=PAPERS[2]["explainer_url"],
            fact_rel_path="facts/research/studies/ln-force-close-costs.json",
            published_at=published_at,
        ),
    }))

    # Study 4: mempool-policy-adoption
    mp_reg = load_json_file(GITHUB_ROOT / "mempool-policy-adoption/data/policy_registry.json")
    mp_sup = _clean_tex(load_json_file(GITHUB_ROOT / "mempool-policy-adoption/data/supporting_numbers.json"))
    mp_nod = load_json_file(GITHUB_ROOT / "mempool-policy-adoption/data/node_adoption.json")
    manifest_files.append(write_json("facts/research/studies/mempool-policy-adoption.json", {
        "study": "mempool-policy-adoption",
        "paper": PAPERS[3],
        "summary": {
            "newest_core_tag": mp_reg.get("newest_tag"),
            "rule_count": len(mp_reg.get("rules") or []),
            "rules": mp_reg.get("rules"),
            "key_metrics": {k: mp_sup[k] for k in sorted(mp_sup.keys())[:30]},
        },
        "sections": {"rules": mp_reg, "nodes": mp_nod, "all_numbers": mp_sup},
        "provenance": make_provenance(
            data_through="2026-11-15",
            definition="Mempool policy adoption across 22 mining pools and reachable Bitcoin nodes from arXiv:2611.39760.",
            dashboard_url=PAPERS[3]["explainer_url"],
            fact_rel_path="facts/research/studies/mempool-policy-adoption.json",
            published_at=published_at,
        ),
    }))

    # Study 5: cold-storage-key-rotation
    kr_ev = load_json_file(GITHUB_ROOT / "cold-storage-key-rotation/data/events.json")
    kr_reg = load_json_file(GITHUB_ROOT / "cold-storage-key-rotation/data/headline_registered.json")
    kr_s1 = load_json_file(GITHUB_ROOT / "cold-storage-key-rotation/data/headline_shock1.json")
    kr_s3 = load_json_file(GITHUB_ROOT / "cold-storage-key-rotation/data/headline_shock3.json")
    manifest_files.append(write_json("facts/research/studies/cold-storage-key-rotation.json", {
        "study": "cold-storage-key-rotation",
        "paper": PAPERS[4],
        "summary": {"pin_tip": kr_ev.get("pin_tip"), "cut_date_utc": kr_ev.get("cut_date_utc"), "events": kr_ev.get("events")},
        "sections": {"events": kr_ev, "registered": kr_reg, "android_2013": kr_s1, "coldcard_2026": kr_s3},
        "provenance": make_provenance(
            data_through=str(kr_ev.get("cut_date_utc") or "2026-11-30")[:10],
            definition="Cold-storage key rotation dynamics after wallet vulnerability disclosures (2013-2026) from arXiv:2612.21075.",
            dashboard_url=PAPERS[4]["explainer_url"],
            fact_rel_path="facts/research/studies/cold-storage-key-rotation.json",
            published_at=published_at,
        ),
    }))

    # Study 6: pq-exposure-migration
    pq_man = load_json_file(GITHUB_ROOT / "pq-exposure-migration/data/stage00_manifest.json")
    pq_dec = load_json_file(GITHUB_ROOT / "pq-exposure-migration/data/stage06b_december_postcut.json")
    pq_ms = load_json_file(GITHUB_ROOT / "pq-exposure-migration/data/stage04_milestones.json")
    manifest_files.append(write_json("facts/research/studies/pq-exposure-migration.json", {
        "study": "pq-exposure-migration",
        "paper": PAPERS[5],
        "summary": {
            "pins": pq_man.get("pins"),
            "december_postcut_window": pq_dec.get("window"),
            "nov30_to_dec13_rotation": (pq_dec.get("deltas") or {}).get("nov30_to_dec13"),
        },
        "sections": {"december_rotation": pq_dec, "milestones": pq_ms},
        "provenance": make_provenance(
            data_through="2026-12-13",
            definition="Key-level Bitcoin post-quantum exposure and flows under BIP 362 (2009-2026) from arXiv:2612.26891.",
            dashboard_url=PAPERS[5]["explainer_url"],
            fact_rel_path="facts/research/studies/pq-exposure-migration.json",
            published_at=published_at,
        ),
    }))

    # Study 7: coldcard-forensics (aggregates only, zero victim PII)
    cc_dir = GITHUB_ROOT / "coldcard-rng-tracker/events/coldcard-2026/docs/data"
    cc_sum = load_json_file(cc_dir / "metrics_summary.json")
    cc_tl = load_json_file(cc_dir / "timeline.json")
    cc_src = load_json_file(cc_dir / "sources.json")
    manifest_files.append(write_json("facts/research/studies/coldcard-forensics.json", {
        "study": "coldcard-forensics",
        "title": "Coldcard Weak-RNG On-Chain Forensic Sweep Reconstruction (Aggregates Only)",
        "summary": cc_sum,
        "sections": {"timeline": cc_tl, "external_sources": cc_src},
        "provenance": make_provenance(
            data_through="2026-11-23",
            definition="Aggregate forensic sweep metrics for the July 30-31, 2026 Coldcard weak-RNG incident (1,383.75 BTC across 4,925 verified drained addresses; aggregates only, zero victim PII).",
            dashboard_url="https://bitcoindatalabs.org/key-rotation-data/events/coldcard-2026/docs/",
            fact_rel_path="facts/research/studies/coldcard-forensics.json",
            published_at=published_at,
        ),
    }))

    return manifest_files, {"ecosystem": eco_through, "oss_apps": oss_through, "research": "2026-12-16"}, report_index_entries
