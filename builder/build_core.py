"""Build Bitcoin Core dev metrics, leaderboards, reports, discussions, BIPs, funding, and contributor lookups."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import quote_plus

import duckdb

from common import (
    GITHUB_ROOT,
    is_bot,
    load_json_file,
    make_provenance,
    scrub_emails_recursive,
    scrub_text,
    shard_letter,
    write_json,
)


def _extract_github_login(raw_gh: Any) -> str | None:
    """Extract ONLY the plain GitHub username from either a plain string or a JSON profile blob (drops location/bio/email)."""
    if not raw_gh:
        return None
    if isinstance(raw_gh, dict):
        login = raw_gh.get("login") or raw_gh.get("username")
        return str(login).strip() if login and "@" not in str(login) else None
    s = str(raw_gh).strip()
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict):
                login = obj.get("login") or obj.get("username")
                return str(login).strip() if login and "@" not in str(login) else None
        except Exception:
            return None
    return s if s and "@" not in s else None

DEV_DATA = GITHUB_ROOT / "orange-dev-data"
DEV_TRACKER = GITHUB_ROOT / "orange-dev-tracker"
FUNDING_DATA = GITHUB_ROOT / "orange-funding-data"


def _compute_ytd_comparison(monthly_series: list[dict[str, Any]], value_key: str, data_through: str) -> dict[str, Any]:
    """Compare current-year YTD through `data_through` against same-date prior year."""
    cur_yr = int(data_through[:4])
    cur_md = data_through[5:10]
    cur_month_int = int(data_through[5:7])
    period_complete = cur_md == "12-31"
    cur_ym_cap = f"{cur_yr}-{cur_month_int:02d}"
    prev_ym_cap = f"{cur_yr - 1}-{cur_month_int:02d}"

    cur_sum = sum(r[value_key] for r in monthly_series if str(r["period"]).startswith(f"{cur_yr}-") and r["period"] <= cur_ym_cap)
    prev_same_sum = sum(r[value_key] for r in monthly_series if str(r["period"]).startswith(f"{cur_yr - 1}-") and r["period"] <= prev_ym_cap)
    prev_full_sum = sum(r[value_key] for r in monthly_series if str(r["period"]).startswith(f"{cur_yr - 1}-"))
    pct_vs_same = round((cur_sum - prev_same_sum) * 100.0 / prev_same_sum, 1) if prev_same_sum else None
    return {
        "current_year": cur_yr,
        "current_ytd": cur_sum,
        "prior_year": cur_yr - 1,
        "prior_year_same_months": prev_same_sum,
        "prior_year_full": prev_full_sum,
        "yoy_same_period_pct": pct_vs_same,
        "through_month": cur_ym_cap,
        "period_complete": period_complete,
    }


def build_core(published_at: str) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, Any]]:
    manifest_files: list[dict[str, Any]] = []
    report_index_entries: dict[str, Any] = {}
    con = duckdb.connect()

    prs_pq = str(DEV_DATA / "data/enriched/enriched_prs.parquet")
    commits_pq = str(DEV_DATA / "data/enriched/commits_resolved.parquet")
    reviews_pq = str(DEV_DATA / "data/enriched/enriched_reviews.parquet")
    reg_pq = str(DEV_DATA / "output/shared/contributors/registry_contributors.parquet")

    vital = load_json_file(DEV_DATA / "output/tracker/dashboard_vital_signs.json")
    data_through = str(vital.get("generated_at") or "2026-12-27")[:10]

    max_pr_date = con.execute(
        f"SELECT CAST(MAX(CAST(merged_at AS TIMESTAMP)) AS DATE)::VARCHAR FROM read_parquet('{prs_pq}') WHERE repository_name = 'bitcoin/bitcoin' AND merged_at IS NOT NULL"
    ).fetchone()[0]
    if max_pr_date and max_pr_date > data_through:
        data_through = max_pr_date

    # ── 1. METRICS: Core PRs Merged (monthly + yearly + exact same-date YTD comparison) ──
    pr_monthly_rows = con.execute(
        f"""
        SELECT strftime(CAST(merged_at AS TIMESTAMP), '%Y-%m') AS period,
               COUNT(*) AS merged_prs,
               COUNT(DISTINCT author) AS unique_authors,
               ROUND(MEDIAN(date_diff('second', CAST(created_at AS TIMESTAMP), CAST(merged_at AS TIMESTAMP)) / 86400.0), 2) AS median_ttm_days
        FROM read_parquet('{prs_pq}')
        WHERE repository_name = 'bitcoin/bitcoin' AND merged_at IS NOT NULL
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    pr_monthly = [
        {"period": r[0], "value": int(r[1]), "unique_authors": int(r[2]), "median_ttm_days": float(r[3]) if r[3] is not None else None}
        for r in pr_monthly_rows if r[0]
    ]
    pr_yearly_rows = con.execute(
        f"""
        SELECT strftime(CAST(merged_at AS TIMESTAMP), '%Y') AS period,
               COUNT(*) AS merged_prs,
               COUNT(DISTINCT author) AS unique_authors,
               ROUND(MEDIAN(date_diff('second', CAST(created_at AS TIMESTAMP), CAST(merged_at AS TIMESTAMP)) / 86400.0), 2) AS median_ttm_days
        FROM read_parquet('{prs_pq}')
        WHERE repository_name = 'bitcoin/bitcoin' AND merged_at IS NOT NULL
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    pr_yearly = [
        {"period": r[0], "value": int(r[1]), "unique_authors": int(r[2]), "median_ttm_days": float(r[3]) if r[3] is not None else None}
        for r in pr_yearly_rows if r[0]
    ]

    cur_yr = int(data_through[:4])
    cur_md = data_through[5:10]
    cur_ytd_exact = int(con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{prs_pq}') WHERE repository_name='bitcoin/bitcoin' AND merged_at IS NOT NULL AND CAST(merged_at AS DATE) >= '{cur_yr}-01-01' AND CAST(merged_at AS DATE) <= '{data_through}'"
    ).fetchone()[0])
    prior_same_day = int(con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{prs_pq}') WHERE repository_name='bitcoin/bitcoin' AND merged_at IS NOT NULL AND CAST(merged_at AS DATE) >= '{cur_yr - 1}-01-01' AND CAST(merged_at AS DATE) <= '{cur_yr - 1}-{cur_md}'"
    ).fetchone()[0])
    prior_full = int(con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{prs_pq}') WHERE repository_name='bitcoin/bitcoin' AND merged_at IS NOT NULL AND strftime(CAST(merged_at AS TIMESTAMP), '%Y') = '{cur_yr - 1}'"
    ).fetchone()[0])
    ytd_pct = round((cur_ytd_exact - prior_same_day) * 100.0 / prior_same_day, 1) if prior_same_day else None
    pr_ytd = {
        "current_year": cur_yr,
        "current_ytd": cur_ytd_exact,
        "current_through": data_through,
        "prior_year": cur_yr - 1,
        "prior_year_same_date": prior_same_day,
        "prior_year_full": prior_full,
        "yoy_same_date_pct": ytd_pct,
        "period_complete": cur_md == "12-31",
    }
    sign = "+" if (ytd_pct or 0) >= 0 else ""
    manifest_files.append(write_json("facts/metrics/core_prs_merged.json", {
        "metric_id": "core_prs_merged",
        "title": "Bitcoin Core Merged Pull Requests (bitcoin/bitcoin)",
        "unit": "PRs",
        "latest": pr_monthly[-1] if pr_monthly else None,
        "ytd_comparison": pr_ytd,
        "monthly": pr_monthly,
        "yearly": pr_yearly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="All merged PRs in bitcoin/bitcoin (merged_at IS NOT NULL); matches State of Bitcoin Core monthly report counts exactly.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/engineering.html",
            fact_rel_path="facts/metrics/core_prs_merged.json",
            period_complete=pr_ytd["period_complete"],
            quotable=f"Bitcoin Core merged {cur_ytd_exact:,} PRs through {data_through} ({sign}{ytd_pct}% vs. {prior_same_day:,} over the same window in {cur_yr - 1}; full {cur_yr - 1} total: {prior_full:,}). Source: Bitcoin Data Labs (bitcoindatalabs.org).",
            published_at=published_at,
        ),
    }))

    ttm_monthly = [{"period": r["period"], "value": r["median_ttm_days"], "merged_prs": r["value"]} for r in pr_monthly if r["median_ttm_days"] is not None]
    ttm_yearly = [{"period": r["period"], "value": r["median_ttm_days"], "merged_prs": r["value"]} for r in pr_yearly if r["median_ttm_days"] is not None]
    manifest_files.append(write_json("facts/metrics/core_ttm_p50.json", {
        "metric_id": "core_ttm_p50",
        "title": "Bitcoin Core Median PR Time-to-Merge",
        "unit": "days",
        "latest": ttm_monthly[-1] if ttm_monthly else None,
        "monthly": ttm_monthly,
        "yearly": ttm_yearly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Median calendar days from PR created_at to merged_at in bitcoin/bitcoin.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/engineering.html",
            fact_rel_path="facts/metrics/core_ttm_p50.json",
            period_complete=pr_ytd["period_complete"],
            published_at=published_at,
        ),
    }))

    # ── 2. METRICS: Core Non-Merge Authored Commits ──
    comm_monthly_rows = con.execute(
        f"""
        SELECT printf('%04d-%02d', year, month) AS period,
               COUNT(*) AS commits,
               COUNT(DISTINCT canonical_id) AS unique_authors
        FROM read_parquet('{commits_pq}')
        WHERE repository_name = 'bitcoin/bitcoin' AND COALESCE(is_merge, false) = false
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    comm_monthly = [{"period": r[0], "value": int(r[1]), "unique_authors": int(r[2])} for r in comm_monthly_rows]
    comm_yearly_rows = con.execute(
        f"""
        SELECT CAST(year AS VARCHAR) AS period,
               COUNT(*) AS commits,
               COUNT(DISTINCT canonical_id) AS unique_authors
        FROM read_parquet('{commits_pq}')
        WHERE repository_name = 'bitcoin/bitcoin' AND COALESCE(is_merge, false) = false
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    comm_yearly = [{"period": r[0], "value": int(r[1]), "unique_authors": int(r[2])} for r in comm_yearly_rows]
    comm_ytd = _compute_ytd_comparison(comm_monthly, "value", data_through)
    manifest_files.append(write_json("facts/metrics/core_commits.json", {
        "metric_id": "core_commits",
        "title": "Bitcoin Core Authored Commits (Non-Merge)",
        "unit": "commits",
        "latest": comm_monthly[-1] if comm_monthly else None,
        "ytd_comparison": comm_ytd,
        "monthly": comm_monthly,
        "yearly": comm_yearly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Non-merge authored commits in bitcoin/bitcoin (is_merge = false).",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/",
            fact_rel_path="facts/metrics/core_commits.json",
            period_complete=comm_ytd["period_complete"],
            published_at=published_at,
        ),
    }))

    # ── 3. METRICS: Monthly Active Reviewers & Review Events (human-filtered) ──
    rev_monthly_rows = con.execute(
        f"""
        SELECT strftime(CAST(timestamp AS TIMESTAMP), '%Y-%m') AS period,
               COUNT(*) AS review_events,
               COUNT(DISTINCT uuid) AS active_reviewers
        FROM read_parquet('{reviews_pq}')
        WHERE repository_name = 'bitcoin/bitcoin'
          AND event_type IN ('reviewed', 'commented')
          AND lower(COALESCE("user", '')) NOT LIKE '%[bot]%'
          AND lower(COALESCE("user", '')) NOT LIKE '%drahtbot%'
        GROUP BY 1
        ORDER BY 1 ASC
        """
    ).fetchall()
    rev_monthly = [
        {"period": r[0], "value": int(r[2]), "review_events": int(r[1])}
        for r in rev_monthly_rows if r[0]
    ]
    manifest_files.append(write_json("facts/metrics/core_active_reviewers.json", {
        "metric_id": "core_active_reviewers",
        "title": "Bitcoin Core Monthly Active Human Reviewers & Review Events",
        "unit": "reviewers",
        "latest": rev_monthly[-1] if rev_monthly else None,
        "monthly": rev_monthly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Distinct human GitHub reviewers (event_type IN ('reviewed','commented'), bots including DrahtBot excluded) in bitcoin/bitcoin.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/engineering.html",
            fact_rel_path="facts/metrics/core_active_reviewers.json",
            period_complete=False,
            published_at=published_at,
        ),
    }))

    # ── 4. METRICS: Open Backlog, Bus Factor, Sponsorship Share, Aggregate Geo (k>=5), Knots, Releases ──
    latest_mbr = load_json_file(DEV_TRACKER / "data/monthly_snapshots/latest.json")
    mbr_months = latest_mbr.get("months") or []
    mbr_metrics = latest_mbr.get("metrics") or {}
    open_series = []
    if isinstance(mbr_metrics, dict):
        open_vals = mbr_metrics.get("open") or mbr_metrics.get("open_prs") or []
        if isinstance(open_vals, list) and len(open_vals) == len(mbr_months):
            open_series = [{"period": m, "value": v} for m, v in zip(mbr_months, open_vals)]
    manifest_files.append(write_json("facts/metrics/core_open_backlog.json", {
        "metric_id": "core_open_backlog",
        "title": "Bitcoin Core Open PR Backlog (Month-End)",
        "unit": "open PRs",
        "latest": open_series[-1] if open_series else None,
        "monthly": open_series,
        "provenance": make_provenance(
            data_through=str(latest_mbr.get("data_through") or data_through),
            definition="Open pull request count at month-end in bitcoin/bitcoin from State of Bitcoin Core monthly snapshots.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/reports.html",
            fact_rel_path="facts/metrics/core_open_backlog.json",
            period_complete=True,
            published_at=published_at,
        ),
    }))

    bf = load_json_file(DEV_DATA / "output/tracker/stats_bus_factor.json")
    bf_hist = bf.get("historical") or {}
    bf_yearly = [
        {"period": str(y), "value": v, "total_contributors": tc}
        for y, v, tc in zip(
            bf_hist.get("xAxis") or [],
            bf_hist.get("bus_factor") or [],
            bf_hist.get("total_contributors") or [],
        )
    ]
    bf_hl = bf.get("headline") or {}
    manifest_files.append(write_json("facts/metrics/core_bus_factor.json", {
        "metric_id": "core_bus_factor",
        "title": "Bitcoin Core Bus Factor (Minimum Authors for 50% of Commits)",
        "unit": "contributors",
        "headline": bf_hl,
        "latest": bf_yearly[-1] if bf_yearly else None,
        "yearly": bf_yearly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Minimum number of authors accounting for 50% of non-merge authored commits in bitcoin/bitcoin.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/health.html",
            fact_rel_path="facts/metrics/core_bus_factor.json",
            quotable=f"Bitcoin Core's trailing 12-month bus factor is {bf_hl.get('bus_factor')} contributors ({bf_hl.get('period')}). Source: Bitcoin Data Labs (bitcoindatalabs.org).",
            published_at=published_at,
        ),
    }))

    corp = load_json_file(DEV_DATA / "output/tracker/stats_corporate.json")
    corp_years = corp.get("xAxis") or []
    corp_series = corp.get("series") or []
    corp_yearly = []
    for i, yr in enumerate(corp_years):
        row: dict[str, Any] = {"period": str(yr)}
        for s in corp_series:
            name = str(s.get("name") or "")
            vals = s.get("data") or []
            if i < len(vals):
                key = "sponsored_pct" if "sponsor" in name.lower() else ("independent_pct" if "indep" in name.lower() else name.lower().replace(" ", "_"))
                row[key] = round(float(vals[i]), 2)
        row["value"] = row.get("sponsored_pct")
        corp_yearly.append(row)
    manifest_files.append(write_json("facts/metrics/core_sponsorship_share.json", {
        "metric_id": "core_sponsorship_share",
        "title": "Bitcoin Core Commit Share: Sponsored vs. Independent Contributors",
        "unit": "percent",
        "latest": corp_yearly[-1] if corp_yearly else None,
        "yearly": corp_yearly,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Share (%) of bitcoin/bitcoin authored commits from grant/company-sponsored vs. independent/hobbyist contributors.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/health.html",
            fact_rel_path="facts/metrics/core_sponsorship_share.json",
            published_at=published_at,
        ),
    }))

    # Privacy-safe aggregate geography ONLY (k >= 5 suppression, ZERO per-person data!)
    geo_raw = load_json_file(DEV_DATA / "output/tracker/stats_geography.json")
    geo_countries = [
        {
            "country": c.get("name"),
            "iso2": c.get("iso2"),
            "macro_region": c.get("macro_region"),
            "contributors": int(c.get("value") or 0),
            "active_devs": int(c.get("active_devs") or 0),
            "authored_commits": int(c.get("authored_commits") or 0),
        }
        for c in (geo_raw.get("data") or [])
        if int(c.get("value") or 0) >= 5
    ]
    by_region: dict[str, dict[str, int]] = defaultdict(lambda: {"contributors": 0, "active_devs": 0, "authored_commits": 0})
    for c in geo_countries:
        reg = str(c["macro_region"] or "Other")
        by_region[reg]["contributors"] += c["contributors"]
        by_region[reg]["active_devs"] += c["active_devs"]
        by_region[reg]["authored_commits"] += c["authored_commits"]
    regions_list = sorted(
        [{"region": k, **v} for k, v in by_region.items()],
        key=lambda x: -x["contributors"],
    )
    manifest_files.append(write_json("facts/metrics/core_geography_regions.json", {
        "metric_id": "core_geography_regions",
        "title": "Bitcoin Core Contributor Geographic Distribution (Aggregates Only, k >= 5)",
        "unit": "contributors",
        "regions": regions_list,
        "countries": geo_countries,
        "coverage": geo_raw.get("coverage"),
        "provenance": make_provenance(
            data_through=data_through,
            definition="Aggregate geographic distribution of Bitcoin Core contributors inferred from public profiles/timezones. Countries with <5 contributors are suppressed; per-person location data is intentionally not published.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/health.html",
            fact_rel_path="facts/metrics/core_geography_regions.json",
            caveats=["Aggregate counts only (k >= 5 minimum group size); no individual developer locations are exposed."],
            published_at=published_at,
        ),
    }))

    knots = scrub_emails_recursive(load_json_file(DEV_DATA / "output/lab/knots_comparison.json"))
    k_div = knots.get("divergence") or {}
    k_ov = knots.get("overlap") or {}
    manifest_files.append(write_json("facts/metrics/core_knots_divergence.json", {
        "metric_id": "core_knots_divergence",
        "title": "Bitcoin Core vs. Bitcoin Knots Codebase Comparison",
        "unit": "commits",
        "metadata": knots.get("metadata"),
        "hygiene": knots.get("hygiene"),
        "divergence": {
            "commits_core_ahead": k_div.get("commits_core_ahead"),
            "commits_knots_ahead": k_div.get("commits_knots_ahead"),
            "diff_shortstat": k_div.get("diff_shortstat"),
            "top_dirstat": (k_div.get("dirstat") or [])[:12] if isinstance(k_div.get("dirstat"), list) else k_div.get("dirstat"),
        },
        "overlap": {
            k: (len(v) if isinstance(v, list) and len(v) > 15 else v)
            for k, v in k_ov.items()
        } if isinstance(k_ov, dict) else k_ov,
        "trend": (knots.get("trend") or [])[-24:] if isinstance(knots.get("trend"), list) else None,
        "provenance": make_provenance(
            data_through=str((knots.get("metadata") or {}).get("generated_at") or data_through)[:10],
            definition="Commit overlap, hygiene, and divergence metrics comparing Bitcoin Core master vs. Bitcoin Knots.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/lab/knots/",
            fact_rel_path="facts/metrics/core_knots_divergence.json",
            published_at=published_at,
        ),
    }))

    releases_raw = load_json_file(DEV_DATA / "output/tracker/releases.json")
    releases_compact = [
        {
            "version": r.get("version"),
            "status": r.get("status"),
            "last_active_date": r.get("last_active_date"),
            "total_prs_in_release": r.get("total_prs_in_release"),
            "summary": scrub_text(r.get("release_summary") or r.get("summary"), 350),
            "highlights": [scrub_text(h, 180) for h in (r.get("highlights") or [])[:5]] if isinstance(r.get("highlights"), list) else [],
        }
        for r in releases_raw[:35]
    ]
    tracking_raw = load_json_file(DEV_DATA / "output/tracker/tracking_issues.json")
    tracking_compact = [
        {
            "issue_id": t.get("issue_id"),
            "project_name": t.get("project_name"),
            "category": t.get("category"),
            "champion": t.get("champion"),
            "bip": t.get("bip"),
            "title": scrub_text(t.get("title"), 180),
            "description": scrub_text(t.get("description"), 280),
            "url": t.get("url"),
            "created_at": t.get("created_at"),
            "updated_at": t.get("updated_at"),
        }
        for t in tracking_raw
    ]
    manifest_files.append(write_json("facts/metrics/core_releases.json", {
        "metric_id": "core_releases",
        "title": "Bitcoin Core Releases & Active Tracking Initiatives",
        "unit": "releases",
        "total_releases": len(releases_raw),
        "recent_releases": releases_compact,
        "tracking_issues": tracking_compact,
        "vital_signs": vital,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Bitcoin Core release history, PR counts per release, and active multi-PR tracking issues.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/releases.html",
            fact_rel_path="facts/metrics/core_releases.json",
            published_at=published_at,
        ),
    }))

    # ── 5. LEADERBOARDS: Contributors (Commits, PRs, Reviewers, Maintainers) ──
    reg_rows = con.execute(
        f"SELECT uuid, display_name, github FROM read_parquet('{reg_pq}')"
    ).fetchall()
    cid_info: dict[str, dict[str, Any]] = {}
    for uid, dname, gh in reg_rows:
        gh_login = _extract_github_login(gh)
        cid_info[str(uid)] = {"name": dname or gh_login or uid, "github": gh_login}

    commit_boards: dict[str, list[dict[str, Any]]] = {}
    for label, where_yr in [
        (f"{cur_yr}_ytd", f"AND year = {cur_yr}"),
        (str(cur_yr - 1), f"AND year = {cur_yr - 1}"),
        (str(cur_yr - 2), f"AND year = {cur_yr - 2}"),
        ("all_time", ""),
    ]:
        rows = con.execute(
            f"""
            SELECT canonical_id, MAX(canonical_name) AS cname,
                   COUNT(*) AS commits,
                   SUM(COALESCE(additions, 0)) AS additions,
                   SUM(COALESCE(deletions, 0)) AS deletions,
                   MAX(sponsor_name) AS sponsor
            FROM read_parquet('{commits_pq}')
            WHERE repository_name = 'bitcoin/bitcoin'
              AND COALESCE(is_merge, false) = false
              AND canonical_id IS NOT NULL
              {where_yr}
            GROUP BY canonical_id
            ORDER BY commits DESC
            LIMIT 80
            """
        ).fetchall()
        cleaned = []
        for cid, cname, cnt, adds, dels, spon in rows:
            info = cid_info.get(str(cid), {})
            disp = scrub_text(info.get("name") or cname or str(cid), 80)
            gh = info.get("github")
            if is_bot(disp) or is_bot(gh):
                continue
            cleaned.append({
                "rank": len(cleaned) + 1,
                "name": disp,
                "github": gh,
                "authored_commits": int(cnt),
                "additions": int(adds or 0),
                "deletions": int(dels or 0),
                "sponsor": spon,
            })
            if len(cleaned) >= 50:
                break
        commit_boards[label] = cleaned

    manifest_files.append(write_json("facts/leaderboards/core_contributors_commits.json", {
        "board": "core_contributors_commits",
        "title": "Top Bitcoin Core Contributors by Authored Commits (Non-Merge, Bots Excluded)",
        "default_period": f"{cur_yr}_ytd",
        "available_periods": list(commit_boards.keys()),
        "periods": commit_boards,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Ranked by non-merge authored commits in bitcoin/bitcoin (is_merge = false, bots excluded). Merge commits by maintainers are counted separately in core_maintainers.",
            dashboard_url="https://network.bitcoindatalabs.org/contributors.html",
            fact_rel_path="facts/leaderboards/core_contributors_commits.json",
            period_complete=pr_ytd["period_complete"],
            published_at=published_at,
        ),
    }))

    pr_boards: dict[str, list[dict[str, Any]]] = {}
    for label, where_yr in [
        (f"{cur_yr}_ytd", f"AND strftime(CAST(merged_at AS TIMESTAMP), '%Y') = '{cur_yr}'"),
        (str(cur_yr - 1), f"AND strftime(CAST(merged_at AS TIMESTAMP), '%Y') = '{cur_yr - 1}'"),
        (str(cur_yr - 2), f"AND strftime(CAST(merged_at AS TIMESTAMP), '%Y') = '{cur_yr - 2}'"),
        ("all_time", ""),
    ]:
        rows = con.execute(
            f"""
            SELECT COALESCE(uuid, author) AS cid, MAX(author) AS gh_author,
                   COUNT(*) AS merged_prs
            FROM read_parquet('{prs_pq}')
            WHERE repository_name = 'bitcoin/bitcoin'
              AND merged_at IS NOT NULL
              {where_yr}
            GROUP BY 1
            ORDER BY merged_prs DESC
            LIMIT 80
            """
        ).fetchall()
        cleaned = []
        for cid, gh_author, cnt in rows:
            info = cid_info.get(str(cid), {})
            disp = scrub_text(info.get("name") or gh_author or str(cid), 80)
            gh = info.get("github") or gh_author
            if is_bot(disp) or is_bot(gh):
                continue
            cleaned.append({
                "rank": len(cleaned) + 1,
                "name": disp,
                "github": gh,
                "merged_prs": int(cnt),
            })
            if len(cleaned) >= 50:
                break
        pr_boards[label] = cleaned

    manifest_files.append(write_json("facts/leaderboards/core_contributors_prs.json", {
        "board": "core_contributors_prs",
        "title": "Top Bitcoin Core Contributors by Merged PRs (bitcoin/bitcoin, Bots Excluded)",
        "default_period": f"{cur_yr}_ytd",
        "available_periods": list(pr_boards.keys()),
        "periods": pr_boards,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Ranked by merged pull requests authored in bitcoin/bitcoin (merged_at IS NOT NULL, bots excluded).",
            dashboard_url="https://network.bitcoindatalabs.org/contributors.html",
            fact_rel_path="facts/leaderboards/core_contributors_prs.json",
            period_complete=pr_ytd["period_complete"],
            published_at=published_at,
        ),
    }))

    rev_boards: dict[str, list[dict[str, Any]]] = {}
    for label, where_yr in [
        (f"{cur_yr}_ytd", f"AND strftime(CAST(timestamp AS TIMESTAMP), '%Y') = '{cur_yr}'"),
        (str(cur_yr - 1), f"AND strftime(CAST(timestamp AS TIMESTAMP), '%Y') = '{cur_yr - 1}'"),
        (str(cur_yr - 2), f"AND strftime(CAST(timestamp AS TIMESTAMP), '%Y') = '{cur_yr - 2}'"),
        ("all_time", ""),
    ]:
        rows = con.execute(
            f"""
            SELECT COALESCE(uuid, "user") AS cid, MAX("user") AS gh_user,
                   COUNT(*) AS review_events,
                   COUNT(DISTINCT pr_number) AS unique_prs_reviewed
            FROM read_parquet('{reviews_pq}')
            WHERE repository_name = 'bitcoin/bitcoin'
              AND event_type IN ('reviewed', 'commented')
              {where_yr}
            GROUP BY 1
            ORDER BY review_events DESC
            LIMIT 80
            """
        ).fetchall()
        cleaned = []
        for cid, gh_user, ev_cnt, pr_cnt in rows:
            info = cid_info.get(str(cid), {})
            disp = scrub_text(info.get("name") or gh_user or str(cid), 80)
            gh = info.get("github") or gh_user
            if is_bot(disp) or is_bot(gh):
                continue
            cleaned.append({
                "rank": len(cleaned) + 1,
                "name": disp,
                "github": gh,
                "review_events": int(ev_cnt),
                "unique_prs_reviewed": int(pr_cnt),
            })
            if len(cleaned) >= 50:
                break
        rev_boards[label] = cleaned

    manifest_files.append(write_json("facts/leaderboards/core_reviewers.json", {
        "board": "core_reviewers",
        "title": "Top Bitcoin Core Human Reviewers (bitcoin/bitcoin, Bots Excluded)",
        "default_period": f"{cur_yr}_ytd",
        "available_periods": list(rev_boards.keys()),
        "periods": rev_boards,
        "provenance": make_provenance(
            data_through=data_through,
            definition="Ranked by GitHub review & comment events on bitcoin/bitcoin PRs (event_type IN ('reviewed','commented'), bots including DrahtBot excluded).",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/engineering.html",
            fact_rel_path="facts/leaderboards/core_reviewers.json",
            period_complete=pr_ytd["period_complete"],
            published_at=published_at,
        ),
    }))

    maint_doc = load_json_file(DEV_DATA / "output/shared/maintainers/stats_maintainers.json")
    maint_rows = []
    for idx, m in enumerate(maint_doc.get("maintainers") or [], 1):
        maint_rows.append({
            "rank": idx,
            "name": scrub_text(m.get("name") or m.get("id"), 80),
            "status": m.get("status"),
            "type": m.get("type"),
            "sponsor": m.get("sponsor"),
            "active_years": m.get("active_years"),
            "merges": m.get("merges"),
            "authored_commits": m.get("authored_commits"),
        })
    active_maint = [m for m in maint_rows if str(m.get("status", "")).lower() == "active"]
    manifest_files.append(write_json("facts/leaderboards/core_maintainers.json", {
        "board": "core_maintainers",
        "title": "Bitcoin Core Maintainers (Active & All-Time, With Sponsor Attribution)",
        "default_period": "active",
        "available_periods": ["active", "all_time"],
        "summary": {
            "active": maint_doc.get("active"),
            "all_time": maint_doc.get("all_time"),
        },
        "periods": {
            "active": active_maint,
            "all_time": maint_rows,
        },
        "provenance": make_provenance(
            data_through=data_through,
            definition="Bitcoin Core commit-access maintainers tracked from git merge history and public sponsor disclosures. Note: Bitcoin Core maintainers operate under peer-ACK review consensus; merge counts reflect gatekeeping workload, not unilateral authority.",
            dashboard_url="https://network.bitcoindatalabs.org/maintainers.html",
            fact_rel_path="facts/leaderboards/core_maintainers.json",
            published_at=published_at,
        ),
    }))

    # ── 6. REPORTS: TWIB (30+ weeks) + State of Bitcoin Core Monthly ──
    twib_idx_raw = load_json_file(DEV_DATA / "output/twib/data/archive_index.json")
    twib_periods = []
    for entry in twib_idx_raw:
        dt = str(entry.get("date"))
        fpath = DEV_DATA / "output/twib/data" / str(entry.get("file"))
        if not fpath.is_file():
            continue
        raw = load_json_file(fpath)
        hook = raw.get("social_hook") or {}
        mtg = raw.get("meeting") or {}
        cats = raw.get("categories") or {}
        merged_highlights = []
        merged_cats = cats.get("merged") if isinstance(cats, dict) else None
        if isinstance(merged_cats, dict):
            for cat_name, items in merged_cats.items():
                for pr in (items if isinstance(items, list) else [])[:4]:
                    if isinstance(pr, dict):
                        merged_highlights.append({
                            "category": cat_name,
                            "pr_number": pr.get("pr_number") or pr.get("number"),
                            "title": scrub_text(pr.get("title"), 160),
                            "author": pr.get("author"),
                            "summary": scrub_text(pr.get("summary") or pr.get("one_liner"), 200),
                            "url": pr.get("url") or pr.get("html_url"),
                        })
        disc_clean = [
            {
                "source": d.get("source"),
                "subject": scrub_text(d.get("subject"), 160),
                "author": scrub_text(d.get("author"), 80),
                "message_count": d.get("message_count"),
                "summary": scrub_text(d.get("summary"), 240),
                "link": d.get("link"),
            }
            for d in (raw.get("discussions") or [])[:8]
            if isinstance(d, dict)
        ]
        twib_payload = {
            "report_type": "twib",
            "period": dt,
            "start_date": raw.get("start_date"),
            "end_date": raw.get("end_date"),
            "stats": raw.get("stats"),
            "previous_stats": raw.get("previous_stats"),
            "headline": scrub_text(hook.get("headline"), 220),
            "bullets": [scrub_text(b, 220) for b in (hook.get("bullets") or [])[:6]],
            "tldr": [scrub_text(t, 360) for t in (raw.get("tldr") or [])[:5]],
            "merged_highlights": merged_highlights[:18],
            "discussions": disc_clean,
            "shoutouts": raw.get("shoutouts"),
            "meeting": {
                "date": mtg.get("date"),
                "url": mtg.get("url"),
                "participant_count": mtg.get("participant_count"),
                "key_participants": (mtg.get("key_participants") or [])[:10],
                "topics_discussed": [scrub_text(x, 180) for x in (mtg.get("topics_discussed") or [])[:8]],
                "decisions_made": [scrub_text(x, 180) for x in (mtg.get("decisions_made") or [])[:6]],
            } if isinstance(mtg, dict) and mtg else None,
            "provenance": make_provenance(
                data_through=str(raw.get("end_date") or dt),
                definition="Weekly Bitcoin Core development digest combining verified GitHub PR/review counts with AI-generated editorial summaries (tldr/bullets/meeting synopsis). Verify direct quotes against linked GitHub PRs and primary IRC logs.",
                dashboard_url="https://twib.bitcoindatalabs.org/",
                fact_rel_path=f"facts/reports/twib/{dt}.json",
                period_complete=True,
                summary_origin="ai_summarized",
                primary_source_url=(mtg.get("url") if isinstance(mtg, dict) else None) or "https://github.com/bitcoin/bitcoin/pulls?q=is%3Apr+is%3Amerged",
                caveats=["Headline, TLDR bullets, and meeting synopsis are AI-summarized from primary GitHub PRs and IRC logs; numeric stats are deterministic counts."],
                published_at=published_at,
            ),
        }
        manifest_files.append(write_json(f"facts/reports/twib/{dt}.json", twib_payload))
        twib_periods.append({
            "period": dt,
            "label": f"{raw.get('start_date')} to {raw.get('end_date')}",
            "headline": twib_payload["headline"],
            "merged_prs": (raw.get("stats") or {}).get("total_merged"),
            "path": f"facts/reports/twib/{dt}.json",
        })
    report_index_entries["twib"] = twib_periods

    mbr_manifest = load_json_file(DEV_TRACKER / "data/monthly_snapshots/manifest.json")
    mbr_periods = []
    for entry in mbr_manifest:
        mo = str(entry.get("month"))
        fpath = DEV_TRACKER / f"data/monthly_snapshots/monthly_{mo.replace('-', '')}.json"
        if not fpath.is_file():
            continue
        snap = load_json_file(fpath)
        mbr_payload = {
            "report_type": "core_monthly",
            "period": mo,
            "label": entry.get("name") or snap.get("target_month_formatted"),
            "data_through": snap.get("data_through"),
            "pdf_url": entry.get("pdf"),
            "headline": snap.get("headline"),
            "kpis": snap.get("kpis"),
            "scorecard": snap.get("scorecard"),
            "shipped": snap.get("shipped"),
            "roadmap": snap.get("roadmap"),
            "people": snap.get("people"),
            "frontier": snap.get("frontier"),
            "provenance": make_provenance(
                data_through=str(snap.get("data_through") or data_through),
                definition="Monthly State of Bitcoin Core intelligence report with 12-month trailing distributions, MoM/YoY deltas, shipped PR highlights, and reviewer concentration.",
                dashboard_url="https://orange-dev.bitcoindatalabs.org/reports.html",
                fact_rel_path=f"facts/reports/core_monthly/{mo}.json",
                period_complete=True,
                summary_origin="empirical",
                published_at=published_at,
            ),
        }
        manifest_files.append(write_json(f"facts/reports/core_monthly/{mo}.json", mbr_payload))
        mbr_periods.append({
            "period": mo,
            "label": mbr_payload["label"],
            "headline": (snap.get("headline") or {}).get("title") if isinstance(snap.get("headline"), dict) else None,
            "pdf_url": entry.get("pdf"),
            "path": f"facts/reports/core_monthly/{mo}.json",
        })
    report_index_entries["core_monthly"] = mbr_periods

    # ── 7. LOOKUPS: BIPs, Funding, Discussions, Contributors (27 shards) ──
    bips_raw = load_json_file(DEV_DATA / "output/tracker/bips_ui.json")
    bip_status_counts = [{"status": k, "count": v} for k, v in Counter(str(b.get("status") or "Unknown") for b in bips_raw).most_common()]
    bips_clean = [
        {
            "bip_id": str(b.get("bip_id")),
            "title": scrub_text(b.get("title"), 180),
            "status": b.get("status"),
            "theme": b.get("theme"),
            "maturity_score": b.get("maturity_score"),
            "social_mention_count": b.get("social_mention_count"),
            "revision_count": b.get("revision_count"),
            "code_mention_count": b.get("code_mention_count"),
            "authors": scrub_text(b.get("authors"), 220),
        }
        for b in bips_raw
    ]
    bips_clean.sort(
        key=lambda b: (int(b["bip_id"]) if b["bip_id"].isdigit() else 999999, b["bip_id"])
    )
    manifest_files.append(write_json("facts/lookups/bips.json", {
        "total_bips": len(bips_clean),
        "status_breakdown": bip_status_counts,
        "bips": bips_clean,
        "provenance": make_provenance(
            data_through=data_through,
            definition="All Bitcoin Improvement Proposals (BIPs) indexed from bitcoin/bips with maturity scores, revisions, and social/code mentions.",
            dashboard_url="https://orange-dev.bitcoindatalabs.org/lab/bips/",
            fact_rel_path="facts/lookups/bips.json",
            published_at=published_at,
        ),
    }))

    fund_raw = load_json_file(FUNDING_DATA / "data/enriched/sponsors_merged.json")
    spon_stats = load_json_file(DEV_TRACKER / "lab/sponsorship/data/sponsorship_stats.json")
    sankey_maint = load_json_file(DEV_DATA / "output/network/sankey_maintainers.json")
    spon_clean = [
        {
            "id": s.get("id"),
            "name": s.get("name"),
            "type": s.get("type"),
            "website": s.get("website"),
            "description": scrub_text(s.get("description"), 220),
            "developer_count": s.get("developer_count"),
        }
        for s in (fund_raw.get("sponsors") or [])
    ]
    funded_devs_clean = [
        {
            "canonical_name": scrub_text(d.get("canonical_name"), 80),
            "github": d.get("github"),
            "grants": d.get("grants"),
        }
        for d in (fund_raw.get("sponsored_developers") or [])
    ]
    dev_sponsors_map: dict[str, list[str]] = {}
    for d in funded_devs_clean:
        gh = str(d.get("github") or "").strip().lower()
        grants = d.get("grants") or []
        names = sorted({str(g.get("sponsor") or g.get("sponsor_id") or "") for g in grants if isinstance(g, dict) and (g.get("sponsor") or g.get("sponsor_id"))})
        if gh and names:
            dev_sponsors_map[gh] = names

    spon_focus_summary = [
        {
            "id": sp.get("id"),
            "name": sp.get("name"),
            "type": sp.get("type"),
            "website": sp.get("website"),
            "funded_core_devs_count": len(sp.get("funded_devs") or []),
            "total_core_commits": sum(int(fd.get("total_commits") or 0) for fd in (sp.get("funded_devs") or [])),
            "top_devs": [
                {"name": fd.get("name"), "github": fd.get("github"), "is_maintainer": fd.get("is_maintainer"), "total_commits": fd.get("total_commits")}
                for fd in sorted(sp.get("funded_devs") or [], key=lambda x: -(x.get("total_commits") or 0))[:8]
            ],
        }
        for sp in (spon_stats.get("sponsors") or [])
    ]
    manifest_files.append(write_json("facts/lookups/funding.json", {
        "last_updated": fund_raw.get("_last_updated"),
        "total_sponsors": len(spon_clean),
        "total_sponsored_developers": len(funded_devs_clean),
        "sponsors": spon_clean,
        "core_sponsor_focus": spon_focus_summary,
        "sponsored_developers": funded_devs_clean,
        "maintainer_sankey_1yr": (sankey_maint.get("periods") or {}).get("1yr"),
        "provenance": make_provenance(
            data_through=str(fund_raw.get("_last_updated") or data_through)[:10],
            definition="Publicly disclosed Bitcoin open-source developer grants, sponsors, and mapped Bitcoin Core commit activity.",
            dashboard_url="https://bitcoindatalabs.org/orange-funding-explorer/dashboard.html",
            fact_rel_path="facts/lookups/funding.json",
            published_at=published_at,
        ),
    }))
    spon_lb = sorted(
        spon_focus_summary,
        key=lambda x: (-x["funded_core_devs_count"], -x["total_core_commits"]),
    )
    for idx, row in enumerate(spon_lb, 1):
        row["rank"] = idx
    manifest_files.append(write_json("facts/leaderboards/developer_sponsors.json", {
        "board": "developer_sponsors",
        "title": "Top Bitcoin Core Developer Funding Organizations",
        "default_period": "all_time",
        "available_periods": ["all_time"],
        "periods": {"all_time": spon_lb},
        "provenance": make_provenance(
            data_through=str(fund_raw.get("_last_updated") or data_through)[:10],
            definition="Funding organizations ranked by publicly disclosed Bitcoin Core grantees and mapped Core commits.",
            dashboard_url="https://bitcoindatalabs.org/orange-funding-explorer/dashboard.html",
            fact_rel_path="facts/leaderboards/developer_sponsors.json",
            published_at=published_at,
        ),
    }))

    meetings_raw = load_json_file(DEV_DATA / "output/twib/data/meetings.json")
    meetings_clean = [
        {
            "date": m.get("date"),
            "url": m.get("url"),
            "participant_count": m.get("participant_count"),
            "key_participants": (m.get("key_participants") or [])[:10],
            "topics_discussed": [scrub_text(t, 180) for t in (m.get("topics_discussed") or [])[:8]],
            "decisions_made": [scrub_text(d, 180) for d in (m.get("decisions_made") or [])[:6]],
            "action_items": [scrub_text(a, 160) for a in (m.get("action_items") or [])[:5]],
        }
        for m in meetings_raw
    ]
    pulse_raw = load_json_file(DEV_DATA / "output/shared/discussions_pulse.json")
    pulse_windows = {}
    for wk in ("7d", "30d", "90d"):
        w = (pulse_raw.get("windows") or {}).get(wk) or {}
        pulse_windows[wk] = {
            "window_days": w.get("window_days"),
            "total_messages": w.get("total_messages"),
            "total_threads": w.get("total_threads"),
            "unique_voices": w.get("unique_voices"),
            "source_counts": w.get("source_counts"),
            "top_bips": (w.get("top_bips") or [])[:15],
            "themes": (w.get("themes") or [])[:12],
            "hot_threads": [
                {
                    "source": ht.get("source"),
                    "subject": scrub_text(ht.get("subject"), 160),
                    "author": scrub_text(ht.get("author") or ht.get("author_name"), 80),
                    "messages": ht.get("messages") or ht.get("message_count"),
                    "bips": ht.get("bips") or ht.get("bip_refs"),
                    "link": (
                        f"https://gnusha.org/pi/bitcoindev/?q={quote_plus(scrub_text(ht.get('subject'), 80))}"
                        if "@" in str(ht.get("link") or "")
                        else ht.get("link")
                    ),
                    "date": ht.get("date") or ht.get("last_date"),
                }
                for ht in (w.get("hot_threads") or [])[:25]
                if isinstance(ht, dict)
            ],
        }
    manifest_files.append(write_json("facts/lookups/discussions.json", {
        "generated_at": pulse_raw.get("generated_at"),
        "meeting_count": len(meetings_clean),
        "meetings": meetings_clean,
        "pulse_windows": pulse_windows,
        "provenance": make_provenance(
            data_through=str(pulse_raw.get("generated_at") or data_through)[:10],
            definition="Searchable archive of weekly Bitcoin Core Dev IRC meetings and rolling 7d/30d/90d discussion pulse across Delving Bitcoin, Bitcoin-Dev Mailing List, and b-NoC.",
            dashboard_url="https://twib.bitcoindatalabs.org/meetings.html",
            fact_rel_path="facts/lookups/discussions.json",
            summary_origin="ai_summarized",
            primary_source_url="https://achow101.com/ircmeetings/",
            caveats=["IRC meeting topic/decision synopses are AI-summarized from public IRC logs; verify exact quotes via each meeting's primary log URL."],
            published_at=published_at,
        ),
    }))

    # Contributors lookup: 27 letter-sharded JSONs + compact search index (STRICT ALLOWLIST — NO geo, NO emails!)
    contrib_rows = con.execute(
        f"""
        SELECT uuid, display_name, github, roles, dev_type, activity_status,
               authored_commits, merge_commits, prs_authored, reviews_count,
               bips_authored, hybrid_score, avg_approval_latency_days,
               threads_started, replies_sent,
               expertise_domains, first_active, last_active, github_url, delving_url
        FROM read_parquet('{reg_pq}')
        ORDER BY COALESCE(authored_commits, 0) + COALESCE(reviews_count, 0) * 0.25 + COALESCE(prs_authored, 0) DESC
        """
    ).fetchall()

    yr_commits_map: dict[str, dict[str, int]] = defaultdict(dict)
    for cid, yr, cnt in con.execute(
        f"SELECT canonical_id, CAST(year AS VARCHAR), COUNT(*) FROM read_parquet('{commits_pq}') WHERE repository_name='bitcoin/bitcoin' AND COALESCE(is_merge,false)=false AND year >= {cur_yr - 2} AND canonical_id IS NOT NULL GROUP BY 1,2"
    ).fetchall():
        yr_commits_map[str(cid)][str(yr)] = int(cnt)

    yr_prs_map: dict[str, dict[str, int]] = defaultdict(dict)
    for cid, yr, cnt in con.execute(
        f"SELECT uuid, strftime(CAST(merged_at AS TIMESTAMP), '%Y'), COUNT(*) FROM read_parquet('{prs_pq}') WHERE repository_name='bitcoin/bitcoin' AND merged_at IS NOT NULL AND uuid IS NOT NULL AND CAST(strftime(CAST(merged_at AS TIMESTAMP), '%Y') AS INT) >= {cur_yr - 2} GROUP BY 1,2"
    ).fetchall():
        yr_prs_map[str(cid)][str(yr)] = int(cnt)

    contrib_index: list[list[Any]] = []
    contrib_shards: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in contrib_rows:
        uid, dname, gh, roles, dev_type, status, ac, mc, prs, revs, bips, hscore, lat, th, rep, domains, fa, la, gh_url, delv_url = r
        raw_uid = str(uid)
        safe_uid = f"cid_{hashlib.sha256(raw_uid.encode('utf-8')).hexdigest()[:12]}" if "@" in raw_uid else raw_uid
        gh_clean = _extract_github_login(gh)
        name_clean = scrub_text(dname or gh_clean or safe_uid, 80)
        if name_clean == "[redacted-email]" or "@" in name_clean:
            name_clean = gh_clean or safe_uid
        if is_bot(name_clean) or is_bot(gh_clean):
            continue
        total_sig = (ac or 0) + (mc or 0) + (prs or 0) + (revs or 0) + (bips or 0) + (th or 0)
        if total_sig <= 0:
            continue
        sh = shard_letter(name_clean)
        rec = {
            "id": safe_uid,
            "name": name_clean,
            "github": gh_clean,
            "dev_type": dev_type,
            "activity_status": status,
            "roles": list(roles) if roles else [],
            "sponsors": dev_sponsors_map.get((gh_clean or "").lower(), []),
            "authored_commits": int(ac or 0),
            "merge_commits": int(mc or 0),
            "prs_authored": int(prs or 0),
            "reviews_count": int(revs or 0),
            "bips_authored": int(bips or 0),
            "threads_started": int(th or 0),
            "replies_sent": int(rep or 0),
            "hybrid_score": round(float(hscore), 3) if hscore is not None else None,
            "avg_approval_latency_days": round(float(lat), 2) if lat is not None else None,
            "expertise_domains": list(domains)[:6] if domains else [],
            "recent_commits_by_year": yr_commits_map.get(raw_uid, {}),
            "recent_merged_prs_by_year": yr_prs_map.get(raw_uid, {}),
            "first_active": str(fa)[:10] if fa else None,
            "last_active": str(la)[:10] if la else None,
            "github_url": gh_url if gh_url and "@" not in str(gh_url) else None,
            "delving_url": delv_url if delv_url and "@" not in str(delv_url) else None,
        }
        contrib_shards[sh].append(rec)
        contrib_index.append([safe_uid, name_clean, gh_clean or "", sh, int(ac or 0), int(revs or 0)])

    manifest_files.append(write_json("facts/lookups/contributors_index.json", {
        "data_through": data_through,
        "count": len(contrib_index),
        "cols": ["id", "name", "github", "shard", "authored_commits", "reviews_count"],
        "rows": contrib_index,
    }))
    for sh, items in sorted(contrib_shards.items()):
        manifest_files.append(write_json(f"facts/lookups/contributors/{sh}.json", {
            "shard": sh,
            "data_through": data_through,
            "items": items,
        }))

    con.close()
    return manifest_files, {"core_dev": data_through, "core_monthly": str(latest_mbr.get("data_through") or data_through)}, report_index_entries
