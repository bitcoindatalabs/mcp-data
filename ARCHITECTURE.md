# Bitcoin Data Labs — Open Data & MCP Architecture

Bitcoin Data Labs publishes empirical Bitcoin, Lightning, Mining, Liquid L2, and Open-Source Ecosystem telemetry at **\$0/month hosting cost** by separating **private ingestion**, **domain data repositories**, **versioned binary releases**, and **stateless web/MCP delivery**.

```mermaid
flowchart LR
    subgraph Sources["1. Empirical Ingestion & Verification"]
        S1["Bitcoin Core & Companion Repos<br/>Git, PRs, Reviews, BIPs, IRC, Delving"]
        S2["Bitcoin OSS Ecosystem<br/>1,009 Repos · 55K+ Developers"]
        S3["Lightning Network Gossip & On-Chain<br/>Nodes, Channels, PlebRank, Close Scans"]
        S4["Bitcoin L1 Chain & Liquid Sidechain<br/>982K+ Mining Blocks · Independent L2 Audit"]
    end

    subgraph DataRepos["2. Canonical Public Data Repos (GitHub)"]
        D1["bitcoindatalabs/orange-dev-data<br/>+ this-week-in-bitcoin"]
        D2["bitcoindatalabs/orange-eco-data<br/>JSON metrics + 5 MB ecosystem_developers.parquet"]
        D3["bitcoindatalabs/lightning-data<br/>main: text JSONs & reports<br/>Releases ln-YYYY-MM-DD: Parquets & graph JSONs<br/>Pages CDN: bitcoindatalabs.org/lightning-data/data/"]
        D4["bitcoindatalabs/bitcoin-mining-pools<br/>+ bitcoindatalabs/l2-watch"]
        D5["bitcoindatalabs/mcp-data<br/>main: 409 SHA-256 JSON shards + manifest.json<br/>Releases data-YYYY-MM-DD: 14 PII-scrubbed Parquets"]
    end

    subgraph Delivery["3. Dashboards & Dual-Channel MCP"]
        U1["Live Dashboards<br/>orange-dev · twib · lightning · l2-watch · ecosystem-map"]
        U2["Remote MCP (Zero Install — Cloudflare Workers Free)<br/>https://mcp.bitcoindatalabs.org/mcp<br/>13 Verified Tools for Newsrooms, Claude.ai & ChatGPT"]
        U3["Local MCP CLI (PyPI uvx bitcoindatalabs-mcp@latest)<br/>13 Core Tools + 2 Sandboxed DuckDB SQL Tools<br/>(describe_table + query_sql over 14 Parquets)"]
    end

    S1 --> D1 --> U1
    S2 --> D2 --> U1
    S3 --> D3 --> U1
    S4 --> D4 --> U1
    D1 & D2 & D3 & D4 --> D5
    D5 --> U2
    D5 --> U3
```

## Canonical Public Data Repositories & Served Files

| Domain | Repository | Key Public Files | Delivery Mechanism |
|---|---|---|---|
| **Bitcoin Core Dev & Reports** | `bitcoindatalabs/orange-dev-data`, `this-week-in-bitcoin` | `output/tracker/{bips_ui,stats,...}.json`, `output/shared/maintainers/stats_maintainers.json`, `output/reports/*.json`, `output/meetings/meetings.json` | GitHub Raw + GitHub Pages (`orange-dev.bitcoindatalabs.org`, `twib.bitcoindatalabs.org`) |
| **Bitcoin OSS Ecosystem** | `bitcoindatalabs/orange-eco-data` | `output/ecosystem_developers.parquet` (55K+ devs, 5 MB ZSTD), `project_profiles.json`, `security_posture.json`, `issue_health.json`, `monthly_trends.json`, `developer_migrations.json`, `graph_export.json` | GitHub Raw + `orange-ecosystem-map` / `orange-repo-health` |
| **Lightning Network** | `bitcoindatalabs/lightning-data` | **Text JSONs (`main`):** `data/daily_snapshot.json`, `data/spotlight_nodes.json`, `data/ln_node_types.json`, `data/reports/{manifest,weekly/*,monthly/*}.json`<br>**Versioned Binaries (Releases `ln-YYYY-MM-DD`):** `node_profile.parquet`, `channel_profile.parquet`, `node_rank.parquet`, `node_feature.parquet`, `graph/{gfree,ghigh,gall}.json` | Static CORS CDN at `https://bitcoindatalabs.org/lightning-data/data/` feeding `lightning.bitcoindatalabs.org` (`plebdashboard-ln`) & `bitcoindatalabs.org/ln-graph-viz/` |
| **Mining Pools & Liquid L2** | `bitcoindatalabs/bitcoin-mining-pools`, `bitcoindatalabs/l2-watch` | `dashboard/data/blocks_{pre,post}_2021.parquet`, `pool_metrics.json`, `forensics_data.json`; `docs/data/liquid/{reserves,redemption,scorecard,federation,incidents}.json` | GitHub Pages dashboards (`l2-watch.bitcoindatalabs.org`, Mining Pool Profiler) |
| **Unified AI & MCP Warehouse** | `bitcoindatalabs/mcp-data` | **JSON Shards (`main`):** 409 SHA-256-verified shards (`facts/**`) + atomic `manifest.json`<br>**Parquet Warehouse (Releases `data-YYYY-MM-DD`):** 14 allowlisted, PII-scrubbed ZSTD Parquet tables (18.4 MB total) | Cloudflare Workers Free (`https://mcp.bitcoindatalabs.org/mcp`) + PyPI `uvx bitcoindatalabs-mcp@latest` |

## Privacy & Integrity Standards
- **Strict column allowlists + CI regex leak gate:** Zero raw emails or `Signed-off-by` addresses in exported JSON shards or Parquet releases.
- **Zero per-person developer geography:** Only aggregate country/region counts (`k >= 5`).
- **Operator-disclosed LN client labels only:** Per-node client attribution requires `client_confidence == "operator"`; multi-node entities (e.g., ACINQ, Bitfinex, Kraken) are grouped explicitly.
- **Non-boolean Liquid reserve proofs & explicit AI summary tagging:** Every response includes top-level `provenance` (`data_through`, `published_at`, `is_stale`, `dashboard_url`, `citation`, `quotable`). Custom local DuckDB SQL outputs are explicitly labeled as non-published BDL analysis.
