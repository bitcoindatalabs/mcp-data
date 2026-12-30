# bitcoindatalabs/mcp-data

Publish-time sharded JSON facts and atomic `manifest.json` powering [`bitcoindatalabs-mcp`](https://github.com/bitcoindatalabs/bitcoindatalabs-mcp) and the hosted remote MCP at **`https://mcp.bitcoindatalabs.org/mcp`**.

## Guarantees
- **Single Source of Truth:** Computed once on publish from Bitcoin Data Labs curated pipelines and verified against dashboard parity checks (`builder/validate_facts.py`).
- **Atomic Updates & Rollback:** Every shard is content-hashed (`sha256`) in `manifest.json`. Rollback is a single `git revert`.
- **Privacy by Design:** Strict column allowlists, build-failing email/PII leak checks, zero per-person developer geography (country/region aggregates `k >= 5` only), and operator-disclosed-only Lightning per-node client labels.
- **License:** CC BY 4.0 — Credit: `Source: Bitcoin Data Labs (bitcoindatalabs.org)`.
- **Corrections & Suppression Contact:** `sorukumar@bitcoindatalabs.org`.
