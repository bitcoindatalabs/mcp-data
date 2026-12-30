"""Shared helpers, privacy allowlists, provenance builders, and atomic writers for mcp-data."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

GITHUB_ROOT = Path("/home/sorukumar/dev/github")
MCP_DATA_ROOT = GITHUB_ROOT / "mcp-data"
FACTS_DIR = MCP_DATA_ROOT / "facts"

SCHEMA_VERSION = "1.0.0"
DEFAULT_BASE_URL = "https://mcp.bitcoindatalabs.org"
RAW_FALLBACK_BASE_URL = "https://raw.githubusercontent.com/bitcoindatalabs/mcp-data/main"

CITATION_PUBLISHED = "Source: Bitcoin Data Labs (bitcoindatalabs.org)"
CITATION_CUSTOM_SQL = (
    "Custom analysis of Bitcoin Data Labs open data (bitcoindatalabs.org); "
    "not a published Bitcoin Data Labs figure."
)

ATTRIBUTION = {
    "organization": "Bitcoin Data Labs (501(c)(3) Nonprofit)",
    "founder": "Saurabh Kumar",
    "orcid": "0009-0004-7944-3492",
    "website": "https://bitcoindatalabs.org",
    "mcp_url": "https://mcp.bitcoindatalabs.org/mcp",
    "docs_url": "https://bitcoindatalabs.org/mcp/",
    "data_repo": "https://github.com/bitcoindatalabs/mcp-data",
    "code_repo": "https://github.com/bitcoindatalabs/bitcoindatalabs-mcp",
    "license_data": "CC BY 4.0",
    "license_code": "MIT",
    "citation": CITATION_PUBLISHED,
    "corrections_and_suppression_contact": "sorukumar@bitcoindatalabs.org",
}

BOT_EXACT = {
    "drahtbot",
    "dependabot",
    "dependabot[bot]",
    "github-actions",
    "github-actions[bot]",
    "renovate",
    "renovate[bot]",
    "bitcoin-core-bot",
    "robot-dreams",
    "robot-visions",
    "cyounkins-bot",
    "codecov",
    "codecov[bot]",
    "mergify",
    "mergify[bot]",
}

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
SIGNED_OFF_RE = re.compile(r"Signed-off-by:\s*[^\n]*<[^>]+@[^>]+>", re.IGNORECASE)


def is_bot(name: str | None) -> bool:
    if not name:
        return False
    low = str(name).strip().lower()
    if low in BOT_EXACT:
        return True
    if low.endswith("[bot]") or low.endswith("-bot") or "drahtbot" in low:
        return True
    return False


def scrub_text(text: str | None, max_len: int = 600) -> str:
    """Sanitize free text for public shards: remove any embedded email addresses or Signed-off-by trailers."""
    if not text:
        return ""
    s = str(text)
    s = SIGNED_OFF_RE.sub("[redacted-trailer]", s)
    s = EMAIL_RE.sub("[redacted-email]", s)
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > max_len:
        s = s[: max_len - 1].rstrip() + "…"
    return s


def clean_scalar(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return None
        return round(val, 6)
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if hasattr(val, "item") and callable(val.item):
        return clean_scalar(val.item())
    if isinstance(val, dict):
        return {str(k): clean_scalar(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [clean_scalar(v) for v in val]
    return val


def shard_letter(name: str | None) -> str:
    if not name:
        return "_"
    ch = str(name).strip().lower()[:1]
    return ch if ("a" <= ch <= "z") else "_"


def shard_ln_pubkey(pk: str | None) -> str:
    """Shard compressed secp256k1 pubkeys by hex chars [2:4] (skipping the 02/03 parity byte) -> 256 uniform shards."""
    if not pk or len(pk) < 4:
        return "00"
    seg = str(pk).strip().lower()[2:4]
    return seg if all(c in "0123456789abcdef" for c in seg) else "00"


def scrub_emails_recursive(val: Any, allowed_emails: set[str] | None = None) -> Any:
    allowed = allowed_emails or {"sorukumar@bitcoindatalabs.org"}
    if isinstance(val, str):
        s = SIGNED_OFF_RE.sub("[redacted-trailer]", val)
        def _rep(m: re.Match[str]) -> str:
            return m.group(0) if m.group(0).lower() in allowed else "[redacted-email]"
        return EMAIL_RE.sub(_rep, s)
    if isinstance(val, dict):
        return {k: scrub_emails_recursive(v, allowed) for k, v in val.items()}
    if isinstance(val, list):
        return [scrub_emails_recursive(v, allowed) for v in val]
    return val


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def make_provenance(
    *,
    data_through: str,
    definition: str,
    dashboard_url: str,
    fact_rel_path: str,
    period_complete: bool | None = None,
    summary_origin: str = "empirical",
    quotable: str | None = None,
    primary_source_url: str | None = None,
    caveats: list[str] | None = None,
    published_at: str | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "source": "Bitcoin Data Labs",
        "citation": CITATION_PUBLISHED,
        "data_through": data_through,
        "published_at": published_at or now_utc_iso(),
        "definition": definition,
        "summary_origin": summary_origin,
        "dashboard_url": dashboard_url,
        "fact_url": f"{DEFAULT_BASE_URL}/{fact_rel_path.lstrip('/')}",
    }
    if period_complete is not None:
        out["period_complete"] = period_complete
    if quotable:
        out["quotable"] = quotable
    if primary_source_url:
        out["primary_source_url"] = primary_source_url
    if caveats:
        out["caveats"] = caveats
    return out


def write_json(rel_path: str, payload: Any) -> dict[str, Any]:
    """Write deterministic minified JSON under mcp-data/ and return manifest metadata."""
    clean_rel = rel_path.lstrip("/")
    target = MCP_DATA_ROOT / clean_rel
    target.parent.mkdir(parents=True, exist_ok=True)
    sanitized = scrub_emails_recursive(clean_scalar(payload))
    raw = json.dumps(sanitized, ensure_ascii=False, separators=(",", ":"), sort_keys=False)
    data_bytes = (raw + "\n").encode("utf-8")
    target.write_bytes(data_bytes)
    return {
        "path": clean_rel,
        "sha256": hashlib.sha256(data_bytes).hexdigest(),
        "bytes": len(data_bytes),
    }


def load_json_file(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))
