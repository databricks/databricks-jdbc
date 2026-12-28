#!/usr/bin/env python3
"""Multi-layer vulnerability scanner for CycloneDX Maven SBOMs.

Complements OSV-Scanner (Layer 1, Maven PURLs) with two upstream layers that
close GitHub's Global Advisory Database review backlog and NVD's CPE backlog:

  - Layer 2 (github-repo-advisory): queries GitHub Repository Security
    Advisories on upstream component repositories mapped from CycloneDX
    externalReferences (with best-effort deps.dev fallback). Evaluates only
    published advisories not yet ingested into OSV (404 on api.osv.dev), so
    reviewed OSV records remain authoritative.
  - Layer 3 (osv-git): batched OSV GIT-range fallback for non-GHSA CNAs
    (e.g., Apache CNA -> CVEListV5 -> OSV GIT) that have neither an OSV Maven
    record nor a GitHub repository advisory.

Zero third-party dependencies (Python 3 stdlib only). Fails closed on scanner,
parse, auth, rate-limit, or systemic API failures.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

try:
    import tomllib  # Python 3.11+
except ImportError:  # pragma: no cover
    tomllib = None

OSV_QUERYBATCH_URL = "https://api.osv.dev/v1/querybatch"
OSV_VULN_URL = "https://api.osv.dev/v1/vulns/"
DEPS_DEV_MAVEN_URL = "https://api.deps.dev/v3/systems/maven/packages/{pkg}/versions/{ver}"
GITHUB_API_BASE = "https://api.github.com"

GITHUB_REPO_RE = re.compile(
    r"(?:https?://|git://|scm:git:(?:https?://|git://|ssh://git@|git@)|git@)"
    r"github\.com[:/]([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)"
)
LINK_NEXT_RE = re.compile(r'<([^>]+)>;\s*rel="next"')

_QUALIFIER_RANK = {
    "alpha": 1,
    "a": 1,
    "beta": 2,
    "b": 2,
    "milestone": 3,
    "m": 3,
    "rc": 4,
    "cr": 4,
    "snapshot": 5,
    "": 6,
    "final": 6,
    "ga": 6,
    "release": 6,
    "jre": 6,
    "android": 6,
    "sp": 7,
}

# CVSS v3.0 / v3.1 base metric weights (FIRST.org specification).
_CVSS3_WEIGHTS = {
    "AV": {"N": 0.85, "A": 0.62, "L": 0.55, "P": 0.20},
    "AC": {"L": 0.77, "H": 0.44},
    "PR_U": {"N": 0.85, "L": 0.62, "H": 0.27},
    "PR_C": {"N": 0.85, "L": 0.68, "H": 0.50},
    "UI": {"N": 0.85, "R": 0.62},
    "CIA": {"N": 0.00, "L": 0.22, "H": 0.56},
}


class ScannerFailure(RuntimeError):
    """Fail-closed scanner or upstream API error."""


def _cvss3_roundup(val: float) -> float:
    int_input = int(round(val * 100000))
    if int_input % 10000 == 0:
        return int_input / 100000.0
    return (math.floor(int_input / 10000) + 1) / 10.0


def compute_cvss3_base_score(vector: str) -> float | None:
    """Compute numeric CVSS v3.0/v3.1 base score from a vector string."""
    if not vector or not isinstance(vector, str):
        return None
    vec = vector.strip()
    if not (vec.startswith("CVSS:3.0/") or vec.startswith("CVSS:3.1/")):
        return None
    metrics: dict[str, str] = {}
    for part in vec.split("/")[1:]:
        if ":" not in part:
            return None
        k, v = part.split(":", 1)
        metrics[k] = v
    required = ("AV", "AC", "PR", "UI", "S", "C", "I", "A")
    if any(k not in metrics for k in required):
        return None
    scope = metrics["S"]
    if scope not in ("U", "C"):
        return None
    try:
        av = _CVSS3_WEIGHTS["AV"][metrics["AV"]]
        ac = _CVSS3_WEIGHTS["AC"][metrics["AC"]]
        pr = _CVSS3_WEIGHTS["PR_C" if scope == "C" else "PR_U"][metrics["PR"]]
        ui = _CVSS3_WEIGHTS["UI"][metrics["UI"]]
        c = _CVSS3_WEIGHTS["CIA"][metrics["C"]]
        i = _CVSS3_WEIGHTS["CIA"][metrics["I"]]
        a = _CVSS3_WEIGHTS["CIA"][metrics["A"]]
    except KeyError:
        return None

    iss = 1.0 - ((1.0 - c) * (1.0 - i) * (1.0 - a))
    if scope == "U":
        impact = 6.42 * iss
    else:
        impact = 7.52 * (iss - 0.029) - 3.25 * ((iss - 0.02) ** 15)
    if impact <= 0:
        return 0.0
    exploitability = 8.22 * av * ac * pr * ui
    if scope == "U":
        raw = min(impact + exploitability, 10.0)
    else:
        raw = min(1.08 * (impact + exploitability), 10.0)
    return _cvss3_roundup(raw)


def parse_score_value(value) -> float | None:
    """Parse a numeric CVSS score or CVSS v3.x vector string."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value) if 0.0 <= float(value) <= 10.0 else None
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        try:
            num = float(s)
            return num if 0.0 <= num <= 10.0 else None
        except ValueError:
            return compute_cvss3_base_score(s)
    return None


def _parse_toml_fallback(text: str) -> dict:
    """Minimal fallback parser for [[IgnoredVulns]] in osv-scanner.toml."""
    ignored: list[dict] = []
    current: dict | None = None
    in_multiline: str | None = None
    buf: list[str] = []

    for raw_line in text.splitlines():
        if in_multiline is not None:
            if '"""' in raw_line:
                before, _ = raw_line.split('"""', 1)
                buf.append(before)
                if current is not None:
                    current[in_multiline] = "\n".join(buf).strip()
                in_multiline = None
                buf = []
            else:
                buf.append(raw_line)
            continue

        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line == "[[IgnoredVulns]]":
            current = {}
            ignored.append(current)
            continue
        if line.startswith("["):
            current = None
            continue
        if current is None or "=" not in line:
            continue
        key, val = [x.strip() for x in line.split("=", 1)]
        if val.startswith('"""'):
            rest = val[3:]
            if '"""' in rest:
                current[key] = rest.split('"""', 1)[0].strip()
            else:
                in_multiline = key
                buf = [rest] if rest else []
        else:
            # Strip trailing inline comment outside quotes
            m = re.match(r'^"([^"]*)"', val) or re.match(r"^'([^']*)'", val)
            if m:
                current[key] = m.group(1)
            else:
                current[key] = val.split("#", 1)[0].strip()
    return {"IgnoredVulns": ignored}


def load_suppressions(
    config_path: str | None, today: dt.date | None = None
) -> tuple[dict[str, dict], list[dict]]:
    """Load active and expired [[IgnoredVulns]] entries from osv-scanner.toml."""
    if not config_path:
        return {}, []
    path = Path(config_path)
    if not path.is_file():
        raise ScannerFailure(f"Config file not found: {config_path}")
    text = path.read_text(encoding="utf-8")
    if tomllib is not None:
        data = tomllib.loads(text)
    else:  # pragma: no cover
        data = _parse_toml_fallback(text)

    now_date = today or dt.datetime.now(dt.timezone.utc).date()
    active: dict[str, dict] = {}
    expired: list[dict] = []
    for entry in data.get("IgnoredVulns") or []:
        vid = str(entry.get("id") or "").strip()
        if not vid:
            continue
        reason = str(entry.get("reason") or "").strip()
        until_raw = entry.get("ignoreUntil")
        until_date: dt.date | None = None
        if isinstance(until_raw, dt.datetime):
            until_date = until_raw.date()
        elif isinstance(until_raw, dt.date):
            until_date = until_raw
        elif isinstance(until_raw, str) and until_raw.strip():
            until_date = dt.date.fromisoformat(until_raw.strip()[:10])
        record = {
            "id": vid,
            "reason": reason,
            "ignoreUntil": until_date.isoformat() if until_date else None,
        }
        if until_date is not None and now_date > until_date:
            expired.append(record)
        else:
            active[vid.upper()] = record
    return active, expired


def parse_maven_version(v: str) -> list[tuple[int, int, str]]:
    """Tokenize a Maven version for ComparableVersion-style ordering."""
    v = v.strip()
    if v.startswith(("v", "V")) and len(v) > 1 and v[1].isdigit():
        v = v[1:]
    raw_tokens = re.findall(r"\d+|[A-Za-z]+", v)
    tokens: list[tuple[int, int, str]] = []
    for tok in raw_tokens:
        if tok.isdigit():
            tokens.append((1, int(tok), ""))
        else:
            low = tok.lower()
            if low in _QUALIFIER_RANK:
                rank = _QUALIFIER_RANK[low]
                if rank == 6:
                    # final/ga/release/jre normalize to release equivalent
                    continue
                tokens.append((0, rank, low))
            else:
                tokens.append((0, 8, low))
    while tokens and tokens[-1] == (1, 0, ""):
        tokens.pop()
    return tokens


def cmp_maven_version(a: str, b: str) -> int:
    """Compare two Maven version strings (-1, 0, 1)."""
    ta, tb = parse_maven_version(a), parse_maven_version(b)
    n = max(len(ta), len(tb))
    for i in range(n):
        xa = ta[i] if i < len(ta) else (1, 0, "")
        xb = tb[i] if i < len(tb) else (1, 0, "")
        if xa == xb:
            continue
        if xa[0] != xb[0]:
            if xa[0] == 1 and xa[1] == 0 and xb[0] == 0:
                return 1 if xb[1] < 6 else -1
            if xb[0] == 1 and xb[1] == 0 and xa[0] == 0:
                return -1 if xa[1] < 6 else 1
            return 1 if xa[0] > xb[0] else -1
        return -1 if xa < xb else 1
    return 0


def _major_minor(ver: str) -> tuple[int, int] | None:
    nums = re.findall(r"\d+", ver)
    if len(nums) >= 2:
        return int(nums[0]), int(nums[1])
    return None


def _parse_patched_list(patched_str: str | None) -> list[str]:
    if not patched_str:
        return []
    out = []
    for part in re.split(r"[,;\s]+", patched_str.strip()):
        tok = part.strip("()[]<>")
        if tok and re.match(r"^[vV]?\d+", tok):
            out.append(tok)
    return out


def version_in_ghsa_range(
    ver: str, range_str: str | None, patched_str: str | None = None
) -> bool:
    """Evaluate whether a Maven version falls within a GHSA version range."""
    if not range_str or not range_str.strip():
        return False
    clauses = [c.strip() for c in range_str.split(",") if c.strip()]
    if not clauses:
        return False

    lower_only = True
    for clause in clauses:
        m = re.match(r"^(>=|<=|>|<|==|=)\s*(.+)$", clause)
        if not m:
            lower_only = False
            if cmp_maven_version(ver, clause) != 0:
                return False
            continue
        op, bound = m.group(1), m.group(2).strip()
        if op not in (">=", ">"):
            lower_only = False
        c = cmp_maven_version(ver, bound)
        if op == ">=" and not (c >= 0):
            return False
        if op == "<=" and not (c <= 0):
            return False
        if op == ">" and not (c > 0):
            return False
        if op == "<" and not (c < 0):
            return False
        if op in ("=", "==") and not (c == 0):
            return False

    # Maintainer-data guards for unreviewed repo advisories:
    # 1. Open-ended lower-only range (e.g. ">= 4.1.0.Final" with patched "4.1.140.Final"):
    #    treat as patched once ver >= every declared patched version.
    # 2. Multi-branch patched list or typo'd upper bound where ver is already >= a
    #    patched release on the same major.minor branch (e.g. 3.25.5 in "<4.28.2",
    #    patched "3.25.5, 4.27.5, 4.28.2", or 2.21.10 in ">= 2.21.0, <= 2.22.0", patched "2.21.5").
    patched_versions = _parse_patched_list(patched_str)
    if patched_versions:
        if lower_only and all(cmp_maven_version(ver, p) >= 0 for p in patched_versions):
            return False
        ver_mm = _major_minor(ver)
        for p in patched_versions:
            if cmp_maven_version(ver, p) == 0:
                return False
            if ver_mm is not None and _major_minor(p) == ver_mm:
                if cmp_maven_version(ver, p) >= 0:
                    return False
    return True


def normalize_maven_coord(coord: str) -> str:
    """Normalize a Maven coordinate (accepting group:artifact or group/artifact)."""
    s = coord.strip()
    if ":" not in s and "/" in s:
        s = s.replace("/", ":", 1)
    return s.lower()


def extract_github_repo_from_url(url: str | None) -> str | None:
    if not url:
        return None
    m = GITHUB_REPO_RE.search(url)
    if not m:
        return None
    owner, repo = m.group(1), m.group(2)
    if repo.endswith(".git"):
        repo = repo[:-4]
    if owner.lower() in {"sponsors", "orgs", "topics", "features", "advisories"}:
        return None
    return f"{owner}/{repo}"


def extract_github_repos_from_component(comp: dict) -> list[str]:
    priority = {"vcs": 0, "issue-tracker": 1, "website": 2}
    refs = sorted(
        comp.get("externalReferences") or [],
        key=lambda r: priority.get(r.get("type", ""), 99),
    )
    repos: list[str] = []
    seen: set[str] = set()
    for ref in refs:
        repo = extract_github_repo_from_url(ref.get("url"))
        if repo and repo.lower() not in seen:
            seen.add(repo.lower())
            repos.append(repo)
    return repos


def fetch_deps_dev_repo(group: str, name: str, version: str, timeout: int = 10) -> str | None:
    """Best-effort lookup of upstream GitHub SOURCE_REPO from deps.dev."""
    pkg = urllib.parse.quote(f"{group}:{name}", safe="")
    ver = urllib.parse.quote(version, safe="")
    url = DEPS_DEV_MAVEN_URL.format(pkg=pkg, ver=ver)
    req = urllib.request.Request(url, headers={"User-Agent": "databricks-jdbc-security-scan"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
    for proj in data.get("relatedProjects") or []:
        if proj.get("relationType") == "SOURCE_REPO":
            pid = (proj.get("projectKey") or {}).get("id", "")
            if pid.startswith("github.com/"):
                parts = pid.split("/")
                if len(parts) >= 3:
                    return f"{parts[1]}/{parts[2]}"
    for link in data.get("links") or []:
        repo = extract_github_repo_from_url(link.get("url"))
        if repo:
            return repo
    return None


class GitHubClient:
    """Read-only GitHub API client supporting GITHUB_TOKEN or `gh api` fallback."""

    def __init__(self, auth_mode: str = "auto", timeout: int = 20):
        self.timeout = timeout
        self.token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or ""
        if auth_mode == "env":
            if not self.token:
                raise ScannerFailure("GITHUB_TOKEN is required when --github-auth=env")
            self.backend = "urllib"
        elif auth_mode == "gh":
            if not shutil.which("gh"):
                raise ScannerFailure("`gh` CLI not found for --github-auth=gh")
            self.backend = "gh"
        elif auth_mode == "none":
            self.token = ""
            self.backend = "urllib"
        else:  # auto
            if self.token:
                self.backend = "urllib"
            elif shutil.which("gh"):
                self.backend = "gh"
            else:
                self.backend = "urllib"

    def _get_page_urllib(self, url: str) -> tuple[int, dict[str, str], str]:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "databricks-jdbc-security-scan",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                hdrs = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, hdrs, resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            hdrs = {k.lower(): v for k, v in (exc.headers or {}).items()}
            body = exc.read().decode("utf-8", errors="replace")
            return exc.code, hdrs, body
        except urllib.error.URLError as exc:
            raise ScannerFailure(f"GitHub API network error for {url}: {exc}") from exc

    def _get_page_gh(self, url: str) -> tuple[int, dict[str, str], str]:
        endpoint = url.removeprefix(GITHUB_API_BASE)
        proc = subprocess.run(
            ["gh", "api", "-i", endpoint],
            capture_output=True,
            text=True,
            timeout=self.timeout + 10,
        )
        raw = proc.stdout
        if "\r\n\r\n" in raw:
            head, body = raw.split("\r\n\r\n", 1)
        elif "\n\n" in raw:
            head, body = raw.split("\n\n", 1)
        else:
            if proc.returncode != 0:
                raise ScannerFailure(f"`gh api` failed for {endpoint}: {proc.stderr.strip()}")
            return 200, {}, raw
        lines = head.splitlines()
        status = 200
        if lines:
            m = re.match(r"HTTP/\S+\s+(\d+)", lines[0])
            if m:
                status = int(m.group(1))
        hdrs: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        return status, hdrs, body

    def fetch_repo_advisories(
        self, owner_repo: str, max_pages: int = 10
    ) -> tuple[list[dict] | None, str | None, bool]:
        """Return (advisories_or_none, error_or_none, is_fatal_auth_or_ratelimit)."""
        url: str | None = (
            f"{GITHUB_API_BASE}/repos/{owner_repo}/security-advisories"
            "?per_page=100&sort=published&direction=desc"
        )
        all_advs: list[dict] = []
        pages = 0
        while url and pages < max_pages:
            pages += 1
            if self.backend == "gh":
                status, hdrs, body = self._get_page_gh(url)
            else:
                status, hdrs, body = self._get_page_urllib(url)

            if status in (404, 410):
                # Repo renamed or Security Advisories disabled — normal, non-fatal.
                return [], None, False
            if status == 401:
                return None, f"HTTP 401 unauthorized ({owner_repo})", True
            if status in (403, 429):
                remaining = hdrs.get("x-ratelimit-remaining", "")
                if remaining == "0" or status == 429 or "rate limit" in body.lower():
                    return None, f"HTTP {status} rate limit exhausted ({owner_repo})", True
                # Some repos return 403 when security advisories feature is disabled
                if "disabled" in body.lower() or "must have push access" in body.lower():
                    return [], None, False
                return None, f"HTTP {status} ({owner_repo}): {body[:160]}", False
            if status != 200:
                return None, f"HTTP {status} ({owner_repo}): {body[:160]}", False

            try:
                page_data = json.loads(body)
            except json.JSONDecodeError as exc:
                return None, f"Invalid JSON ({owner_repo}): {exc}", False
            if not isinstance(page_data, list):
                return None, f"Unexpected payload type ({owner_repo})", False
            all_advs.extend(page_data)

            link = hdrs.get("link", "")
            m = LINK_NEXT_RE.search(link)
            url = m.group(1) if m else None

        return all_advs, None, False


class OsvClient:
    """Read-only OSV.dev API client with thread-safe in-memory vulnerability cache."""

    def __init__(self, timeout: int = 25):
        self.timeout = timeout
        self._vuln_cache: dict[str, dict | None] = {}
        self._lock = threading.Lock()

    def querybatch(self, queries: list[dict]) -> list[dict]:
        if not queries:
            return []
        results: list[dict] = []
        for i in range(0, len(queries), 500):
            chunk = queries[i : i + 500]
            req = urllib.request.Request(
                OSV_QUERYBATCH_URL,
                data=json.dumps({"queries": chunk}).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "databricks-jdbc-security-scan",
                },
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
            except Exception as exc:
                raise ScannerFailure(f"OSV querybatch failed: {exc}") from exc
            batch_results = data.get("results")
            if not isinstance(batch_results, list) or len(batch_results) != len(chunk):
                raise ScannerFailure("OSV querybatch returned malformed results array")
            results.extend(batch_results)
        return results

    def get_vuln(self, vuln_id: str) -> dict | None:
        with self._lock:
            if vuln_id in self._vuln_cache:
                return self._vuln_cache[vuln_id]
        url = OSV_VULN_URL + urllib.parse.quote(vuln_id, safe="")
        req = urllib.request.Request(url, headers={"User-Agent": "databricks-jdbc-security-scan"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                with self._lock:
                    self._vuln_cache[vuln_id] = None
                return None
            raise ScannerFailure(f"OSV /v1/vulns/{vuln_id} failed with HTTP {exc.code}") from exc
        except Exception as exc:
            raise ScannerFailure(f"OSV /v1/vulns/{vuln_id} failed: {exc}") from exc
        with self._lock:
            self._vuln_cache[vuln_id] = data
        return data

    def prefetch_vulns(self, vuln_ids: set[str], max_workers: int = 8) -> None:
        with self._lock:
            missing = [vid for vid in sorted(vuln_ids) if vid not in self._vuln_cache]
        if not missing:
            return
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = {pool.submit(self.get_vuln, vid): vid for vid in missing}
            for fut in as_completed(futs):
                fut.result()


def _max_cvss_from_osv_vuln(vuln: dict) -> float | None:
    scores = []
    for sev in vuln.get("severity") or vuln.get("severities") or []:
        s = parse_score_value(sev.get("score"))
        if s is not None:
            scores.append(s)
    return max(scores) if scores else None


def _max_cvss_from_gh_advisory(adv: dict) -> float | None:
    scores = []
    cvss = adv.get("cvss") or {}
    for candidate in (cvss.get("score"), cvss.get("vector_string")):
        s = parse_score_value(candidate)
        if s is not None:
            scores.append(s)
    sevs = adv.get("cvss_severities") or {}
    for key in ("cvss_v4", "cvss_v3"):
        entry = sevs.get(key) or {}
        for candidate in (entry.get("score"), entry.get("vector_string")):
            s = parse_score_value(candidate)
            if s is not None:
                scores.append(s)
    return max(scores) if scores else None


def _format_severity(score: float | None) -> str:
    if score is None:
        return "UNKNOWN"
    return f"{score:.1f}"


def parse_osv_scanner_json(osv_out_path: str) -> list[dict]:
    """Parse Layer 1 findings from osv-scanner's JSON output (fail-closed)."""
    path = Path(osv_out_path)
    if not path.is_file() or path.stat().st_size == 0:
        raise ScannerFailure(f"OSV-Scanner output missing or empty: {osv_out_path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ScannerFailure(f"OSV-Scanner output is invalid JSON: {exc}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise ScannerFailure("OSV-Scanner output missing .results array")

    findings: list[dict] = []
    for res in data["results"]:
        for pkg_entry in res.get("packages") or []:
            pkg_info = pkg_entry.get("package") or {}
            pkg_label = f"{pkg_info.get('name', '')}@{pkg_info.get('version', '')}"
            vulns_by_id = {v.get("id"): v for v in (pkg_entry.get("vulnerabilities") or []) if v.get("id")}
            for grp in pkg_entry.get("groups") or []:
                gids = list(grp.get("ids") or [])
                if not gids:
                    continue
                grp_score = parse_score_value(grp.get("max_severity"))
                vuln_scores = []
                all_ids: list[str] = []
                fixed_versions: list[str] = []
                for gid in gids:
                    if gid not in all_ids:
                        all_ids.append(gid)
                    v = vulns_by_id.get(gid) or {}
                    for alias in v.get("aliases") or []:
                        if alias not in all_ids:
                            all_ids.append(alias)
                    vs = _max_cvss_from_osv_vuln(v)
                    if vs is not None:
                        vuln_scores.append(vs)
                    for aff in v.get("affected") or []:
                        for rng in aff.get("ranges") or []:
                            for ev in rng.get("events") or []:
                                if ev.get("fixed") and ev["fixed"] not in fixed_versions:
                                    fixed_versions.append(ev["fixed"])
                resolved = grp_score if grp_score is not None else (max(vuln_scores) if vuln_scores else None)
                findings.append(
                    {
                        "pkg": pkg_label,
                        "ids": all_ids,
                        "severity": _format_severity(resolved),
                        "sources": ["osv-maven"],
                        "fixed_in": ", ".join(fixed_versions[:3]),
                        "url": f"https://osv.dev/vulnerability/{gids[0]}",
                    }
                )
    return findings


def scan_osv_maven_direct(components: list[dict], osv_client: OsvClient) -> list[dict]:
    """Standalone Layer 1 fallback when --osv-out is not provided."""
    queries = []
    meta = []
    for c in components:
        purl = c.get("purl")
        coord = f"{c.get('group', '')}:{c.get('name', '')}"
        ver = c.get("version", "")
        if purl:
            queries.append({"package": {"purl": purl}})
        else:
            queries.append({"package": {"ecosystem": "Maven", "name": coord}, "version": ver})
        meta.append((coord, ver))

    batch = osv_client.querybatch(queries)
    hit_ids: set[str] = set()
    pkg_hits: list[tuple[str, str, str]] = []
    for (coord, ver), res in zip(meta, batch):
        for v in res.get("vulns") or []:
            vid = v.get("id")
            if vid:
                hit_ids.add(vid)
                pkg_hits.append((coord, ver, vid))

    osv_client.prefetch_vulns(hit_ids)
    findings: list[dict] = []
    for coord, ver, vid in pkg_hits:
        vdata = osv_client.get_vuln(vid) or {}
        ids = [vid] + [a for a in (vdata.get("aliases") or []) if a != vid]
        score = _max_cvss_from_osv_vuln(vdata)
        fixed: list[str] = []
        for aff in vdata.get("affected") or []:
            for rng in aff.get("ranges") or []:
                for ev in rng.get("events") or []:
                    if ev.get("fixed") and ev["fixed"] not in fixed:
                        fixed.append(ev["fixed"])
        findings.append(
            {
                "pkg": f"{coord}@{ver}",
                "ids": ids,
                "severity": _format_severity(score),
                "sources": ["osv-maven"],
                "fixed_in": ", ".join(fixed[:3]),
                "url": f"https://osv.dev/vulnerability/{vid}",
            }
        )
    return findings


def candidate_git_tags(owner_repo: str, artifact: str, version: str) -> list[str]:
    repo_name = owner_repo.split("/", 1)[1]
    cands = [
        version,
        f"v{version}",
        f"{artifact}-{version}",
        f"{repo_name}-{version}",
        f"apache-{repo_name}-{version}",
        f"rel/{artifact}-{version}",
        f"rel/{repo_name}-{version}",
        f"rel/v{version}",
        f"release-{version}",
    ]
    # BouncyCastle uses r1rv<minor> (e.g. 1.85 -> r1rv85)
    m_bc = re.match(r"^1\.(\d+)$", version)
    if m_bc:
        cands.append(f"r1rv{m_bc.group(1)}")
    seen: set[str] = set()
    out: list[str] = []
    for c in cands:
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


def scan_github_repo_advisories(
    pkg_to_repos: dict[tuple[str, str], list[str]],
    unique_repos: list[str],
    gh_client: GitHubClient,
    osv_client: OsvClient,
    max_workers: int = 8,
) -> tuple[list[dict], dict[str, set[str]], dict]:
    """Layer 2: Scan unreviewed GitHub Repository Security Advisories.

    Returns (findings, known_ids_by_repo_lower, stats).
    `known_ids_by_repo_lower` tracks every CVE/GHSA ID published as a GitHub repo
    advisory for each repo (whether matching our artifact or a sibling artifact),
    allowing Layer 3 to avoid monorepo false positives.
    """
    t0 = time.monotonic()
    adv_by_repo: dict[str, list[dict]] = {}
    errors: list[dict] = []
    fatal_errors: list[str] = []

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(gh_client.fetch_repo_advisories, r): r for r in unique_repos}
        for fut in as_completed(futs):
            repo = futs[fut]
            advs, err, is_fatal = fut.result()
            if is_fatal:
                fatal_errors.append(err or f"Fatal GitHub API error on {repo}")
            elif err is not None:
                errors.append({"repo": repo, "error": err})
            else:
                adv_by_repo[repo.lower()] = advs or []

    if fatal_errors:
        raise ScannerFailure(f"GitHub Repo Advisory scan aborted: {fatal_errors[0]}")
    if unique_repos and len(errors) / len(unique_repos) > 0.10:
        raise ScannerFailure(
            f"GitHub Repo Advisory scan had too many repo errors ({len(errors)}/{len(unique_repos)}): {errors[:3]}"
        )

    known_ids_by_repo: dict[str, set[str]] = {}
    candidate_matches: list[tuple[str, str, str, dict, dict]] = []
    candidate_ghsa_ids: set[str] = set()

    for repo_lower, advs in adv_by_repo.items():
        id_set: set[str] = set()
        for adv in advs:
            if adv.get("state") != "published" or adv.get("withdrawn_at"):
                continue
            if adv.get("ghsa_id"):
                id_set.add(adv["ghsa_id"].upper())
            if adv.get("cve_id"):
                id_set.add(adv["cve_id"].upper())
        known_ids_by_repo[repo_lower] = id_set

    for (coord, ver), repos in sorted(pkg_to_repos.items()):
        norm_coord = normalize_maven_coord(coord)
        for repo in repos:
            for adv in adv_by_repo.get(repo.lower()) or []:
                if adv.get("state") != "published" or adv.get("withdrawn_at"):
                    continue
                ghsa_id = adv.get("ghsa_id")
                if not ghsa_id:
                    continue
                for v in adv.get("vulnerabilities") or []:
                    pkg = v.get("package") or {}
                    if (pkg.get("ecosystem") or "").lower() != "maven":
                        continue
                    pname = (pkg.get("name") or "").strip()
                    if not pname or normalize_maven_coord(pname) != norm_coord:
                        continue
                    if version_in_ghsa_range(
                        ver, v.get("vulnerable_version_range"), v.get("patched_versions")
                    ):
                        candidate_matches.append((coord, ver, repo, adv, v))
                        candidate_ghsa_ids.add(ghsa_id)

    # Authoritative OSV precedence: defer any GHSA already reviewed & indexed with
    # Maven coverage in OSV to Layer 1.
    osv_client.prefetch_vulns(candidate_ghsa_ids, max_workers=max_workers)

    findings: list[dict] = []
    deferred_to_osv: list[str] = []
    seen_keys: set[tuple[str, str, str]] = set()
    for coord, ver, repo, adv, vuln in candidate_matches:
        ghsa_id = adv["ghsa_id"]
        osv_record = osv_client.get_vuln(ghsa_id)
        if osv_record is not None and any(
            ((aff.get("package") or {}).get("ecosystem") or "").lower() == "maven"
            for aff in (osv_record.get("affected") or [])
        ):
            if ghsa_id not in deferred_to_osv:
                deferred_to_osv.append(ghsa_id)
            continue
        key = (coord, ver, ghsa_id)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        ids = []
        if adv.get("cve_id"):
            ids.append(adv["cve_id"])
        ids.append(ghsa_id)
        score = _max_cvss_from_gh_advisory(adv)
        findings.append(
            {
                "pkg": f"{coord}@{ver}",
                "ids": ids,
                "severity": _format_severity(score),
                "sources": ["github-repo-advisory"],
                "fixed_in": (vuln.get("patched_versions") or "").strip(),
                "url": adv.get("html_url")
                or f"https://github.com/{repo}/security/advisories/{ghsa_id}",
                "repo": repo,
            }
        )

    repos_with_advs = sum(1 for advs in adv_by_repo.values() if advs)
    stats = {
        "repos_queried": len(unique_repos),
        "repos_with_advisories": repos_with_advs,
        "repo_errors": errors,
        "deferred_reviewed_ghsas": sorted(deferred_to_osv),
        "elapsed_s": round(time.monotonic() - t0, 2),
    }
    return findings, known_ids_by_repo, stats


def scan_osv_git_fallback(
    pkg_to_repos: dict[tuple[str, str], list[str]],
    known_ids_by_repo: dict[str, set[str]],
    osv_client: OsvClient,
    max_workers: int = 8,
) -> tuple[list[dict], dict]:
    """Layer 3: OSV GIT-range CVE fallback for non-GHSA CNAs (e.g. Apache CNA)."""
    t0 = time.monotonic()
    queries: list[dict] = []
    meta: list[tuple[str, str, str, str]] = []

    for (coord, ver), repos in sorted(pkg_to_repos.items()):
        artifact = coord.split(":", 1)[1] if ":" in coord else coord
        for repo in repos:
            repo_url = f"https://github.com/{repo}"
            urls = [repo_url]
            if repo_url.lower() != repo_url:
                urls.append(repo_url.lower())
            tags = candidate_git_tags(repo, artifact, ver)
            for u in urls:
                for tag in tags:
                    queries.append({"package": {"ecosystem": "GIT", "name": u}, "version": tag})
                    meta.append((coord, ver, repo, tag))

    batch = osv_client.querybatch(queries)

    raw_hits: dict[tuple[str, str, str], tuple[str, str]] = {}
    hit_cve_ids: set[str] = set()
    for (coord, ver, repo, tag), res in zip(meta, batch):
        for v in res.get("vulns") or []:
            vid = v.get("id") or ""
            # Only CVE-* records (exclude OSS-Fuzz OSV-* internal fuzzing bugs).
            if not vid.startswith("CVE-"):
                continue
            raw_hits.setdefault((coord, ver, vid), (repo, tag))
            hit_cve_ids.add(vid)

    osv_client.prefetch_vulns(hit_cve_ids, max_workers=max_workers)

    # Also prefetch any GHSA aliases referenced by those CVEs so we can defer
    # reviewed GHSAs to Layer 1.
    ghsa_aliases: set[str] = set()
    for vid in hit_cve_ids:
        vdata = osv_client.get_vuln(vid) or {}
        for a in vdata.get("aliases") or []:
            if a.startswith("GHSA-"):
                ghsa_aliases.add(a)
    osv_client.prefetch_vulns(ghsa_aliases, max_workers=max_workers)

    findings: list[dict] = []
    skipped_layer1 = 0
    skipped_layer2 = 0
    for (coord, ver, vid), (repo, _tag) in sorted(raw_hits.items()):
        vdata = osv_client.get_vuln(vid) or {}
        aliases = list(vdata.get("aliases") or [])

        # Defer to Layer 1 if OSV already maps this CVE or any GHSA alias to Maven/OSV.
        has_maven = any(
            ((aff.get("package") or {}).get("ecosystem") or "").lower() == "maven"
            for aff in (vdata.get("affected") or [])
        )
        has_osv_ghsa = any(
            a.startswith("GHSA-") and osv_client.get_vuln(a) is not None for a in aliases
        )
        if has_maven or has_osv_ghsa:
            skipped_layer1 += 1
            continue

        # Defer to Layer 2 if this repo already published a GitHub Repo Advisory for
        # this CVE or GHSA alias (Layer 2 has exact per-artifact Maven scoping).
        repo_known = known_ids_by_repo.get(repo.lower()) or set()
        if vid.upper() in repo_known or any(a.upper() in repo_known for a in aliases):
            skipped_layer2 += 1
            continue

        ids = [vid] + [a for a in aliases if a != vid]
        score = _max_cvss_from_osv_vuln(vdata)
        findings.append(
            {
                "pkg": f"{coord}@{ver}",
                "ids": ids,
                "severity": _format_severity(score),
                "sources": ["osv-git"],
                "fixed_in": "",
                "url": f"https://osv.dev/vulnerability/{vid}",
                "repo": repo,
            }
        )

    stats = {
        "queries_sent": len(queries),
        "raw_cve_hits": len(raw_hits),
        "deferred_to_layer1": skipped_layer1,
        "deferred_to_layer2": skipped_layer2,
        "elapsed_s": round(time.monotonic() - t0, 2),
    }
    return findings, stats


def _severity_sort_key(sev: str) -> tuple[int, float]:
    s = parse_score_value(sev)
    return (0, 0.0) if s is None else (1, -s)


def _is_blocking(sev: str, threshold: float) -> bool:
    s = parse_score_value(sev)
    return s is None or s >= threshold


def merge_and_filter_findings(
    raw_findings: list[dict], active_suppressions: dict[str, dict]
) -> tuple[list[dict], list[dict]]:
    """Deduplicate findings across layers and apply osv-scanner.toml suppressions."""
    merged: list[dict] = []
    for f in raw_findings:
        pkg = f["pkg"]
        ids_upper = {i.upper() for i in f["ids"]}
        match = None
        for existing in merged:
            if existing["pkg"] == pkg and (
                ids_upper & {i.upper() for i in existing["ids"]}
            ):
                match = existing
                break
        if match is None:
            merged.append(
                {
                    "pkg": pkg,
                    "ids": list(dict.fromkeys(f["ids"])),
                    "severity": f["severity"],
                    "sources": list(dict.fromkeys(f.get("sources") or [])),
                    "fixed_in": f.get("fixed_in") or "",
                    "url": f.get("url") or "",
                }
            )
        else:
            for i in f["ids"]:
                if i not in match["ids"]:
                    match["ids"].append(i)
            for s in f.get("sources") or []:
                if s not in match["sources"]:
                    match["sources"].append(s)
            old_num = parse_score_value(match["severity"])
            new_num = parse_score_value(f["severity"])
            if old_num is None and new_num is not None:
                match["severity"] = _format_severity(new_num)
            elif old_num is not None and new_num is not None:
                match["severity"] = _format_severity(max(old_num, new_num))
            if not match["fixed_in"] and f.get("fixed_in"):
                match["fixed_in"] = f["fixed_in"]
            if not match["url"] and f.get("url"):
                match["url"] = f["url"]

    unsuppressed: list[dict] = []
    suppressed: list[dict] = []
    for item in merged:
        matched_sup = None
        for vid in item["ids"]:
            if vid.upper() in active_suppressions:
                matched_sup = active_suppressions[vid.upper()]
                break
        if matched_sup is not None:
            sup_copy = dict(item)
            sup_copy["suppressed_by"] = matched_sup["id"]
            suppressed.append(sup_copy)
        else:
            unsuppressed.append(item)

    unsuppressed.sort(key=lambda x: (_severity_sort_key(x["severity"]), x["pkg"], x["ids"]))
    suppressed.sort(key=lambda x: (_severity_sort_key(x["severity"]), x["pkg"], x["ids"]))
    return unsuppressed, suppressed


def render_markdown_summary(report: dict, threshold: float) -> str:
    summary = report["summary"]
    cov = report["coverage"]
    findings = report["findings"]
    lines = [
        "## Security Scan Findings (Exhaustive Multi-Layer)",
        "",
        f"- Total findings (any severity): `{summary['total_findings']}` "
        f"(OSV Maven: `{summary['by_source'].get('osv-maven', 0)}`, "
        f"GitHub Repo Advisories: `{summary['by_source'].get('github-repo-advisory', 0)}`, "
        f"OSV GIT: `{summary['by_source'].get('osv-git', 0)}`)",
        f"- Blocking findings (CVSS >= {threshold:g}, or unscored; PR-blocking): `{summary['high_count']}`",
        f"- Unscored/UNKNOWN findings: `{summary['unknown_count']}` (all blocking)",
        f"- Suppressed by `osv-scanner.toml`: `{summary['suppressed_count']}`",
    ]
    if report.get("expired_suppressions"):
        exp_ids = ", ".join(e["id"] for e in report["expired_suppressions"])
        lines.append(f"- Expired suppressions (re-evaluated): `{exp_ids}`")

    if findings:
        lines += [
            "",
            "All findings (sorted by severity desc):",
            "",
            "| Severity | Package | IDs | Source | Fixed In |",
            "|---|---|---|---|---|",
        ]
        for f in findings:
            ids_str = ",".join(f["ids"])
            src_str = ",".join(f.get("sources") or [])
            fixed_str = f.get("fixed_in") or "—"
            lines.append(f"| {f['severity']} | {f['pkg']} | {ids_str} | {src_str} | {fixed_str} |")

    lines += [
        "",
        "### Coverage & Feed Health",
        "",
        f"- SBOM components: `{cov['components_total']}` "
        f"(GitHub repo mapped: `{cov['components_mapped']}/{cov['components_total']}` — "
        f"`{cov['mapped_from_bom']}` via `bom.json`, `{cov['mapped_from_deps_dev']}` via `deps.dev`)",
        f"- Layer 2 (GitHub Repo Advisories): `{cov['layer2']['repos_queried']}` repos queried "
        f"(`{cov['layer2']['repos_with_advisories']}` with advisories, "
        f"`{len(cov['layer2']['repo_errors'])}` non-fatal errors, `{cov['layer2']['elapsed_s']}s`)",
        f"- Layer 3 (OSV GIT CVE fallback): `{cov['layer3']['queries_sent']}` queries "
        f"(`{cov['layer3']['raw_cve_hits']}` raw CVE hits, `{cov['layer3']['elapsed_s']}s`)",
    ]
    if cov["unmapped_components"]:
        unmapped_str = ", ".join(f"`{u}`" for u in cov["unmapped_components"])
        lines.append(
            f"- Unmapped non-GitHub components (covered by Layer 1 OSV Maven only): {unmapped_str}"
        )
    return "\n".join(lines) + "\n"


def run_scan(
    bom_path: str,
    osv_out_path: str | None,
    config_path: str | None,
    github_auth: str = "auto",
    use_deps_dev: bool = True,
    threshold: float = 7.0,
    max_workers: int = 8,
) -> dict:
    bom_file = Path(bom_path)
    if not bom_file.is_file():
        raise ScannerFailure(f"SBOM file not found: {bom_path}")
    try:
        bom = json.loads(bom_file.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ScannerFailure(f"Invalid CycloneDX SBOM JSON: {exc}") from exc
    components = bom.get("components")
    if not isinstance(components, list) or len(components) == 0:
        raise ScannerFailure("CycloneDX SBOM contains no components")

    active_suppressions, expired_suppressions = load_suppressions(config_path)
    osv_client = OsvClient()
    gh_client = GitHubClient(auth_mode=github_auth)

    # Layer 1: OSV-Scanner Maven PURL results
    if osv_out_path:
        layer1_findings = parse_osv_scanner_json(osv_out_path)
    else:
        layer1_findings = scan_osv_maven_direct(components, osv_client)

    # Map SBOM components -> upstream GitHub repositories
    pkg_to_repos: dict[tuple[str, str], list[str]] = {}
    all_repos: dict[str, str] = {}
    mapped_from_bom = 0
    needs_deps_dev: list[tuple[str, str, str]] = []
    for c in components:
        grp = (c.get("group") or "").strip()
        name = (c.get("name") or "").strip()
        ver = (c.get("version") or "").strip()
        if not name or not ver:
            continue
        coord = f"{grp}:{name}" if grp else name
        repos = extract_github_repos_from_component(c)
        if repos:
            mapped_from_bom += 1
            pkg_to_repos[(coord, ver)] = repos
            for r in repos:
                all_repos.setdefault(r.lower(), r)
        else:
            needs_deps_dev.append((grp, name, ver))

    mapped_from_deps_dev = 0
    unmapped: list[str] = []
    if use_deps_dev and needs_deps_dev:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(needs_deps_dev))) as pool:
            futs = {
                pool.submit(fetch_deps_dev_repo, grp, name, ver): (grp, name, ver)
                for grp, name, ver in needs_deps_dev
            }
            for fut in as_completed(futs):
                grp, name, ver = futs[fut]
                coord = f"{grp}:{name}" if grp else name
                repo = fut.result()
                if repo:
                    mapped_from_deps_dev += 1
                    pkg_to_repos[(coord, ver)] = [repo]
                    all_repos.setdefault(repo.lower(), repo)
                else:
                    unmapped.append(f"{coord}@{ver}")
    else:
        for grp, name, ver in needs_deps_dev:
            coord = f"{grp}:{name}" if grp else name
            unmapped.append(f"{coord}@{ver}")
    unmapped.sort()

    unique_repos = sorted(all_repos.values(), key=str.lower)

    # Layer 2: Unreviewed GitHub Repository Security Advisories
    layer2_findings, known_ids_by_repo, layer2_stats = scan_github_repo_advisories(
        pkg_to_repos, unique_repos, gh_client, osv_client, max_workers=max_workers
    )

    # Layer 3: OSV GIT-range CVE fallback for non-GHSA CNAs
    layer3_findings, layer3_stats = scan_osv_git_fallback(
        pkg_to_repos, known_ids_by_repo, osv_client, max_workers=max_workers
    )

    unsuppressed, suppressed = merge_and_filter_findings(
        layer1_findings + layer2_findings + layer3_findings, active_suppressions
    )

    high_count = sum(1 for f in unsuppressed if _is_blocking(f["severity"], threshold))
    unknown_count = sum(1 for f in unsuppressed if f["severity"] == "UNKNOWN")
    by_source: dict[str, int] = {}
    for f in unsuppressed:
        for s in f.get("sources") or []:
            by_source[s] = by_source.get(s, 0) + 1

    return {
        "summary": {
            "total_findings": len(unsuppressed),
            "high_count": high_count,
            "unknown_count": unknown_count,
            "suppressed_count": len(suppressed),
            "by_source": by_source,
        },
        "coverage": {
            "components_total": len(components),
            "components_mapped": mapped_from_bom + mapped_from_deps_dev,
            "mapped_from_bom": mapped_from_bom,
            "mapped_from_deps_dev": mapped_from_deps_dev,
            "unmapped_components": unmapped,
            "layer2": layer2_stats,
            "layer3": layer3_stats,
        },
        "findings": unsuppressed,
        "suppressed": suppressed,
        "expired_suppressions": expired_suppressions,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Exhaustive multi-layer CycloneDX SBOM scan.")
    parser.add_argument("--bom", required=True, help="Path to CycloneDX bom.json")
    parser.add_argument(
        "--osv-out",
        help="Path to raw osv-scanner JSON output (if omitted, queries OSV Maven directly)",
    )
    parser.add_argument("--config", help="Path to osv-scanner.toml for [[IgnoredVulns]]")
    parser.add_argument("--all-findings-out", help="Write merged all-findings JSON array here")
    parser.add_argument("--report-out", help="Write full diagnostic report JSON here")
    parser.add_argument("--summary-md", help="Write/append Markdown summary here")
    parser.add_argument("--github-output", help="Append GitHub Actions step outputs here")
    parser.add_argument(
        "--github-auth",
        choices=("auto", "env", "gh", "none"),
        default="auto",
        help="GitHub API auth mechanism (default: auto)",
    )
    parser.add_argument(
        "--no-deps-dev",
        action="store_true",
        help="Skip deps.dev fallback for components missing GitHub URLs in bom.json",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=7.0,
        help="CVSS blocking threshold for high_count (default: 7.0)",
    )
    args = parser.parse_args(argv)

    try:
        report = run_scan(
            bom_path=args.bom,
            osv_out_path=args.osv_out,
            config_path=args.config,
            github_auth=args.github_auth,
            use_deps_dev=not args.no_deps_dev,
            threshold=args.threshold,
        )
    except ScannerFailure as exc:
        print(f"::error::{exc}", file=sys.stderr)
        return 2

    findings = report["findings"]
    summary = report["summary"]
    cov = report["coverage"]

    if args.all_findings_out:
        Path(args.all_findings_out).write_text(
            json.dumps(findings, indent=2) + "\n", encoding="utf-8"
        )
    if args.report_out:
        Path(args.report_out).write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8"
        )
    if args.summary_md:
        md = render_markdown_summary(report, args.threshold)
        with open(args.summary_md, "a", encoding="utf-8") as fh:
            fh.write(md)
    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as fh:
            fh.write(f"total_findings={summary['total_findings']}\n")
            fh.write(f"high_count={summary['high_count']}\n")
            fh.write(f"unknown_count={summary['unknown_count']}\n")

    print(
        f"Security Scan: {summary['total_findings']} total findings, "
        f"{summary['high_count']} blocking (CVSS>={args.threshold:g} or unscored), "
        f"{summary['suppressed_count']} suppressed "
        f"[mapped {cov['components_mapped']}/{cov['components_total']} SBOM components to "
        f"{cov['layer2']['repos_queried']} GitHub repos]"
    )
    if findings:
        print("")
        print("All findings (sorted by severity desc):")
        for f in findings:
            src = ",".join(f.get("sources") or [])
            fixed = f" (fixed: {f['fixed_in']})" if f.get("fixed_in") else ""
            print(f"  [{f['severity']}] {f['pkg']}  {', '.join(f['ids'])}  [{src}]{fixed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
