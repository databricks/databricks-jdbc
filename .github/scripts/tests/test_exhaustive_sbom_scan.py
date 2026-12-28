import datetime as dt
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "exhaustive-sbom-scan.py"
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("exhaustive_sbom_scan", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class FakeGitHubClient:
    def __init__(self, responses):
        self._responses = {k.lower(): v for k, v in responses.items()}

    def fetch_repo_advisories(self, owner_repo, max_pages=10):
        return self._responses.get(owner_repo.lower(), ([], None, False))


class FakeOsvClient:
    def __init__(self, vulns=None, batch_fn=None):
        self._vulns = dict(vulns or {})
        self._batch_fn = batch_fn

    def get_vuln(self, vuln_id):
        return self._vulns.get(vuln_id)

    def prefetch_vulns(self, vuln_ids, max_workers=8):
        return None

    def querybatch(self, queries):
        if self._batch_fn:
            return self._batch_fn(queries)
        return [{} for _ in queries]


class TestMavenVersionsAndRanges(unittest.TestCase):
    def test_maven_version_ordering(self):
        self.assertEqual(mod.cmp_maven_version("4.2.18.Final", "4.2.18"), 0)
        self.assertLess(mod.cmp_maven_version("4.2.18.Final", "4.2.19.Final"), 0)
        self.assertGreater(mod.cmp_maven_version("2.21.10", "2.21.5"), 0)
        self.assertLess(mod.cmp_maven_version("2.18.12", "2.18.13"), 0)
        self.assertLess(mod.cmp_maven_version("1.0.0-RC1", "1.0.0"), 0)
        self.assertLess(mod.cmp_maven_version("1.0.0-alpha", "1.0.0-beta"), 0)
        self.assertEqual(mod.cmp_maven_version("33.8.0-jre", "33.8.0"), 0)
        self.assertEqual(mod.cmp_maven_version("1.0", "1.0.0"), 0)

    def test_netty_and_jackson_ranges(self):
        self.assertTrue(
            mod.version_in_ghsa_range("4.2.18.Final", ">= 4.2.0.Final, <= 4.2.19.Final", "4.2.20.Final")
        )
        self.assertFalse(
            mod.version_in_ghsa_range("4.2.22.Final", ">= 4.2.0.Final, <= 4.2.19.Final", "4.2.20.Final")
        )
        self.assertTrue(
            mod.version_in_ghsa_range("2.18.12", ">= 2.6.0, < 2.21.10", "2.21.10")
        )
        self.assertFalse(
            mod.version_in_ghsa_range("2.21.10", ">= 2.6.0, < 2.21.10", "2.21.10")
        )

    def test_open_ended_lower_only_range_with_patched_versions(self):
        # Matches GHSA-rx4g-qxm6-238r's 4.1 entry
        self.assertTrue(
            mod.version_in_ghsa_range("4.1.135.Final", ">= 4.1.0.Final", "4.1.140.Final")
        )
        self.assertFalse(
            mod.version_in_ghsa_range("4.1.140.Final", ">= 4.1.0.Final", "4.1.140.Final")
        )
        self.assertFalse(
            mod.version_in_ghsa_range("4.2.22.Final", ">= 4.1.0.Final", "4.1.140.Final")
        )
        # Multi-branch lower-only must not falsely exempt an unpatched higher branch
        self.assertTrue(
            mod.version_in_ghsa_range("4.2.18.Final", ">= 4.0.0", "4.1.140.Final, 4.2.20.Final")
        )
        self.assertFalse(
            mod.version_in_ghsa_range("4.2.20.Final", ">= 4.0.0", "4.1.140.Final, 4.2.20.Final")
        )
        # Unfixed 0-day (no patched_versions) stays vulnerable
        self.assertTrue(mod.version_in_ghsa_range("1.5.0", ">= 1.0.0", ""))

    def test_patched_same_branch_guard_prevents_maintainer_range_typos(self):
        # Matches GHSA-5gvw-p9qm-jgwh (range typo <= 2.22.0 with patched 2.21.5)
        self.assertFalse(
            mod.version_in_ghsa_range("2.21.10", ">= 2.21.0, <= 2.22.0", "2.21.5")
        )
        # Matches GHSA-735f-pc8j-v9w8 (multi-branch patched list under single <4.28.2 range)
        self.assertFalse(
            mod.version_in_ghsa_range("3.25.5", "<4.28.2", "3.25.5, 4.27.5, 4.28.2")
        )
        # Still flags genuinely unpatched earlier release on the same branch
        self.assertTrue(
            mod.version_in_ghsa_range("3.25.4", "<4.28.2", "3.25.5, 4.27.5, 4.28.2")
        )


class TestCvssAndRepoExtraction(unittest.TestCase):
    def test_cvss3_base_scores(self):
        # GHSA-qhw9-p586-v948 (Netty High 7.5)
        self.assertEqual(
            mod.compute_cvss3_base_score("CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:N/I:H/A:N"), 7.5
        )
        # GHSA-7hwq-8cqw-2vx2 (lz4-java Low 3.7)
        self.assertEqual(
            mod.compute_cvss3_base_score("CVSS:3.1/AV:N/AC:H/PR:N/UI:N/S:U/C:L/I:N/A:N"), 3.7
        )
        # Critical 9.8
        self.assertEqual(
            mod.compute_cvss3_base_score("CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"), 9.8
        )
        # Changed scope
        self.assertEqual(
            mod.compute_cvss3_base_score("CVSS:3.1/AV:N/AC:L/PR:L/UI:R/S:C/C:L/I:L/A:N"), 5.4
        )
        self.assertIsNone(mod.compute_cvss3_base_score("CVSS:4.0/AV:N"))
        self.assertIsNone(mod.compute_cvss3_base_score("not-a-vector"))

    def test_github_repo_extraction(self):
        comp = {
            "externalReferences": [
                {"type": "website", "url": "https://github.com/FasterXML/jackson"},
                {"type": "vcs", "url": "https://github.com/netty/netty/netty-buffer"},
            ]
        }
        self.assertEqual(
            mod.extract_github_repos_from_component(comp),
            ["netty/netty", "FasterXML/jackson"],
        )
        self.assertEqual(
            mod.extract_github_repo_from_url("scm:git:git@github.com:apache/thrift.git"),
            "apache/thrift",
        )
        self.assertIsNone(
            mod.extract_github_repo_from_url("https://bitbucket.org/connect2id/nimbus-jose-jwt")
        )


class TestSuppressionsAndOsvParsing(unittest.TestCase):
    def test_suppressions_active_and_expired(self):
        toml_text = (
            '[[IgnoredVulns]]\n'
            'id = "CVE-2026-11111"\n'
            'reason = "active"\n'
            'ignoreUntil = 2027-01-01\n\n'
            '[[IgnoredVulns]]\n'
            'id = "CVE-2025-22222"\n'
            'reason = "expired"\n'
            'ignoreUntil = 2026-01-01\n\n'
            '[[IgnoredVulns]]\n'
            'id = "CVE-2026-33333"\n'
            'reason = """\nmultiline\n"""\n'
        )
        with tempfile.TemporaryDirectory() as td:
            cfg = Path(td) / "osv-scanner.toml"
            cfg.write_text(toml_text, encoding="utf-8")
            active, expired = mod.load_suppressions(str(cfg), today=dt.date(2026, 12, 28))
            self.assertIn("CVE-2026-11111", active)
            self.assertIn("CVE-2026-33333", active)
            self.assertNotIn("CVE-2025-22222", active)
            self.assertEqual([e["id"] for e in expired], ["CVE-2025-22222"])

        # Also verify fallback TOML parser independently
        parsed = mod._parse_toml_fallback(toml_text)
        self.assertEqual(len(parsed["IgnoredVulns"]), 3)
        self.assertEqual(parsed["IgnoredVulns"][2]["id"], "CVE-2026-33333")

    def test_osv_scanner_json_fail_closed_and_vector_resolution(self):
        with tempfile.TemporaryDirectory() as td:
            bad = Path(td) / "bad.json"
            bad.write_text('{"no_results": true}', encoding="utf-8")
            with self.assertRaises(mod.ScannerFailure):
                mod.parse_osv_scanner_json(str(bad))

            good = Path(td) / "good.json"
            good.write_text(
                json.dumps(
                    {
                        "results": [
                            {
                                "packages": [
                                    {
                                        "package": {"name": "foo:bar", "version": "1.0"},
                                        "vulnerabilities": [
                                            {
                                                "id": "GHSA-aaaa-bbbb-cccc",
                                                "aliases": ["CVE-2026-99999"],
                                                "severity": [
                                                    {
                                                        "type": "CVSS_V3",
                                                        "score": "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:N/I:H/A:N",
                                                    }
                                                ],
                                            },
                                            {
                                                "id": "GHSA-dddd-eeee-ffff",
                                                "aliases": [],
                                                "severity": [],
                                            },
                                        ],
                                        "groups": [
                                            {"ids": ["GHSA-aaaa-bbbb-cccc"], "max_severity": ""},
                                            {"ids": ["GHSA-dddd-eeee-ffff"], "max_severity": ""},
                                        ],
                                    }
                                ]
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            parsed = mod.parse_osv_scanner_json(str(good))
            by_id = {f["ids"][0]: f for f in parsed}
            self.assertEqual(by_id["GHSA-aaaa-bbbb-cccc"]["severity"], "7.5")
            self.assertEqual(by_id["GHSA-dddd-eeee-ffff"]["severity"], "UNKNOWN")


class TestLayer2AndLayer3Integration(unittest.TestCase):
    def test_layer2_defers_reviewed_osv_maven_keeps_unreviewed(self):
        adv_unreviewed = {
            "ghsa_id": "GHSA-qhw9-p586-v948",
            "cve_id": "CVE-2026-147424",
            "state": "published",
            "cvss": {"score": 7.5, "vector_string": None},
            "html_url": "https://github.com/netty/netty/security/advisories/GHSA-qhw9-p586-v948",
            "vulnerabilities": [
                {
                    "package": {"ecosystem": "maven", "name": "io.netty:netty-buffer"},
                    "vulnerable_version_range": ">= 4.2.0.Final, <= 4.2.19.Final",
                    "patched_versions": "4.2.20.Final",
                }
            ],
        }
        adv_reviewed_in_osv = {
            "ghsa_id": "GHSA-5gvw-p9qm-jgwh",
            "cve_id": "CVE-2026-59889",
            "state": "published",
            "cvss": {"score": 6.5, "vector_string": None},
            "vulnerabilities": [
                {
                    "package": {"ecosystem": "maven", "name": "io.netty:netty-buffer"},
                    "vulnerable_version_range": ">= 4.2.0.Final, <= 4.2.25.Final",
                    "patched_versions": "",
                }
            ],
        }
        adv_withdrawn = {
            "ghsa_id": "GHSA-0000-0000-0000",
            "cve_id": "CVE-2026-00001",
            "state": "published",
            "withdrawn_at": "2026-12-20T00:00:00Z",
            "vulnerabilities": [
                {
                    "package": {"ecosystem": "maven", "name": "io.netty:netty-buffer"},
                    "vulnerable_version_range": ">= 4.0.0",
                    "patched_versions": "",
                }
            ],
        }
        gh = FakeGitHubClient(
            {"netty/netty": ([adv_unreviewed, adv_reviewed_in_osv, adv_withdrawn], None, False)}
        )
        osv = FakeOsvClient(
            vulns={
                "GHSA-5gvw-p9qm-jgwh": {
                    "id": "GHSA-5gvw-p9qm-jgwh",
                    "affected": [{"package": {"ecosystem": "Maven", "name": "io.netty:netty-buffer"}}],
                }
            }
        )
        findings, known, stats = mod.scan_github_repo_advisories(
            {("io.netty:netty-buffer", "4.2.18.Final"): ["netty/netty"]},
            ["netty/netty"],
            gh,
            osv,
        )
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["ids"], ["CVE-2026-147424", "GHSA-qhw9-p586-v948"])
        self.assertEqual(findings[0]["severity"], "7.5")
        self.assertEqual(stats["deferred_reviewed_ghsas"], ["GHSA-5gvw-p9qm-jgwh"])
        self.assertIn("CVE-2026-147424", known["netty/netty"])

    def test_layer2_fails_closed_on_rate_limit(self):
        gh = FakeGitHubClient({"netty/netty": (None, "HTTP 403 rate limit exhausted", True)})
        with self.assertRaises(mod.ScannerFailure):
            mod.scan_github_repo_advisories(
                {("io.netty:netty-buffer", "4.2.18.Final"): ["netty/netty"]},
                ["netty/netty"],
                gh,
                FakeOsvClient(),
            )

    def test_layer3_catches_non_ghsa_cna_cve_and_skips_monorepo_sibling(self):
        def fake_batch(queries):
            out = []
            for q in queries:
                name = q["package"]["name"]
                ver = q["version"]
                if name == "https://github.com/netty/netty" and ver == "netty-4.2.18.Final":
                    out.append(
                        {
                            "vulns": [
                                {"id": "CVE-2026-147404"},  # sibling netty-handler, known to Layer 2
                                {"id": "OSV-2024-999"},     # OSS-Fuzz, must be dropped
                            ]
                        }
                    )
                elif name == "https://github.com/apache/thrift" and ver == "v0.24.0":
                    out.append({"vulns": [{"id": "CVE-2026-99001"}]})  # Apache CNA GIT-only CVE
                else:
                    out.append({})
            return out

        osv = FakeOsvClient(
            vulns={
                "CVE-2026-147404": {
                    "id": "CVE-2026-147404",
                    "aliases": ["GHSA-5cgp-5hw5-r2v7"],
                    "affected": [],
                },
                "CVE-2026-99001": {
                    "id": "CVE-2026-99001",
                    "aliases": [],
                    "affected": [],
                    "severity": [
                        {
                            "type": "CVSS_V3",
                            "score": "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H",
                        }
                    ],
                },
            },
            batch_fn=fake_batch,
        )
        known_layer2 = {"netty/netty": {"CVE-2026-147404", "GHSA-5cgp-5hw5-r2v7"}}
        findings, stats = mod.scan_osv_git_fallback(
            {
                ("io.netty:netty-buffer", "4.2.18.Final"): ["netty/netty"],
                ("org.apache.thrift:libthrift", "0.24.0"): ["apache/thrift"],
            },
            known_layer2,
            osv,
        )
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["pkg"], "org.apache.thrift:libthrift@0.24.0")
        self.assertEqual(findings[0]["ids"], ["CVE-2026-99001"])
        self.assertEqual(findings[0]["severity"], "9.8")
        self.assertEqual(stats["deferred_to_layer2"], 1)

    def test_merge_dedupe_suppress_and_sort_unknown_first(self):
        raw = [
            {
                "pkg": "io.netty:netty-buffer@4.2.18.Final",
                "ids": ["CVE-2026-147424"],
                "severity": "7.5",
                "sources": ["osv-maven"],
                "fixed_in": "",
                "url": "",
            },
            {
                "pkg": "io.netty:netty-buffer@4.2.18.Final",
                "ids": ["CVE-2026-147424", "GHSA-qhw9-p586-v948"],
                "severity": "7.5",
                "sources": ["github-repo-advisory"],
                "fixed_in": "4.2.20.Final",
                "url": "https://example.test",
            },
            {
                "pkg": "foo:bar@1.0",
                "ids": ["GHSA-1111-2222-3333"],
                "severity": "UNKNOWN",
                "sources": ["github-repo-advisory"],
                "fixed_in": "",
                "url": "",
            },
            {
                "pkg": "org.apache.thrift:libthrift@0.24.0",
                "ids": ["CVE-2026-41602"],
                "severity": "8.0",
                "sources": ["osv-git"],
                "fixed_in": "",
                "url": "",
            },
        ]
        unsup, sup = mod.merge_and_filter_findings(
            raw, {"CVE-2026-41602": {"id": "CVE-2026-41602", "reason": "Go only"}}
        )
        self.assertEqual(len(sup), 1)
        self.assertEqual(sup[0]["suppressed_by"], "CVE-2026-41602")
        self.assertEqual(len(unsup), 2)
        # UNKNOWN sorts before numeric 7.5
        self.assertEqual(unsup[0]["severity"], "UNKNOWN")
        self.assertEqual(unsup[1]["severity"], "7.5")
        self.assertEqual(unsup[1]["sources"], ["osv-maven", "github-repo-advisory"])
        self.assertEqual(unsup[1]["fixed_in"], "4.2.20.Final")


if __name__ == "__main__":
    unittest.main()
