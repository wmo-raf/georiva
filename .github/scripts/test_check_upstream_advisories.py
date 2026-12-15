"""The upstream advisory check, run whole against a fake GitHub and PyPI. `just advisories-test`."""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import check_upstream_advisories as check


def advisory(id, range, fixed, *, package="wagtail", severity="medium", summary="A problem"):
    return {
        "ghsa_id": id,
        "severity": severity,
        "summary": summary,
        "html_url": f"https://github.com/advisories/{id}",
        "vulnerabilities": [
            {
                "package": {"ecosystem": "pip", "name": package},
                "vulnerable_version_range": range,
                "patched_versions": fixed,
            }
        ],
    }


class FakeGitHub:
    def __init__(self, advisories):
        self.by_repository = advisories
        self.known_to_dependabot = set()
        self.issues = {}  # title -> everything said on the issue

    def advisories(self, repository):
        found = self.by_repository.get(repository, [])
        if isinstance(found, Exception):
            raise found
        return found

    def dependabot_knows(self, advisory_id):
        return advisory_id in self.known_to_dependabot

    def open_issues(self):
        return {title: (title, text) for title, text in self.issues.items()}

    def create_issue(self, title, body):
        assert title not in self.issues
        self.issues[title] = body

    def comment(self, issue, body):
        self.issues[issue] += body


class UpstreamAdvisoriesTests(unittest.TestCase):
    def setUp(self):
        self.locked = {"georiva": [("wagtail", "7.4.4")], "titiler-app": []}
        self.repositories = {"wagtail": "wagtail/wagtail"}
        self.config = ""
        self.github = FakeGitHub({})

    def run_check(self):
        """Run the check; returns (exit code, what it printed)."""
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for project, packages in self.locked.items():
                (root / project).mkdir()
                (root / project / "uv.lock").write_text(
                    f'[[package]]\nname = "{project}"\nversion = "1.0"\nsource = {{ editable = "." }}\n'
                    + "".join(
                        f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
                        'source = { registry = "https://pypi.org/simple" }\n'
                        for name, version in packages
                    )
                )
            (root / ".github").mkdir()
            (root / ".github/upstream-advisories.toml").write_text(self.config)
            with contextlib.redirect_stdout(io.StringIO()) as out:
                code = check.run(root, self.github, self.repositories.get)
        return code, out.getvalue()

    def test_the_wagtail_fixes_dependabot_missed_are_reported(self):
        """The case behind #978, with the advisories' own ranges."""
        fixed = "7.4.5, 8.0.2, 8.1.1"
        self.github.by_repository["wagtail/wagtail"] = [
            advisory("GHSA-88jr-pf7x-vj57", "<=7.4.4, 8.0-8.0.1, 8.1", fixed),
            advisory("GHSA-mmv3-g3fm-h5p5", "<=7.4.4, 8.0-8.0.1, 8.1", fixed, severity="high"),
            advisory("GHSA-c5rv-9mj8-cg2c", "<7.4.5, 8.0-8.0.1, 8.1", fixed),
            advisory("GHSA-8wrj-7wfc-w73m", "8.0-8.0.1, 8.1", "8.0.2, 8.1.1"),
        ]

        code, _ = self.run_check()

        self.assertEqual(code, 0)
        [(title, body)] = self.github.issues.items()
        self.assertEqual(title, "Upstream security advisories for wagtail")
        for reported in ("GHSA-88jr-pf7x-vj57", "GHSA-mmv3-g3fm-h5p5", "GHSA-c5rv-9mj8-cg2c"):
            self.assertIn(reported, body)
        self.assertNotIn("GHSA-8wrj-7wfc-w73m", body)
        self.assertIn("7.4.4 in `georiva/uv.lock`", body)

    def reported(self, locked, range, fixed):
        """What the issue says about one advisory, or "" when there is none."""
        self.locked = {"georiva": [("wagtail", locked)], "titiler-app": []}
        self.github = FakeGitHub({"wagtail/wagtail": [advisory("GHSA-1", range, fixed)]})
        self.run_check()
        return "".join(self.github.issues.values())

    def test_ranges_as_projects_write_them(self):
        cases = [
            # (locked, range, fixed in, applies)
            ("2.8.0", ">=1.26.0, <2.8.1", "2.8.1", True),
            ("1.25.0", ">=1.26.0,<2.8.1", "2.8.1", False),
            ("12.3.0", "11.1.0 - 12.3.0", "13.0.0", True),
            ("11.0.0", "11.1.0 - 12.3.0", "13.0.0", False),
            ("4.10.0", "= 4.14.7", "4.14.8", False),
            ("4.14.7", "= 4.14.7", "4.14.8", True),
            ("4.15.1", ">= 4.5.0, <= 4.16.0", None, True),
            ("4.17.0", ">= 4.5.0, <= 4.16.0", "", False),
            ("1.5", ">= 1.0 < 2.0", "2.0", True),
            ("3.0", ">= 1.0", None, True),
            ("2.5", "< 1.9 || >= 2.0, < 2.6", "1.9, 2.6", True),
            ("1.9.5", "< 1.9 || >= 2.0, < 2.6", "1.9, 2.6", False),
            # A range that starts or ends past the last fix is still open there.
            ("8.1", "<7.4.5, >=8.0", "7.4.5", True),
            ("2.9", ">=1.0, <=3.0", "2.8", True),
            ("7.4.4", ">=7.4.3, <7.4.5", "7.4.1, 7.4.5", True),
            # A range that never ends does, at the fix.
            ("2026.11.20", ">=2019.03.09", "2026.10.18", False),
            ("3.14.5", ">=2,<=3.14.4", "3.14.4", False),
            # The fixes settle what this range, read literally, gets wrong.
            ("7.4.4", "<7.0.10, <7.4.4, <8.0.1", "7.0.10, 7.4.4, 8.0.1", False),
            ("7.4.3", "<7.0.10, <7.4.4, <8.0.1", "7.0.10, 7.4.4, 8.0.1", True),
        ]
        for locked, range, fixed, expected in cases:
            with self.subTest(locked=locked, range=range):
                said = self.reported(locked, range, fixed)
                self.assertEqual("GHSA-1" in said, expected)
                self.assertNotIn("could not read", said)

    def test_a_range_that_cannot_be_read_is_reported_as_such(self):
        # The last three may mean the whole 7.4 series, or 7.4 alone.
        for range in ("all versions before the fix", "5.x", "1.2 and below", "", None, "7.4", "5.2-7.4", "<=7.4"):
            with self.subTest(range=range):
                self.assertIn("could not read this range", self.reported("7.4.4", range, "7.4.5"))

    def test_a_version_past_every_fix_is_safe_whatever_the_range_says(self):
        self.assertEqual(self.reported("7.4.5", "all earlier versions", "7.4.5"), "")

    def test_low_severity_ignored_and_dependabot_ones_are_left_out(self):
        self.github.by_repository["wagtail/wagtail"] = [
            advisory("GHSA-low", "<9", "9", severity="low"),
            advisory("GHSA-ignored", "<9", "9"),
            advisory("GHSA-alerted", "<9", "9"),
        ]
        self.github.known_to_dependabot.add("GHSA-alerted")
        self.config = '[[ignore]]\nid = "GHSA-ignored"\nreason = "We do not use it."\n'

        self.assertEqual(self.run_check()[0], 0)
        self.assertEqual(self.github.issues, {})

    def test_an_advisory_with_no_severity_yet_is_reported(self):
        self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-1", "<9", "9", severity=None)]
        self.run_check()
        self.assertIn("unrated", "".join(self.github.issues.values()))

    def test_ignoring_needs_a_reason(self):
        self.config = '[[ignore]]\nid = "GHSA-ignored"\nreason = " "\n'
        with self.assertRaisesRegex(SystemExit, "needs an id and a reason"):
            self.run_check()

    def test_a_second_run_says_only_what_is_new(self):
        repository = self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-1", "<9", "9")]
        self.run_check()
        first = dict(self.github.issues)
        self.run_check()
        self.assertEqual(self.github.issues, first)

        repository.append(advisory("GHSA-2", "<9", "9"))
        self.run_check()
        [said] = self.github.issues.values()
        self.assertEqual(said.count("[GHSA-1]"), 1)
        self.assertEqual(said.count("[GHSA-2]"), 1)

    def test_a_repository_with_several_packages(self):
        self.locked = {"georiva": [("otel-api", "1.0")], "titiler-app": [("otel-sdk", "1.0")]}
        self.repositories = {"otel-api": "otel/otel-python", "otel-sdk": "otel/otel-python"}
        self.github.by_repository["otel/otel-python"] = [
            advisory("GHSA-sdk", "<2", "2", package="otel_sdk"),
            advisory("GHSA-unlocked", "<2", "2", package="otel-jaeger"),
            advisory("GHSA-whole", "<2", "2", package="otel-python"),
        ]
        self.run_check()

        api = self.github.issues["Upstream security advisories for otel-api"]
        sdk = self.github.issues["Upstream security advisories for otel-sdk"]
        self.assertNotIn("GHSA-sdk", api)
        self.assertIn("GHSA-whole", api)
        self.assertIn("GHSA-sdk", sdk)
        self.assertIn("1.0 in `titiler-app/uv.lock`", sdk)
        self.assertNotIn("GHSA-unlocked", api + sdk)

    def test_an_advisory_that_does_not_name_a_package_is_not_lost(self):
        blank = advisory("GHSA-blank", "<9", "9", package="")
        prose = advisory("GHSA-prose", "<9", "9", package="Wagtail (the CMS)")
        empty = advisory("GHSA-empty", "<9", "9") | {"vulnerabilities": []}
        self.github.by_repository["wagtail/wagtail"] = [blank, prose, empty]
        self.run_check()
        for id in ("GHSA-blank", "GHSA-prose", "GHSA-empty"):
            self.assertIn(id, "".join(self.github.issues.values()))

    def test_a_package_name_counts_only_in_the_repository_that_publishes_it(self):
        """eccodeslib's repository is ecmwf/eccodes; the package eccodes comes from another."""
        self.locked["georiva"] = [("eccodes", "2.0"), ("eccodeslib", "2.0")]
        self.repositories = {"eccodes": "ecmwf/eccodes-python", "eccodeslib": "ecmwf/eccodes"}
        self.github.by_repository["ecmwf/eccodes"] = [advisory("GHSA-1", "<9", "9", package="eccodes")]
        self.run_check()
        self.assertEqual(list(self.github.issues), ["Upstream security advisories for eccodeslib"])

    def test_an_issue_that_cannot_be_opened_does_not_stop_the_others(self):
        self.locked["georiva"].append(("another", "1.0"))
        self.repositories["another"] = "another/another"
        self.github.by_repository["another/another"] = [advisory("GHSA-1", "<9", "9", package="another")]
        self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-2", "<9", "9")]
        create = self.github.create_issue

        def create_issue(title, body):
            if "another" in title:
                raise RuntimeError("HTTP 502")
            create(title, body)

        self.github.create_issue = create_issue
        code, printed = self.run_check()

        self.assertEqual(code, 1)
        self.assertIn("another: HTTP 502", printed)
        self.assertEqual(list(self.github.issues), ["Upstream security advisories for wagtail"])

    def test_the_repository_is_the_packages_own_among_its_pypi_links(self):
        cases = [
            (
                "django-polymorphic",
                {
                    "Code_of_Conduct": "https://github.com/django-commons/membership/blob/main/CODE_OF_CONDUCT.md",
                    "Repository": "https://github.com/django-commons/django-polymorphic",
                },
                "django-commons/django-polymorphic",
            ),
            (
                "httpcore2",
                {"Docs": "https://github.com/x/docs", "Source Code": "https://github.com/pydantic/httpx2.git"},
                "pydantic/httpx2",
            ),
            ("funded", {"Funding": "https://github.com/sponsors/someone"}, None),
        ]
        for package, links, repository in cases:
            with self.subTest(package=package):
                self.assertEqual(check.repository_among(package, links, home_page=None), repository)

    def test_each_lock_is_checked_at_its_own_version(self):
        self.locked = {"georiva": [("wagtail", "7.4.5")], "titiler-app": [("wagtail", "7.4.4")]}
        self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-1", "<7.4.5", "7.4.5")]
        self.run_check()
        self.assertEqual(len(self.github.issues), 1)

    def test_a_repository_that_cannot_be_read_fails_the_run_but_hides_nothing(self):
        self.locked["georiva"].append(("broken", "1.0"))
        self.repositories["broken"] = "broken/broken"
        self.github.by_repository["broken/broken"] = RuntimeError("HTTP 403")
        self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-1", "<9", "9")]

        code, printed = self.run_check()

        self.assertEqual(code, 1)
        self.assertIn("broken: HTTP 403", printed)
        self.assertEqual(len(self.github.issues), 1)

    def test_packages_without_a_repository_are_named_and_configured_ones_are_read(self):
        self.locked["georiva"] += [("unlinked", "1.0"), ("icechunk", "1.0")]
        self.config = '[repositories]\nicechunk = "earth-mover/icechunk"\n'
        self.github.by_repository["earth-mover/icechunk"] = [advisory("GHSA-1", "<9", "9", package="icechunk")]

        code, printed = self.run_check()

        self.assertEqual(code, 0)
        self.assertIn("No GitHub repository known for: unlinked.", printed)
        self.assertIn("Upstream security advisories for icechunk", self.github.issues)

    def test_text_from_an_advisory_cannot_mention_anyone(self):
        self.github.by_repository["wagtail/wagtail"] = [advisory("GHSA-1", "<9", "9", summary="`@someone`\n# Hi")]
        self.run_check()
        self.assertIn("`'@someone' # Hi`", "".join(self.github.issues.values()))


if __name__ == "__main__":
    unittest.main()
