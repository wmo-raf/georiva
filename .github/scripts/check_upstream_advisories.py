# /// script
# requires-python = ">=3.12"
# dependencies = ["packaging==26.0"]
# ///
"""Open an issue when a locked package has a security advisory Dependabot does not know of (#978).

Projects publish advisories on their own GitHub repository first. Some never get a CVE, and
those reach neither Dependabot nor OSV, which is what `uv audit` and `pip-audit` read: Wagtail
7.4.5 fixed three such. So this reads each locked package's own repository.

One open issue per package; later advisories for it are added as comments. Closing an issue does
not silence an advisory that still applies: upgrade, or ignore it in `.github/upstream-advisories.toml`.
Low severity is left out, and so is anything Dependabot already alerts on.

Needs `gh` with GH_TOKEN, and GH_REPO or a checkout. DRY_RUN=1 prints the issues instead.
"""

import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from packaging.version import InvalidVersion, Version

PROJECTS = ("georiva", "titiler-app")
CONFIG = ".github/upstream-advisories.toml"
TITLE = "Upstream security advisories for {}"


# ---- What we have locked, and what we chose to ignore ----


def normalise(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def read_locks(root):
    """{package: {version: [lock files]}}, for every package that came from an index."""
    locked = {}
    for project in PROJECTS:
        path = f"{project}/uv.lock"
        for package in tomllib.loads((root / path).read_text())["package"]:
            if "registry" in package["source"]:
                versions = locked.setdefault(normalise(package["name"]), {})
                versions.setdefault(package["version"], []).append(path)
    return locked


def read_config(root):
    """The repositories we name ourselves, and the ids of the ignored advisories."""
    config = tomllib.loads((root / CONFIG).read_text())
    ignored = set()
    for entry in config.get("ignore", []):
        if not entry.get("id") or not entry.get("reason", "").strip():
            sys.exit(f"{CONFIG}: every ignored advisory needs an id and a reason, got {entry}")
        ignored.add(entry["id"])
    return config.get("repositories", {}), ignored


# ---- Does an advisory apply to a version? ----
#
# Both fields are free text. What cannot be read is reported, never skipped.

_VERSION = r"v?\d[\w.+!]*"
_TERM = re.compile(rf"(?P<op><=|>=|==|=|<|>)?\s*(?P<version>{_VERSION})(?:\s*[-–]\s*(?P<to>{_VERSION}))?")


def parse_range(text):
    """The range as intervals `(lower, lower included, upper, upper included)`, or None if unreadable.

    A comma means "and" in `>=1.0, <1.5` but "or" in `<=7.4.4, 8.0-8.0.1, 8.1`: a lower bound
    joins the upper bound after it, and everything else stands alone.
    """
    intervals = []
    for part in re.split(r"\|\||;|\n|\bor\b", text or ""):
        position = 0
        lower = None
        while rest := part[position:].lstrip(" ,\t\r"):
            match = _TERM.match(rest)
            if not match or (match["op"] and match["to"]):
                return None
            position = len(part) - len(rest) + match.end()
            if part[position : position + 1] not in ("", " ", ",", "\t", "\r", "<", ">", "="):
                return None
            try:
                version = Version(match["version"])
                to = Version(match["to"]) if match["to"] else version
            except InvalidVersion:
                return None
            op = match["op"]
            if op in ("<", "<="):
                intervals.append((*(lower or (None, False)), version, op == "<="))
                lower = None
                continue
            if lower:
                intervals.append((*lower, None, False))
                lower = None
            if op in (">", ">="):
                lower = (version, op == ">=")
            else:
                intervals.append((version, True, to, True))
        if lower:
            intervals.append((*lower, None, False))
    return intervals or None


def parse_fixes(text):
    """The fixed versions, or none at all if any of them cannot be read."""
    try:
        return [Version(part) for part in re.split(r"[,;\s]+", (text or "").strip()) if part]
    except InvalidVersion:
        return []


def applies(version, vulnerability):
    """True, False, or None when the range cannot be read."""
    fixes = parse_fixes(vulnerability["patched_versions"])
    # Asked first: `<7.0.10, <7.4.4, <8.0.1` takes in 7.4.4, which is one of the fixes.
    if fixes and (
        version >= max(fixes) or any(version >= fix and version.release[:2] == fix.release[:2] for fix in fixes)
    ):
        return False
    intervals = parse_range(vulnerability["vulnerable_version_range"])
    if intervals is None:
        return None
    return any(
        (lower is None or version > lower or (lower_included and version == lower))
        and (upper is None or version < upper or (upper_included and version == upper))
        for lower, lower_included, upper, upper_included in intervals
    )


def concerns(vulnerability, package, repository, locked):
    """Whether this entry is about `package`: a repository may publish several, or name none."""
    name = normalise((vulnerability.get("package") or {}).get("name") or "")
    if name in locked:
        return name == package
    return name in ("", normalise(repository.split("/")[1]))


# ---- What an issue says ----


def quoted(text):
    """Someone else's text, as inline code: no mentions, links or markup of theirs."""
    return "`" + " ".join((text or "not given").replace("`", "'").split()) + "`"


def describe(advisory, hits):
    lines = [f"- **{advisory['severity'] or 'unrated'}** [{advisory['ghsa_id']}]({advisory['html_url']})"]
    lines[0] += f": {quoted(advisory['summary'])}"
    for vulnerability, readable in hits:
        unclear = "" if readable else " — **could not read this range, so check it by hand**"
        lines.append(
            f"  - affects {quoted(vulnerability['vulnerable_version_range'])},"
            f" fixed in {quoted(vulnerability['patched_versions'])}{unclear}"
        )
    return "\n".join(lines)


def issue_body(package, versions, repository, entries):
    ours = "\n".join(f"- {version} in " + ", ".join(f"`{lock}`" for lock in locks) for version, locks in versions)
    return f"""We lock `{package}` at:

{ours}

Its project, [{repository}](https://github.com/{repository}/security/advisories), lists these advisories \
for it. Dependabot has no reviewed entry for them, so it will not alert.

{entries}

Upgrade, or if one does not apply to us add it to `{CONFIG}` with the reason. \
Closing this without either opens a new issue on the next run.

Opened by `.github/workflows/upstream-advisories.yml`."""


# ---- The check ----


def run(root, github, repository_of):
    """Report every advisory that applies. Returns the exit code: 1 if anything could not be read."""
    locked = read_locks(root)
    configured, ignored = read_config(root)
    failures = []

    def look_up(package):
        try:
            repository = configured.get(package) or repository_of(package)
            return package, repository, github.advisories(repository) if repository else []
        except Exception as error:  # one unreadable package must not hide the others
            failures.append(f"{package}: {error}")
            return package, None, []

    with ThreadPoolExecutor(8) as pool:
        found = list(pool.map(look_up, sorted(locked)))

    failed = {failure.split(":")[0] for failure in failures}
    uncovered = [package for package, repository, _ in found if not repository and package not in failed]
    print(f"Checked {len(locked)} packages. No GitHub repository known for: {', '.join(uncovered) or 'none'}.")

    issues = github.open_issues()
    for package, repository, advisories in found:
        reports = {}
        for advisory in advisories:
            if advisory["severity"] == "low" or advisory["ghsa_id"] in ignored:
                continue
            hits = []
            for vulnerability in advisory["vulnerabilities"] or []:
                if concerns(vulnerability, package, repository, locked):
                    answers = [applies(Version(version), vulnerability) for version in locked[package]]
                    if True in answers or None in answers:
                        hits.append((vulnerability, True in answers))
            if not hits:
                continue
            try:
                if github.dependabot_knows(advisory["ghsa_id"]):
                    continue
            except Exception as error:  # unsure is no reason to stay quiet
                failures.append(f"{package}: {error}")
            reports[advisory["ghsa_id"]] = describe(advisory, hits)

        title = TITLE.format(package)
        issue, said = issues.get(title, (None, ""))
        new = [text for id, text in reports.items() if id not in said]
        if not new:
            if reports:
                print(f"{package}: already reported.")
        elif issue is None:
            github.create_issue(title, issue_body(package, locked[package].items(), repository, "\n".join(new)))
        else:
            github.comment(issue, "More advisories that apply to us:\n\n" + "\n".join(new))

    if failures:
        print("Could not check:\n" + "\n".join(f"- {failure}" for failure in failures))
    return 1 if failures else 0


# ---- The outside world ----


class GitHub:
    def __init__(self, dry_run):
        self.dry_run = dry_run

    def _gh(self, *args, stdin=None):
        result = subprocess.run(["gh", *args], capture_output=True, text=True, input=stdin)
        if result.returncode:
            raise RuntimeError(f"gh {' '.join(args[:2])}: {result.stderr.strip()}")
        return result.stdout

    def advisories(self, repository):
        path = f"repos/{repository}/security-advisories?state=published&per_page=100"
        return [item for page in json.loads(self._gh("api", "--paginate", "--slurp", path)) for item in page]

    def dependabot_knows(self, advisory_id):
        """Dependabot alerts on GitHub's reviewed advisories and no others."""
        try:
            return json.loads(self._gh("api", f"advisories/{advisory_id}"))["type"] == "reviewed"
        except RuntimeError as error:
            if "HTTP 404" in str(error):
                return False
            raise

    def open_issues(self):
        """Only this workflow's own: anyone may open an issue with the same title."""
        args = ["--app", "github-actions", "--state", "open", "--limit", "1000", "--json", "number,title,body,comments"]
        return {
            issue["title"]: (issue["number"], "\n".join([issue["body"], *(c["body"] for c in issue["comments"])]))
            for issue in json.loads(self._gh("issue", "list", *args))
        }

    def create_issue(self, title, body):
        print(f"\n# {title}\n\n{body}\n")
        if not self.dry_run:
            self._gh("issue", "create", "--title", title, "--label", "needs-triage", "--body-file", "-", stdin=body)

    def comment(self, issue, body):
        print(f"\n# Comment on #{issue}\n\n{body}\n")
        if not self.dry_run:
            self._gh("issue", "comment", str(issue), "--body-file", "-", stdin=body)


def repository_on_pypi(package):
    """`owner/name` from the package's PyPI links, the ones that say they are the source first."""
    with urllib.request.urlopen(f"https://pypi.org/pypi/{package}/json", timeout=30) as response:
        info = json.load(response)["info"]
    links = sorted(
        (info.get("project_urls") or {}).items(),
        key=lambda link: not re.search("source|repo|code|github", link[0], re.IGNORECASE),
    )
    for url in [url for _, url in links] + [info.get("home_page") or ""]:
        match = re.match(r"https?://(?:www\.)?github\.com/(?!sponsors/|orgs/)([\w.-]+/[\w.-]+)", url)
        if match:
            return match[1].removesuffix(".git")
    return None


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    sys.exit(run(root, GitHub(dry_run=bool(os.environ.get("DRY_RUN"))), repository_on_pypi))
