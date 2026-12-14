"""Find the Terraform CLI release `.terraform-version` should move to.

    python .github/scripts/terraform_pin.py [--write] [--days 14]

Dependabot does not read `.terraform-version`, so terraform-version-update.yml
runs this weekly. It proposes the newest stable release that is newer than the
pin and at least `--days` old: a release pulled or reported bad in its first
days never reaches CI. Nothing is proposed while `.github/dependabot.yml`
carries a `HOLD (<id>)` comment (a vendor advisory in force); removing the hold
there turns this back on.

Prints `key=value` lines and appends them to $GITHUB_OUTPUT: `pin`, `held`,
`latest` (empty when there is nothing to propose). `--write` also rewrites the
pin. Stdlib only. GITHUB_TOKEN is optional (it raises the API rate limit).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path

RELEASES = "https://api.github.com/repos/hashicorp/terraform/releases?per_page=100"
STABLE = re.compile(r"^v?(\d+)\.(\d+)\.(\d+)$")
HOLD = re.compile(r"#\s*HOLD \(([^)]+)\)")


def version(text: str) -> tuple[int, int, int] | None:
    """(major, minor, patch) of a stable version or tag; None for anything else."""
    m = STABLE.match(text.strip())
    return (int(m[1]), int(m[2]), int(m[3])) if m else None


def held(dependabot: str) -> str:
    """The ids of the holds `.github/dependabot.yml` carries, comma-separated."""
    return ",".join(dict.fromkeys(HOLD.findall(dependabot)))


def newer(pin: str, releases: list[dict], now: datetime, days: int) -> str:
    """The newest stable release above `pin` published at least `days` ago, or ""."""
    current = version(pin)
    if current is None:
        raise ValueError(f"not an exact version: {pin!r}")
    cutoff = now - timedelta(days=days)
    found = []
    for release in releases:
        v = version(release.get("tag_name") or "")
        if v is None or release.get("draft") or release.get("prerelease"):
            continue
        published = datetime.fromisoformat(release["published_at"].replace("Z", "+00:00"))
        if v > current and published <= cutoff:
            found.append(v)
    return ".".join(map(str, max(found))) if found else ""


def fetch() -> list[dict]:
    headers = {"Accept": "application/vnd.github+json"}
    if token := os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(RELEASES, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=".")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    root = Path(args.root)
    path = root / ".terraform-version"
    pin = path.read_text().strip()
    hold = held((root / ".github/dependabot.yml").read_text())
    latest = "" if hold else newer(pin, fetch(), datetime.now(UTC), args.days)
    if latest and args.write:
        path.write_text(f"{latest}\n")
    lines = [f"pin={pin}", f"held={hold}", f"latest={latest}"]
    print("\n".join(lines))
    if out := os.environ.get("GITHUB_OUTPUT"):
        with open(out, "a") as f:
            f.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
