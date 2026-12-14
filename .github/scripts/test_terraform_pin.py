"""The Terraform CLI bump: newest stable release past the cooldown, none under a hold."""

from datetime import UTC, datetime

import pytest
from terraform_pin import held, newer, version

NOW = datetime(2026, 12, 30, tzinfo=UTC)


def release(tag, published, **more):
    return {"tag_name": tag, "published_at": published, **more}


RELEASES = [
    release("v1.18.0-rc1", "2026-12-01T00:00:00Z", prerelease=True),
    release("v1.17.5", "2026-12-20T00:00:00Z"),  # 10 days old
    release("v1.17.4", "2026-12-10T00:00:00Z"),  # 20 days old
    release("v1.17.3", "2026-12-02T13:43:10Z"),
    release("v1.16.9", "2026-12-12T00:00:00Z"),  # older line, newer date
]


def test_newest_release_past_the_cooldown():
    assert newer("1.17.3", RELEASES, NOW, 14) == "1.17.4"


def test_a_shorter_cooldown_reaches_the_newer_release():
    assert newer("1.17.3", RELEASES, NOW, 7) == "1.17.5"


def test_nothing_above_the_pin():
    assert newer("1.17.5", RELEASES, NOW, 0) == ""


def test_prereleases_and_drafts_are_never_proposed():
    drafts = [release("v1.19.0", "2026-11-01T00:00:00Z", draft=True), *RELEASES]
    assert newer("1.17.5", drafts, NOW, 0) == ""


def test_versions_compare_as_numbers():
    assert newer("1.9.9", [release("v1.10.0", "2026-01-01T00:00:00Z")], NOW, 14) == "1.10.0"


def test_a_range_is_not_a_pin():
    with pytest.raises(ValueError):
        newer(">=1.6.0", RELEASES, NOW, 14)


def test_version_reads_tags_and_plain_versions():
    assert version("v1.17.3") == version("1.17.3\n") == (1, 17, 3)
    assert version("1.18.0-rc1") is None


def test_held_names_each_hold_once():
    text = "    # HOLD (HCSEC-2026-64): 0 opens no PRs\n    # HOLD (HCSEC-2026-64): no bumps\n"
    assert held(text) == "HCSEC-2026-64"
    assert held("    open-pull-requests-limit: 3\n") == ""
