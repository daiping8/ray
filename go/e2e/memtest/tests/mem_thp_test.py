"""Unit tests for the THP audit tool's parsing helpers."""

import os
import sys

TESTS = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(TESTS), "tools"))

import mem_thp  # noqa: E402


def test_parse_mode_reads_the_bracketed_choice():
    assert mem_thp.parse_mode("always madvise [never]") == "never"
    assert mem_thp.parse_mode("[always] madvise never") == "always"
    assert mem_thp.parse_mode("always [madvise] never") == "madvise"


def test_parse_mode_returns_none_for_garbage():
    assert mem_thp.parse_mode("") is None
    assert mem_thp.parse_mode("no brackets here") is None
    assert mem_thp.parse_mode("[unterminated") is None


def test_matches_label_supports_key_and_key_value():
    labels = {"ray.io/cluster": "ray-100core-go", "app": "ray"}
    assert mem_thp._matches_label(labels, "ray.io/cluster")
    assert mem_thp._matches_label(labels, "ray.io/cluster=ray-100core-go")
    assert not mem_thp._matches_label(labels, "ray.io/cluster=other")
    assert not mem_thp._matches_label(labels, "")
    assert not mem_thp._matches_label(labels, "missing")
