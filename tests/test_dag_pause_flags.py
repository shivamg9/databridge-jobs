"""The DAGs that send to a destination start paused in a new installation; the others start unpaused.

Read from the DAG files' source (no Airflow needed). tools/check_dags.py checks the same on the loaded DAGs.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

DAGS = Path(__file__).resolve().parents[1] / "dags" / "cct"
SEND_DAGS = {"cct_load", "cct_retry", "cct_send_retry", "cct_trigger_reconciler"}
OTHER_DAGS = {"cct_ingest", "cct_retention"}


def paused_upon_creation(name: str):
    tree = ast.parse((DAGS / f"{name}.py").read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dag":
            for kw in node.keywords:
                if kw.arg == "is_paused_upon_creation":
                    return ast.literal_eval(kw.value)
    return None


@pytest.mark.parametrize("name", sorted(SEND_DAGS))
def test_send_dags_start_paused(name):
    assert paused_upon_creation(name) is True


@pytest.mark.parametrize("name", sorted(OTHER_DAGS))
def test_other_dags_start_unpaused(name):
    assert paused_upon_creation(name) is False
