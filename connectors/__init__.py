"""Destination connectors. One package per connector type (the destination row's connector_type), each exposing a
`Connector` class with the interface the load step uses (see nsipa_registry). Adding a destination type means adding
a package here: the DAGs find it with available() and create its send task and pool, with no DAG change."""

from __future__ import annotations

import importlib
import pkgutil
from pathlib import Path


def available() -> list[str]:
    return sorted(m.name for m in pkgutil.iter_modules([str(Path(__file__).parent)]) if m.ispkg and not m.name.startswith("_"))


def load(connector_type: str):
    if connector_type not in available():
        raise LookupError(f"No connector for destination type {connector_type!r}.")
    return importlib.import_module(f"{__name__}.{connector_type}").Connector
