"""Validation and household rules, driven by the source mapping JSON. Ported from cct-databridge
(prototype/engine.js, server/records.js, server/etl/transform.js) as configuration-driven Python."""

from .config import MappingRules, load_rules  # noqa: F401
from .households import DUPLICATE, FAILED, HELD, VALID, KeyRow, check_household, find_duplicates  # noqa: F401
from .row import RowResult, check_row, content_hash  # noqa: F401
