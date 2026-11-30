"""
utils/batch_id.py
==================
MULTI-SOURCE NAMING FIX (CHANGED): generate_batch_id() now embeds
`source_system` alongside `source_table` in the human-readable prefix.
This is a readability/audit-trail improvement, not a correctness fix --
the uuid suffix already guaranteed global uniqueness even before this
change -- but scanning pipeline_log or Bronze batch_id values by eye is
much easier when two different sources' same-named tables don't produce
visually identical batch_id prefixes.

batch_id remains a per-table, per-run identifier -- minted fresh inside
main_pipeline.run() for every table iteration. This is deliberately
distinct from run_id, which is generated once by ADF per pipeline
execution and shared across every table in that run.

Design note (portfolio narrative -- see project memory / rollback
discussion): a single batch_id covers an entire pipeline run *for one
(source_system, source_table) pair*. It is the correct grain for
full-table rollback (RESTORE-based recovery) but NOT for row-level
correction within a partially corrupted batch -- that requires a
merge_key-scoped DELETE + re-ingest, not a batch_id-scoped rollback.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone


def generate_batch_id(source_system: str, source_table: str) -> str:
    """Mint a globally-unique batch_id for one (source_system,
    source_table, run) triple.

    Format: <source_system>_<source_table>_<UTC timestamp>_<short uuid>
    e.g. "AdventureWorksLT_SalesLT_Customer_20260904T060001_4e1a9c"

    The source system, table name, and timestamp are embedded for human
    readability when scanning pipeline_log / bronze data directly; the
    uuid suffix guarantees uniqueness even for two runs starting in the
    same second (e.g. manual re-triggers).
    """
    safe_system = source_system.replace(".", "_").replace(" ", "_")
    safe_table = source_table.replace(".", "_").replace(" ", "_")
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    suffix = uuid.uuid4().hex[:6]
    return f"{safe_system}_{safe_table}_{ts}_{suffix}"
