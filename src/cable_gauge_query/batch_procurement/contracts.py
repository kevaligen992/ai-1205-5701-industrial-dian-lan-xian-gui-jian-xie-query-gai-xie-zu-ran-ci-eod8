"""Explicit data contracts for M8 (batch_procurement).

Batch procurement orders pin the dictionary edition boundary so that a single
order never mixes an old rewrite DAG with a new flame-retardant gate.  Every
persisted object is immutable and JSON-serializable so audit readback can
replay the exact edition and interception routing per item.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Two governance policies for concurrent dictionary cutover:
# PIN_EDITION      : the whole order keeps the edition active at open time
# CUTOVER_EDITION  : the system deterministically cuts to an edition that has
#                    become effective mid-order, at an item boundary
EDITION_POLICY_PIN = "PIN_EDITION"
EDITION_POLICY_CUTOVER = "CUTOVER_EDITION"
EDITION_POLICIES = frozenset({EDITION_POLICY_PIN, EDITION_POLICY_CUTOVER})

BATCH_STATUS_OPEN = "OPEN"
BATCH_STATUS_COMPLETED = "COMPLETED"
BATCH_STATUS_FAILED = "FAILED"

ITEM_STATUS_PENDING = "PENDING"
ITEM_STATUS_DONE = "DONE"
ITEM_STATUS_FAILED = "FAILED"

EVENT_BATCH_OPEN = "BATCH_OPEN"
EVENT_BATCH_CUTOVER = "BATCH_EDITION_CUTOVER"
EVENT_BATCH_COMPLETE = "BATCH_COMPLETE"
EVENT_BATCH_ITEM = "BATCH_ITEM_REWRITE"


@dataclass(frozen=True)
class BatchItem:
    """One procurement line within a batch order."""

    item_index: int
    query_id: str
    raw_query: str
    required_ampacity_a: float
    context: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_index": self.item_index,
            "query_id": self.query_id,
            "raw_query": self.raw_query,
            "required_ampacity_a": self.required_ampacity_a,
            "context": self.context,
        }


@dataclass(frozen=True)
class EditionBinding:
    """Immutable record of which edition governed a single item (no mixed use)."""

    edition_id: str
    ledger_version: int
    config_hash: str
    effective_from: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "edition_id": self.edition_id,
            "ledger_version": self.ledger_version,
            "config_hash": self.config_hash,
            "effective_from": self.effective_from,
        }


@dataclass(frozen=True)
class CutoverDecision:
    """System-adjudicated deterministic edition cutover boundary for an order."""

    cutover: bool
    from_edition_id: str | None
    to_edition_id: str | None
    cutover_item_index: int | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutover": self.cutover,
            "from_edition_id": self.from_edition_id,
            "to_edition_id": self.to_edition_id,
            "cutover_item_index": self.cutover_item_index,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class BlockVoucher:
    """Globally unique credential issued once per blocked candidate in a batch item."""

    voucher_no: str
    batch_id: str
    item_index: int
    query_id: str
    slip_id: str
    candidate_id: str
    block_reason: str
    edition_id: str
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_no": self.voucher_no,
            "batch_id": self.batch_id,
            "item_index": self.item_index,
            "query_id": self.query_id,
            "slip_id": self.slip_id,
            "candidate_id": self.candidate_id,
            "block_reason": self.block_reason,
            "edition_id": self.edition_id,
            "config_hash": self.config_hash,
        }


@dataclass(frozen=True)
class BatchItemResult:
    """Persisted outcome of one item, including edition binding and slip routing."""

    item_index: int
    query_id: str
    status: str
    edition_binding: EditionBinding
    trace_id: str
    gate_status: str
    ood_rejected: bool
    top_sku: str | None
    block_vouchers: tuple[BlockVoucher, ...]
    pipeline_trace_id: str | None = None
    error_code: str | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_index": self.item_index,
            "query_id": self.query_id,
            "status": self.status,
            "edition_binding": self.edition_binding.to_dict(),
            "trace_id": self.trace_id,
            "pipeline_trace_id": self.pipeline_trace_id,
            "gate_status": self.gate_status,
            "ood_rejected": self.ood_rejected,
            "top_sku": self.top_sku,
            "block_vouchers": [v.to_dict() for v in self.block_vouchers],
            "error_code": self.error_code,
            "error_message": self.error_message,
        }


@dataclass(frozen=True)
class BatchOrder:
    """Full state of a batch procurement order, durable across interruptions."""

    batch_id: str
    policy: str
    status: str
    opened_utc: str
    completed_utc: str | None
    pinned_edition: EditionBinding
    cutover: CutoverDecision
    items: tuple[BatchItem, ...]
    results: tuple[BatchItemResult, ...]
    item_count: int
    next_item_index: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "policy": self.policy,
            "status": self.status,
            "opened_utc": self.opened_utc,
            "completed_utc": self.completed_utc,
            "pinned_edition": self.pinned_edition.to_dict(),
            "cutover": self.cutover.to_dict(),
            "item_count": self.item_count,
            "next_item_index": self.next_item_index,
            "items": [i.to_dict() for i in self.items],
            "results": [r.to_dict() for r in self.results],
        }


@dataclass(frozen=True)
class BatchAuditReport:
    """Audit readback: whole-order editions, cutover boundary, and interception routing."""

    batch_id: str
    policy: str
    status: str
    pinned_edition: EditionBinding
    cutover: CutoverDecision
    item_edition_routing: tuple[dict[str, Any], ...]
    all_vouchers: tuple[BlockVoucher, ...]
    distinct_editions: tuple[str, ...]
    results: tuple[BatchItemResult, ...]
    lineage: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "policy": self.policy,
            "status": self.status,
            "pinned_edition": self.pinned_edition.to_dict(),
            "cutover": self.cutover.to_dict(),
            "distinct_editions": list(self.distinct_editions),
            "item_edition_routing": list(self.item_edition_routing),
            "all_vouchers": [v.to_dict() for v in self.all_vouchers],
            "results": [r.to_dict() for r in self.results],
            "lineage": self.lineage,
        }
