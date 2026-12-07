"""Public service facade for M8: batch procurement orders under concurrent cutover.

The service orchestrates the existing M1..M7 pipeline while pinning each order to
explicit dictionary editions.  It guarantees:

* every item runs under exactly one edition (old rewrite + old gate, or new
  rewrite + new gate) — never a mixed item;
* the cutover boundary is system-adjudicated and deterministic;
* interrupted orders resume from a durable cursor and finish remaining items
  under their adjudicated editions, so legitimate reads are not misjudged as
  stale drift;
* each interception slip gets one globally unique voucher; retries never
  double-issue.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator, Sequence

from ..cable_dict_deploy.contracts import DictionaryEdition
from ..cable_syngraph.contracts import SynonymRule
from ..cable_trace_journal.service import CableTraceJournalService
from ..core.cable_store import CableGaugeError, resolve_state_dir
from .batch_store import BatchOrderStore, BatchPolicyError
from .contracts import (
    BATCH_STATUS_COMPLETED,
    BATCH_STATUS_FAILED,
    EDITION_POLICIES,
    EDITION_POLICY_PIN,
    EVENT_BATCH_COMPLETE,
    EVENT_BATCH_CUTOVER,
    EVENT_BATCH_ITEM,
    EVENT_BATCH_OPEN,
    ITEM_STATUS_DONE,
    ITEM_STATUS_FAILED,
    BatchAuditReport,
    BatchItem,
    BatchItemResult,
    BatchOrder,
    BlockVoucher,
    EditionBinding,
)
from .cutover import adjudicate_cutover, resolve_item_edition

if TYPE_CHECKING:
    from ..pipeline import CableQueryPipeline


def _edition_to_binding(edition: DictionaryEdition) -> EditionBinding:
    return EditionBinding(
        edition_id=edition.edition_id,
        ledger_version=edition.ledger_version,
        config_hash=edition.config_hash,
        effective_from=edition.effective_from,
    )


class BatchProcurementService:
    """Manages whole-order edition consistency, cutover, resumption, and vouchers."""

    def __init__(
        self,
        pipeline: "CableQueryPipeline",
        *,
        state_dir: Path | str | None = None,
    ) -> None:
        self.pipeline = pipeline
        self.state_dir = resolve_state_dir(state_dir)
        self._store = BatchOrderStore(self.state_dir)
        self.journal: CableTraceJournalService = pipeline.journal

    # ------------------------------------------------------------- edition views
    def _deployed_edition_index(self) -> dict[str, EditionBinding]:
        editions = self.pipeline.deploy.list_editions()
        return {ed.edition_id: _edition_to_binding(ed) for ed in editions}

    def _require_edition(self, edition_id: str) -> tuple[DictionaryEdition, EditionBinding]:
        for edition in self.pipeline.deploy.list_editions():
            if edition.edition_id == edition_id:
                return edition, _edition_to_binding(edition)
        raise BatchPolicyError(
            f"Pinned edition not present in ledger: {edition_id}",
            details={"edition_id": edition_id},
        )

    @contextmanager
    def _edition_snapshot(self, edition: DictionaryEdition) -> Iterator[None]:
        """Temporarily bind M3/M4/M5 to one edition without mutating the ledger.

        The whole item — synonym rewrite (M3) and flame gate (M4) plus scoring
        (M5) — executes against the same edition, so a single procurement item
        can never mix an old rewrite DAG with a new gate.  The global active
        edition is restored afterward, even on failure.
        """
        syngraph = self.pipeline.syngraph
        gate = self.pipeline.gate
        scorer = self.pipeline.scorer
        saved = (
            syngraph.edition_id,
            syngraph.config_hash,
            gate.edition_id,
            gate.config_hash,
            scorer.edition_id,
            scorer.config_hash,
        )
        rules = [SynonymRule(**r) for r in edition.rules_payload]
        try:
            syngraph.sync_edition(edition.edition_id, edition.config_hash, rules)
            gate.sync_edition(
                edition.edition_id, edition.config_hash, edition.gate_overrides
            )
            scorer.sync_edition(
                edition.edition_id, edition.config_hash, edition.scorer_overrides
            )
            yield
        finally:
            prev_syn_id, prev_syn_hash, prev_gate_id, prev_gate_hash, prev_sc_id, prev_sc_hash = saved
            syngraph.sync_edition(prev_syn_id, prev_syn_hash)
            gate.sync_edition(prev_gate_id, prev_gate_hash)
            scorer.sync_edition(prev_sc_id, prev_sc_hash)

    # -------------------------------------------------------------------- open
    def open_batch(
        self,
        *,
        items: Sequence[dict[str, Any]],
        policy: str = EDITION_POLICY_PIN,
        batch_id: str | None = None,
        pinned_edition_id: str | None = None,
    ) -> BatchOrder:
        """Open a batch order and adjudicate its edition boundary up front."""
        if policy not in EDITION_POLICIES:
            raise BatchPolicyError(
                f"Unsupported batch edition policy: {policy}",
                details={"policy": policy, "allowed": sorted(EDITION_POLICIES)},
            )
        if not items:
            raise BatchPolicyError("Batch order must contain at least one item")

        order_id = batch_id or f"BATCH-{uuid.uuid4().hex[:10]}"
        normalized_items = tuple(
            BatchItem(
                item_index=idx,
                query_id=str(row.get("query_id") or f"Q-{idx + 1:04d}"),
                raw_query=str(row["raw_query"]),
                required_ampacity_a=float(row.get("required_ampacity_a", 0.0)),
                context=str(row.get("context", "")),
            )
            for idx, row in enumerate(items)
        )

        if pinned_edition_id is None:
            _, active = self.pipeline.deploy.current_state()
            if active is None:  # pragma: no cover - pipeline always bootstraps
                raise BatchPolicyError("No active dictionary edition to pin")
            pinned_edition_id = active.edition_id
        _, pinned_binding = self._require_edition(pinned_edition_id)

        available = list(self._deployed_edition_index().values())
        cutover = adjudicate_cutover(
            policy=policy,
            pinned=pinned_binding,
            available_editions=available,
            item_count=len(normalized_items),
        )

        self._store.insert_order(
            batch_id=order_id,
            policy=policy,
            pinned=pinned_binding,
            cutover=cutover,
            items=normalized_items,
        )

        digest, fp = self.journal.build_fingerprint(
            edition_id=pinned_binding.edition_id,
            config_hash=pinned_binding.config_hash,
            upstream_payload={"batch_id": order_id, "policy": policy, "items": len(normalized_items)},
        )
        self.journal.record_event(
            trace_id=f"TRACE-{order_id}-OPEN",
            event_type=EVENT_BATCH_OPEN,
            edition_id=pinned_binding.edition_id,
            config_hash=pinned_binding.config_hash,
            upstream_digest=digest,
            summary={
                "batch_id": order_id,
                "policy": policy,
                "item_count": len(normalized_items),
                "pinned_edition": pinned_binding.to_dict(),
                "cutover": cutover.to_dict(),
                "cache_fingerprint": fp,
            },
        )
        if cutover.cutover and cutover.to_edition_id is not None:
            target_binding = self._deployed_edition_index()[cutover.to_edition_id]
            digest2, _ = self.journal.build_fingerprint(
                edition_id=target_binding.edition_id,
                config_hash=target_binding.config_hash,
                upstream_payload={"batch_id": order_id, "cutover_item_index": cutover.cutover_item_index},
            )
            self.journal.record_event(
                trace_id=f"TRACE-{order_id}-CUTOVER",
                event_type=EVENT_BATCH_CUTOVER,
                edition_id=target_binding.edition_id,
                config_hash=target_binding.config_hash,
                upstream_digest=digest2,
                summary={
                    "batch_id": order_id,
                    "from_edition_id": cutover.from_edition_id,
                    "to_edition_id": cutover.to_edition_id,
                    "cutover_item_index": cutover.cutover_item_index,
                    "reason": cutover.reason,
                },
            )
        return self._store.get_order(order_id)

    # ------------------------------------------------------------------ process
    def process_batch(self, batch_id: str) -> BatchOrder:
        """Process all pending items; safe to call repeatedly to resume after interruption."""
        order = self._store.get_order(batch_id)
        edition_index = self._deployed_edition_index()
        edition_payload = {
            eid: self._require_edition(eid)[0] for eid in edition_index
        }

        while True:
            item_index = self._store.claim_next_pending_index(batch_id)
            if item_index is None:
                break
            item = order.items[item_index]
            binding = resolve_item_edition(
                item_index=item_index,
                pinned=order.pinned_edition,
                cutover=order.cutover,
                edition_index=edition_index,
            )
            try:
                edition = edition_payload[binding.edition_id]
                result = self._process_one_item(batch_id, item, edition, binding)
                self._store.record_item_result(batch_id=batch_id, result=result)
            except CableGaugeError as exc:
                failed = BatchItemResult(
                    item_index=item.item_index,
                    query_id=item.query_id,
                    status=ITEM_STATUS_FAILED,
                    edition_binding=binding,
                    trace_id=(
                        f"TRACE-{batch_id}-FAILED-{item.item_index:04d}-{uuid.uuid4().hex[:6]}"
                    ),
                    gate_status="ERROR",
                    ood_rejected=False,
                    top_sku=None,
                    block_vouchers=(),
                    error_code=exc.code,
                    error_message=exc.message,
                )
                self._store.record_item_result(batch_id=batch_id, result=failed)
                self._store.mark_order_status(batch_id, BATCH_STATUS_FAILED)
                return self._store.get_order(batch_id)

        self._store.mark_order_status(batch_id, BATCH_STATUS_COMPLETED)
        completed = self._store.get_order(batch_id)
        self._record_completion_if_absent(completed)
        return completed

    def _process_one_item(
        self,
        batch_id: str,
        item: BatchItem,
        edition: DictionaryEdition,
        binding: EditionBinding,
    ) -> BatchItemResult:
        with self._edition_snapshot(edition):
            outcome = self.pipeline.rewrite_and_rank(
                item.raw_query,
                required_ampacity_a=item.required_ampacity_a,
                query_id=item.query_id,
            )

        # Defensive invariant: the whole item must speak one edition.
        tree_edition = outcome["rewrite_tree"]["edition_id"]
        gate_edition = outcome["gate_evaluation"]["edition_id"]
        score_edition = outcome["ampacity_ranking"]["edition_id"]
        if not (tree_edition == gate_edition == score_edition == binding.edition_id):
            raise CableGaugeError(
                "Mixed edition detected within a single procurement item",
                details={
                    "batch_id": batch_id,
                    "query_id": item.query_id,
                    "rewrite_edition": tree_edition,
                    "gate_edition": gate_edition,
                    "scorer_edition": score_edition,
                    "bound_edition": binding.edition_id,
                },
            )

        vouchers = self._issue_vouchers_for_slips(
            batch_id=batch_id,
            item=item,
            binding=binding,
            slips=outcome["gate_evaluation"]["block_slips"],
        )

        digest, _ = self.journal.build_fingerprint(
            edition_id=binding.edition_id,
            config_hash=binding.config_hash,
            upstream_payload={
                "batch_id": batch_id,
                "query_id": item.query_id,
                "trace_id": outcome["trace_id"],
            },
        )
        # Authorized BATCH_ITEM_REWRITE trace: lineage verification treats the
        # adjudicated binding as the legitimate signature even after cutover.
        batch_trace_id = f"TRACE-{batch_id}-ITEM{item.item_index:04d}-{uuid.uuid4().hex[:6]}"
        self.journal.record_event(
            trace_id=batch_trace_id,
            event_type=EVENT_BATCH_ITEM,
            edition_id=binding.edition_id,
            config_hash=binding.config_hash,
            upstream_digest=digest,
            summary={
                "batch_id": batch_id,
                "item_index": item.item_index,
                "query_id": item.query_id,
                "pipeline_trace_id": outcome["trace_id"],
                "authorized_edition": binding.to_dict(),
                "gate_status": outcome["gate_evaluation"]["gate_status"],
                "voucher_count": len(vouchers),
                "top_sku": (
                    outcome["ampacity_ranking"]["ranked_matches"][0]["sku_id"]
                    if outcome["ampacity_ranking"]["ranked_matches"]
                    else None
                ),
            },
        )

        top_sku = (
            outcome["ampacity_ranking"]["ranked_matches"][0]["sku_id"]
            if outcome["ampacity_ranking"]["ranked_matches"]
            else None
        )
        return BatchItemResult(
            item_index=item.item_index,
            query_id=item.query_id,
            status=ITEM_STATUS_DONE,
            edition_binding=binding,
            trace_id=batch_trace_id,
            pipeline_trace_id=outcome["trace_id"],
            gate_status=outcome["gate_evaluation"]["gate_status"],
            ood_rejected=bool(outcome["gate_evaluation"]["ood_rejected"]),
            top_sku=top_sku,
            block_vouchers=tuple(vouchers),
        )

    def _issue_vouchers_for_slips(
        self,
        *,
        batch_id: str,
        item: BatchItem,
        binding: EditionBinding,
        slips: Sequence[dict[str, Any]],
    ) -> list[BlockVoucher]:
        """Issue one unique credential per block slip; retries reuse existing ones."""
        vouchers: list[BlockVoucher] = []
        for slip in slips:
            voucher_no = self._voucher_number(
                batch_id=batch_id,
                item=item,
                slip=slip,
            )
            voucher = BlockVoucher(
                voucher_no=voucher_no,
                batch_id=batch_id,
                item_index=item.item_index,
                query_id=item.query_id,
                slip_id=str(slip["slip_id"]),
                candidate_id=str(slip["candidate_id"]),
                block_reason=str(slip["block_reason"]),
                edition_id=binding.edition_id,
                config_hash=binding.config_hash,
            )
            vouchers.append(self._store.issue_voucher(voucher))
        return vouchers

    @staticmethod
    def _voucher_number(
        *,
        batch_id: str,
        item: BatchItem,
        slip: dict[str, Any],
    ) -> str:
        """Deterministic credential derived from the logical slip identity.

        Retrying the same item regenerates the same voucher number, and the
        UNIQUE store constraint returns the persisted voucher instead of
        creating a duplicate.  A random suffix only disambiguates distinct slips
        that share candidate/reason within one item.
        """
        identity = (
            f"{batch_id}|{item.item_index}|{slip['candidate_id']}|{slip['block_reason']}|{slip['slip_id']}"
        )
        suffix = uuid.uuid5(uuid.NAMESPACE_URL, identity).hex[:10]
        return f"BV-{suffix.upper()}"

    def _record_completion_if_absent(self, order: BatchOrder) -> None:
        """Append the completion event once; resuming a finished order stays idempotent."""
        completion_trace = f"TRACE-{order.batch_id}-COMPLETE"
        existing = {rec.trace_id for rec in self.journal.list_traces(limit=10000)}
        if completion_trace in existing:
            return
        digest, _ = self.journal.build_fingerprint(
            edition_id=order.pinned_edition.edition_id,
            config_hash=order.pinned_edition.config_hash,
            upstream_payload={"batch_id": order.batch_id, "results": len(order.results)},
        )
        self.journal.record_event(
            trace_id=completion_trace,
            event_type=EVENT_BATCH_COMPLETE,
            edition_id=order.pinned_edition.edition_id,
            config_hash=order.pinned_edition.config_hash,
            upstream_digest=digest,
            summary={
                "batch_id": order.batch_id,
                "status": order.status,
                "item_count": order.item_count,
                "voucher_count": sum(len(r.block_vouchers) for r in order.results),
                "distinct_editions": sorted(
                    {r.edition_binding.edition_id for r in order.results}
                ),
            },
        )

    # -------------------------------------------------------------------- audit
    def get_order(self, batch_id: str) -> BatchOrder:
        return self._store.get_order(batch_id)

    def list_orders(self) -> list[BatchOrder]:
        return self._store.list_orders()

    def audit_readback(
        self,
        batch_id: str,
        *,
        verify_lineage: bool = True,
    ) -> BatchAuditReport:
        """Reconstruct whole-order edition usage, cutover boundary, and slip routing."""
        order = self._store.get_order(batch_id)
        vouchers = tuple(self._store.list_vouchers(batch_id))

        routing = tuple(
            {
                "item_index": r.item_index,
                "query_id": r.query_id,
                "status": r.status,
                "edition_id": r.edition_binding.edition_id,
                "ledger_version": r.edition_binding.ledger_version,
                "config_hash": r.edition_binding.config_hash,
                "gate_status": r.gate_status,
                "trace_id": r.trace_id,
                "pipeline_trace_id": r.pipeline_trace_id,
                "voucher_count": len(r.block_vouchers),
                "voucher_numbers": [v.voucher_no for v in r.block_vouchers],
            }
            for r in order.results
        )
        distinct = tuple(
            sorted({r.edition_binding.edition_id for r in order.results})
        )

        lineage: dict[str, Any] = {}
        if verify_lineage:
            # Authorize every item trace (both the pipeline QUERY_REWRITE and the
            # batch BATCH_ITEM_REWRITE) against its adjudicated binding so that
            # legitimate pinned/cutover reads are not reported as stale drift.
            authorized: dict[str, str] = {}
            for r in order.results:
                signature = (
                    f"{r.edition_binding.edition_id}:{r.edition_binding.config_hash}"
                )
                authorized[r.trace_id] = signature
                if r.pipeline_trace_id:
                    authorized[r.pipeline_trace_id] = signature
            full_report = self.journal.verify_lineage(authorized_bindings=authorized)
            # Scope the readback to this order: warnings about other concurrent
            # orders must not contaminate this order's audit verdict.
            order_trace_ids = set(authorized)
            scoped_warnings = tuple(
                w for w in full_report.stale_cache_warnings
                if any(f"trace={tid}:" in w for tid in order_trace_ids)
            )
            lineage = {
                **full_report.to_dict(),
                "stale_cache_warnings": list(scoped_warnings),
                "valid": full_report.valid and not scoped_warnings,
            }

        return BatchAuditReport(
            batch_id=order.batch_id,
            policy=order.policy,
            status=order.status,
            pinned_edition=order.pinned_edition,
            cutover=order.cutover,
            item_edition_routing=routing,
            all_vouchers=vouchers,
            distinct_editions=distinct,
            results=order.results,
            lineage=lineage,
        )

        return BatchAuditReport(
            batch_id=order.batch_id,
            policy=order.policy,
            status=order.status,
            pinned_edition=order.pinned_edition,
            cutover=order.cutover,
            item_edition_routing=routing,
            all_vouchers=vouchers,
            distinct_editions=distinct,
            results=order.results,
            lineage=lineage,
        )
