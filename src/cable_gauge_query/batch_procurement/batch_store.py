"""SQLite WAL durable store for M8 batch procurement orders and interception vouchers.

The store survives process interruption: an order can be reopened and resumed on a
fresh service instance.  Interception vouchers carry a global UNIQUE constraint so
that retried items can never double-issue a credential for the same logical slip.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Sequence

from ..core.cable_store import CableGaugeError, WalDatabase, utc_now_iso
from .contracts import (
    BATCH_STATUS_COMPLETED,
    BATCH_STATUS_FAILED,
    BATCH_STATUS_OPEN,
    BatchItem,
    BatchItemResult,
    BatchOrder,
    BlockVoucher,
    CutoverDecision,
    EditionBinding,
)


class BatchOrderNotFoundError(CableGaugeError):
    code = "BATCH_ORDER_NOT_FOUND"
    http_status = 404


class BatchOrderStateError(CableGaugeError):
    code = "BATCH_ORDER_STATE_INVALID"
    http_status = 409


class BatchPolicyError(CableGaugeError):
    code = "BATCH_POLICY_INVALID"
    http_status = 422


class VoucherAlreadyIssuedError(CableGaugeError):
    code = "BLOCK_VOUCHER_DUPLICATE"
    http_status = 409


class BatchOrderStore:
    """WAL-backed persistence for batch orders, item results, and block vouchers."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = Path(state_dir)
        self.db = WalDatabase(self.state_dir / "cable_batch_orders.sqlite3")
        self._ensure_schema()

    def _ensure_schema(self) -> None:
        with self.db.begin_immediate() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_orders (
                    batch_id TEXT PRIMARY KEY,
                    policy TEXT NOT NULL,
                    status TEXT NOT NULL,
                    opened_utc TEXT NOT NULL,
                    completed_utc TEXT,
                    pinned_edition_id TEXT NOT NULL,
                    pinned_ledger_version INTEGER NOT NULL,
                    pinned_config_hash TEXT NOT NULL,
                    pinned_effective_from TEXT NOT NULL,
                    cutover_json TEXT NOT NULL,
                    item_count INTEGER NOT NULL,
                    next_item_index INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_items (
                    batch_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    query_id TEXT NOT NULL,
                    raw_query TEXT NOT NULL,
                    required_ampacity_a REAL NOT NULL,
                    context TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (batch_id, item_index)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_item_results (
                    batch_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    query_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    edition_id TEXT NOT NULL,
                    ledger_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    effective_from TEXT NOT NULL,
                    trace_id TEXT NOT NULL,
                    pipeline_trace_id TEXT,
                    gate_status TEXT NOT NULL,
                    ood_rejected INTEGER NOT NULL,
                    top_sku TEXT,
                    error_code TEXT,
                    error_message TEXT,
                    PRIMARY KEY (batch_id, item_index)
                )
                """
            )
            self._ensure_column(
                conn,
                "batch_item_results",
                "pipeline_trace_id",
                "ALTER TABLE batch_item_results ADD COLUMN pipeline_trace_id TEXT",
            )
            # Global uniqueness: one credential per (order, item, candidate, slip reason).
            # Retries hit this constraint instead of producing a second voucher.
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS block_vouchers (
                    voucher_no TEXT NOT NULL PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    query_id TEXT NOT NULL,
                    slip_id TEXT NOT NULL,
                    candidate_id TEXT NOT NULL,
                    block_reason TEXT NOT NULL,
                    edition_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    issued_utc TEXT NOT NULL,
                    UNIQUE (batch_id, item_index, candidate_id, block_reason)
                )
                """
            )

    # ------------------------------------------------------------------ orders
    def insert_order(
        self,
        *,
        batch_id: str,
        policy: str,
        pinned: EditionBinding,
        cutover: CutoverDecision,
        items: Sequence[BatchItem],
    ) -> None:
        opened = utc_now_iso()
        try:
            with self.db.begin_immediate() as conn:
                conn.execute(
                    """
                    INSERT INTO batch_orders (
                        batch_id, policy, status, opened_utc, completed_utc,
                        pinned_edition_id, pinned_ledger_version, pinned_config_hash,
                        pinned_effective_from, cutover_json, item_count, next_item_index
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        batch_id,
                        policy,
                        BATCH_STATUS_OPEN,
                        opened,
                        pinned.edition_id,
                        pinned.ledger_version,
                        pinned.config_hash,
                        pinned.effective_from,
                        json.dumps(cutover.to_dict(), sort_keys=True, ensure_ascii=False),
                        len(items),
                    ),
                )
                conn.executemany(
                    """
                    INSERT INTO batch_items (
                        batch_id, item_index, query_id, raw_query,
                        required_ampacity_a, context
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            batch_id,
                            it.item_index,
                            it.query_id,
                            it.raw_query,
                            it.required_ampacity_a,
                            it.context,
                        )
                        for it in items
                    ],
                )
        except sqlite3.IntegrityError as exc:  # pragma: no cover - defensive
            raise BatchOrderStateError(
                f"Batch order already exists: {batch_id}",
                details={"batch_id": batch_id},
            ) from exc

    def _ensure_column(
        self,
        conn: sqlite3.Connection,
        table: str,
        column: str,
        ddl: str,
    ) -> None:
        """Lightweight idempotent migration for databases created before a column existed."""
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in columns:
            conn.execute(ddl)

    def _load_order_row(self, conn: sqlite3.Connection, batch_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM batch_orders WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            raise BatchOrderNotFoundError(
                f"Batch procurement order not found: {batch_id}",
                details={"batch_id": batch_id},
            )
        return row

    def _row_to_order(self, conn: sqlite3.Connection, row: sqlite3.Row) -> BatchOrder:
        batch_id = str(row["batch_id"])
        pinned = EditionBinding(
            edition_id=str(row["pinned_edition_id"]),
            ledger_version=int(row["pinned_ledger_version"]),
            config_hash=str(row["pinned_config_hash"]),
            effective_from=str(row["pinned_effective_from"]),
        )
        cutover = CutoverDecision(**json.loads(str(row["cutover_json"])))

        item_rows = conn.execute(
            "SELECT * FROM batch_items WHERE batch_id = ? ORDER BY item_index ASC",
            (batch_id,),
        ).fetchall()
        items = tuple(
            BatchItem(
                item_index=int(r["item_index"]),
                query_id=str(r["query_id"]),
                raw_query=str(r["raw_query"]),
                required_ampacity_a=float(r["required_ampacity_a"]),
                context=str(r["context"]),
            )
            for r in item_rows
        )

        result_rows = conn.execute(
            "SELECT * FROM batch_item_results WHERE batch_id = ? ORDER BY item_index ASC",
            (batch_id,),
        ).fetchall()
        results = tuple(self._row_to_result(conn, r) for r in result_rows)

        return BatchOrder(
            batch_id=batch_id,
            policy=str(row["policy"]),
            status=str(row["status"]),
            opened_utc=str(row["opened_utc"]),
            completed_utc=str(row["completed_utc"]) if row["completed_utc"] else None,
            pinned_edition=pinned,
            cutover=cutover,
            items=items,
            results=results,
            item_count=int(row["item_count"]),
            next_item_index=int(row["next_item_index"]),
        )

    def _row_to_result(self, conn: sqlite3.Connection, row: sqlite3.Row) -> BatchItemResult:
        batch_id = str(row["batch_id"])
        item_index = int(row["item_index"])
        binding = EditionBinding(
            edition_id=str(row["edition_id"]),
            ledger_version=int(row["ledger_version"]),
            config_hash=str(row["config_hash"]),
            effective_from=str(row["effective_from"]),
        )
        voucher_rows = conn.execute(
            "SELECT * FROM block_vouchers WHERE batch_id = ? AND item_index = ? ORDER BY voucher_no ASC",
            (batch_id, item_index),
        ).fetchall()
        vouchers = tuple(
            BlockVoucher(
                voucher_no=str(r["voucher_no"]),
                batch_id=batch_id,
                item_index=item_index,
                query_id=str(r["query_id"]),
                slip_id=str(r["slip_id"]),
                candidate_id=str(r["candidate_id"]),
                block_reason=str(r["block_reason"]),
                edition_id=str(r["edition_id"]),
                config_hash=str(r["config_hash"]),
            )
            for r in voucher_rows
        )
        return BatchItemResult(
            item_index=item_index,
            query_id=str(row["query_id"]),
            status=str(row["status"]),
            edition_binding=binding,
            trace_id=str(row["trace_id"]),
            pipeline_trace_id=(
                str(row["pipeline_trace_id"]) if row["pipeline_trace_id"] else None
            ),
            gate_status=str(row["gate_status"]),
            ood_rejected=bool(row["ood_rejected"]),
            top_sku=str(row["top_sku"]) if row["top_sku"] else None,
            block_vouchers=vouchers,
            error_code=str(row["error_code"]) if row["error_code"] else None,
            error_message=str(row["error_message"]) if row["error_message"] else None,
        )

    def get_order(self, batch_id: str) -> BatchOrder:
        with self.db.read_only() as conn:
            return self._row_to_order(conn, self._load_order_row(conn, batch_id))

    def list_orders(self) -> list[BatchOrder]:
        with self.db.read_only() as conn:
            rows = conn.execute(
                "SELECT * FROM batch_orders ORDER BY opened_utc ASC, batch_id ASC"
            ).fetchall()
            return [self._row_to_order(conn, r) for r in rows]

    # ------------------------------------------------------------------ items
    def claim_next_pending_index(self, batch_id: str) -> int | None:
        """Atomically advance the resume cursor; returns None when the order is done."""
        with self.db.begin_immediate() as conn:
            row = self._load_order_row(conn, batch_id)
            status = str(row["status"])
            if status == BATCH_STATUS_COMPLETED:
                return None
            if status == BATCH_STATUS_FAILED:
                raise BatchOrderStateError(
                    f"Batch order {batch_id} is in FAILED state and cannot resume",
                    details={"batch_id": batch_id},
                )
            next_index = int(row["next_item_index"])
            if next_index >= int(row["item_count"]):
                return None
            conn.execute(
                "UPDATE batch_orders SET next_item_index = ? WHERE batch_id = ?",
                (next_index + 1, batch_id),
            )
            return next_index

    def record_item_result(
        self,
        *,
        batch_id: str,
        result: BatchItemResult,
    ) -> None:
        with self.db.begin_immediate() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO batch_item_results (
                    batch_id, item_index, query_id, status, edition_id, ledger_version,
                    config_hash, effective_from, trace_id, pipeline_trace_id,
                    gate_status, ood_rejected, top_sku, error_code, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    result.item_index,
                    result.query_id,
                    result.status,
                    result.edition_binding.edition_id,
                    result.edition_binding.ledger_version,
                    result.edition_binding.config_hash,
                    result.edition_binding.effective_from,
                    result.trace_id,
                    result.pipeline_trace_id,
                    result.gate_status,
                    1 if result.ood_rejected else 0,
                    result.top_sku,
                    result.error_code,
                    result.error_message,
                ),
            )

    def mark_order_status(self, batch_id: str, status: str) -> None:
        completed = utc_now_iso() if status in {BATCH_STATUS_COMPLETED, BATCH_STATUS_FAILED} else None
        with self.db.begin_immediate() as conn:
            self._load_order_row(conn, batch_id)
            if completed is None:
                conn.execute(
                    "UPDATE batch_orders SET status = ? WHERE batch_id = ?",
                    (status, batch_id),
                )
            else:
                conn.execute(
                    "UPDATE batch_orders SET status = ?, completed_utc = ? WHERE batch_id = ?",
                    (status, completed, batch_id),
                )

    # ---------------------------------------------------------------- vouchers
    def issue_voucher(self, voucher: BlockVoucher) -> BlockVoucher:
        """Persist a unique interception credential; retries return the stored one.

        The UNIQUE (batch_id, item_index, candidate_id, block_reason) constraint
        makes issuance idempotent: a retried item reuses the original voucher
        instead of double-issuing.
        """
        issued_utc = utc_now_iso()
        with self.db.begin_immediate() as conn:
            existing = conn.execute(
                """
                SELECT * FROM block_vouchers
                WHERE batch_id = ? AND item_index = ? AND candidate_id = ? AND block_reason = ?
                """,
                (
                    voucher.batch_id,
                    voucher.item_index,
                    voucher.candidate_id,
                    voucher.block_reason,
                ),
            ).fetchone()
            if existing is not None:
                return BlockVoucher(
                    voucher_no=str(existing["voucher_no"]),
                    batch_id=str(existing["batch_id"]),
                    item_index=int(existing["item_index"]),
                    query_id=str(existing["query_id"]),
                    slip_id=str(existing["slip_id"]),
                    candidate_id=str(existing["candidate_id"]),
                    block_reason=str(existing["block_reason"]),
                    edition_id=str(existing["edition_id"]),
                    config_hash=str(existing["config_hash"]),
                )
            try:
                conn.execute(
                    """
                    INSERT INTO block_vouchers (
                        voucher_no, batch_id, item_index, query_id, slip_id,
                        candidate_id, block_reason, edition_id, config_hash, issued_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        voucher.voucher_no,
                        voucher.batch_id,
                        voucher.item_index,
                        voucher.query_id,
                        voucher.slip_id,
                        voucher.candidate_id,
                        voucher.block_reason,
                        voucher.edition_id,
                        voucher.config_hash,
                        issued_utc,
                    ),
                )
            except sqlite3.IntegrityError as exc:  # pragma: no cover - race safety net
                raise VoucherAlreadyIssuedError(
                    "Interception voucher already issued for this block slip",
                    details={
                        "batch_id": voucher.batch_id,
                        "item_index": voucher.item_index,
                        "candidate_id": voucher.candidate_id,
                    },
                ) from exc
        return voucher

    def list_vouchers(self, batch_id: str) -> list[BlockVoucher]:
        with self.db.read_only() as conn:
            rows = conn.execute(
                "SELECT * FROM block_vouchers WHERE batch_id = ? ORDER BY item_index ASC, voucher_no ASC",
                (batch_id,),
            ).fetchall()
        return [
            BlockVoucher(
                voucher_no=str(r["voucher_no"]),
                batch_id=str(r["batch_id"]),
                item_index=int(r["item_index"]),
                query_id=str(r["query_id"]),
                slip_id=str(r["slip_id"]),
                candidate_id=str(r["candidate_id"]),
                block_reason=str(r["block_reason"]),
                edition_id=str(r["edition_id"]),
                config_hash=str(r["config_hash"]),
            )
            for r in rows
        ]
