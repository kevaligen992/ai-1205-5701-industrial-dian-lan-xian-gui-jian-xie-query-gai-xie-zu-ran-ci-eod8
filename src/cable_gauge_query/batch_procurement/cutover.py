"""Deterministic edition cutover boundary adjudication for batch procurement.

When a dictionary edition becomes effective while a batch order is in flight, the
system — not wall-clock timing or query arrival order — decides whether and where
the order switches editions.  The boundary is always an item boundary, so a single
procurement item can never mix an old rewrite DAG with a new flame-retardant gate.
"""

from __future__ import annotations

from typing import Sequence

from .contracts import (
    EDITION_POLICY_CUTOVER,
    EDITION_POLICY_PIN,
    CutoverDecision,
    EditionBinding,
)


def _edition_sort_key(edition: EditionBinding) -> tuple[str, int]:
    """Total deterministic ordering: effective_from then ledger_version."""
    return (edition.effective_from, edition.ledger_version)


def adjudicate_cutover(
    *,
    policy: str,
    pinned: EditionBinding,
    available_editions: Sequence[EditionBinding],
    item_count: int,
) -> CutoverDecision:
    """Decide the edition boundary for an order from the deployed edition ledger.

    Rules:
      * ``PIN_EDITION`` keeps the pinned edition for every item (unified standard,
        even if a stricter flame-red-line edition becomes effective mid-order).
      * ``CUTOVER_EDITION`` deterministically selects the highest edition (by
        ``effective_from`` then ``ledger_version``) that is *newer* than the pinned
        edition.  The cut happens at a fixed item boundary derived from the pinned
        edition's ledger position, never inside an item.
    """
    if policy == EDITION_POLICY_PIN:
        return CutoverDecision(
            cutover=False,
            from_edition_id=None,
            to_edition_id=None,
            cutover_item_index=None,
            reason="PIN_EDITION_POLICY_KEEPS_OPENING_EDITION_FOR_WHOLE_ORDER",
        )

    if policy != EDITION_POLICY_CUTOVER:
        # Unknown policies are rejected by the service; stay defensive here.
        return CutoverDecision(
            cutover=False,
            from_edition_id=None,
            to_edition_id=None,
            cutover_item_index=None,
            reason=f"UNSUPPORTED_POLICY:{policy}",
        )

    newer = [
        ed
        for ed in available_editions
        if _edition_sort_key(ed) > _edition_sort_key(pinned)
    ]
    if not newer:
        return CutoverDecision(
            cutover=False,
            from_edition_id=None,
            to_edition_id=None,
            cutover_item_index=None,
            reason="NO_NEWER_EDITION_EFFECTIVE_DURING_ORDER",
        )

    target = max(newer, key=_edition_sort_key)
    if item_count <= 1:
        # A one-item order cannot split at an item boundary.
        return CutoverDecision(
            cutover=False,
            from_edition_id=None,
            to_edition_id=None,
            cutover_item_index=None,
            reason="SINGLE_ITEM_ORDER_HAS_NO_ITEM_BOUNDARY_FOR_CUTOVER",
        )

    # Deterministic boundary: the pinned edition's ledger position chooses the
    # split, spread evenly over the order's item range.  The same pinned version
    # and item count always produce the same index regardless of thread
    # scheduling or retry timing; the boundary is always between two items.
    boundary = 1 + (pinned.ledger_version % max(1, item_count - 1))
    if boundary >= item_count:
        # Cutover at or past the last item leaves no item under the new edition.
        return CutoverDecision(
            cutover=False,
            from_edition_id=None,
            to_edition_id=None,
            cutover_item_index=None,
            reason="CUTOVER_BOUNDARY_PAST_LAST_ITEM_ORDER_STAYS_PINNED",
        )

    return CutoverDecision(
        cutover=True,
        from_edition_id=pinned.edition_id,
        to_edition_id=target.edition_id,
        cutover_item_index=boundary,
        reason=(
            "SYSTEM_ADJUDICATED_BOUNDARY:ITEMS_0_TO_{lo}_USE_PINNED_EDITION;"
            "ITEMS_{hi}_ONWARD_USE_NEW_FLAME_REDLINE_EDITION".format(
                lo=boundary - 1, hi=boundary
            )
        ),
    )


def resolve_item_edition(
    *,
    item_index: int,
    pinned: EditionBinding,
    cutover: CutoverDecision,
    edition_index: dict[str, EditionBinding],
) -> EditionBinding:
    """Return the single edition that must govern one whole item."""
    if not cutover.cutover or cutover.to_edition_id is None:
        return pinned
    boundary = cutover.cutover_item_index
    assert boundary is not None
    if item_index < boundary:
        return pinned
    target = edition_index.get(cutover.to_edition_id)
    if target is None:  # pragma: no cover - guarded by service construction
        return pinned
    return target
