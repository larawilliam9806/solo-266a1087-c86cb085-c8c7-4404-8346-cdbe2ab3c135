"""Forensic evidence retention and JSON package serialization.

The gateway keeps two *rolling* tables with their original capacities
(``GatewayClock.history`` probe rounds and ``GatewayClock._issued_log``
issuance records).  The forensic layer is a separate, reference-driven
archive:

* every completed :class:`~app.gateway.RoundRecord` (with the full
  per-source :class:`~app.ntp.ProbeResult` details) is remembered;
* every issuance sequence number stores references to the round that was
  effective at issuance time and to the round of the last successful
  calibration;
* when an issuance leaves the rolling issued log its link is dropped;
* round details that have left the rolling probe list and are no longer
  referenced by the current round or by any retained issuance are reclaimed.

This guarantees that after a dual-source timeout the timeout round and the
last successful calibration round stay available for every still-retained
issuance, even after both have been evicted from the probe list.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class ForensicRangeUnavailable(Exception):
    """A requested issuance range cannot be served in full.

    The payload carries the server's current continuous-number horizon so the
    HTTP layer can reject the download and tell the operator which range is
    actually可取 (available).
    """

    def __init__(
        self,
        message: str,
        *,
        requested_from: int | None,
        requested_to: int | None,
        available_range: dict[str, Any] | None,
        kind: str = "range_not_fully_available",
    ) -> None:
        super().__init__(message)
        self.message = message
        self.requested_from = requested_from
        self.requested_to = requested_to
        self.available_range = available_range
        self.kind = kind

    def error_body(self) -> dict[str, Any]:
        """JSON-safe error body (also consumed by the browser UI)."""

        return {
            "error": self.kind,
            "message": self.message,
            "detail": self.message,
            "requested_range": {
                "from_seq": self.requested_from,
                "to_seq": self.requested_to,
            },
            "available_range": self.available_range,
        }


@dataclass(frozen=True)
class IssueLink:
    """References to the two rounds an issuance depends on."""

    seq: int
    effective_round_seq: int | None
    calibration_round_seq: int | None


class ForensicArchive:
    """Reference-driven store of full round records and issuance links."""

    def __init__(self) -> None:
        # round sequence number -> full RoundRecord (never mutated after it is
        # published to the archive)
        self.rounds: dict[int, Any] = {}
        # issuance sequence number -> IssueLink
        self.links: dict[int, IssueLink] = {}

    def remember_round(self, record: Any) -> None:
        self.rounds[int(record.seq)] = record

    def add_issue_link(
        self,
        seq: int,
        effective_round_seq: int | None,
        calibration_round_seq: int | None,
    ) -> None:
        self.links[int(seq)] = IssueLink(
            seq=int(seq),
            effective_round_seq=(
                int(effective_round_seq)
                if effective_round_seq is not None
                else None
            ),
            calibration_round_seq=(
                int(calibration_round_seq)
                if calibration_round_seq is not None
                else None
            ),
        )

    def prune_issue_links(self, retained_issue_seqs: set[int]) -> None:
        """Drop links for issuances that rolled out of the issued log."""

        for seq in list(self.links):
            if seq not in retained_issue_seqs:
                del self.links[seq]

    def gc_rounds(
        self,
        history_round_seqs: set[int],
        current_round_seq: int | None,
    ) -> None:
        """Reclaim round details no longer needed.

        A round is kept while it (a) is still in the rolling probe list,
        (b) is the current ``last_round`` governing issuance, or (c) is
        referenced by a retained issuance link (effective round or last
        calibration).  Everything else is reclaimed.
        """

        needed: set[int] = set(history_round_seqs)
        if current_round_seq is not None:
            needed.add(int(current_round_seq))
        for link in self.links.values():
            if link.effective_round_seq is not None:
                needed.add(link.effective_round_seq)
            if link.calibration_round_seq is not None:
                needed.add(link.calibration_round_seq)
        for seq in list(self.rounds):
            if seq not in needed:
                del self.rounds[seq]


def probe_to_dict(name: str, result: Any) -> dict[str, Any]:
    """Full probe detail for one source (the raw ProbeResult fields)."""

    if result is None:
        return {
            "name": name,
            "ok": False,
            "offset": None,
            "rtt": None,
            "arrived_mono": None,
            "server_epoch_at_arrival": None,
        }
    return {
        "name": name,
        "ok": bool(result.ok),
        "offset": result.offset,
        "rtt": result.rtt,
        "arrived_mono": result.arrived_mono,
        "server_epoch_at_arrival": result.server_epoch_at_arrival,
    }


def round_to_dict(record: Any) -> dict[str, Any]:
    """Serialize a full probe round, including both sources' details."""

    return {
        "seq": int(record.seq),
        "started_at": getattr(record, "started_wall", None),
        "started_mono": record.started_mono,
        "chosen": record.chosen,
        "reason": record.reason,
        "calibration": record.calibration,
        "primary": probe_to_dict("primary", record.primary),
        "secondary": probe_to_dict("secondary", record.secondary),
    }


def available_range_from_log(
    issued_log: list[dict[str, Any]], capacity: int
) -> dict[str, Any]:
    """Continuous-number horizon of the rolling issuance table."""

    if not issued_log:
        return {
            "first_seq": None,
            "last_seq": None,
            "retained": 0,
            "capacity": int(capacity),
        }
    return {
        "first_seq": int(issued_log[0]["seq"]),
        "last_seq": int(issued_log[-1]["seq"]),
        "retained": len(issued_log),
        "capacity": int(capacity),
    }
