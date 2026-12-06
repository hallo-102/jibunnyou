"""Official refund evidence for the live report boundary."""
import re
from datetime import datetime
from itertools import combinations

from .validation import NON_RUNNER

CONFIRMED_REFUND = "CONFIRMED_REFUND"
CONFIRMED_NO_REFUND = "CONFIRMED_NO_REFUND"
UNKNOWN = "UNKNOWN"


def refund_evidence(meta):
    """Older result revisions have unknown official refund status."""
    record = meta.get("official_refund")
    if record is None:
        return {"status": UNKNOWN, "horse_numbers": []}
    status = record["status"]
    horses = record["horse_numbers"]
    if status not in {CONFIRMED_REFUND, CONFIRMED_NO_REFUND, UNKNOWN}:
        raise ValueError("invalid official refund status")
    if (not isinstance(horses, list) or any(type(h) is not int or h <= 0 for h in horses)
            or len(set(horses)) != len(horses)):
        raise ValueError("invalid official refund horse numbers")
    if status != UNKNOWN:
        if not record.get("source") or not re.fullmatch(r"[0-9a-f]{64}", record.get("source_sha256", "")):
            raise ValueError("official refund source and SHA256 are required")
        if datetime.fromisoformat(record["acquired_at"]).utcoffset() is None:
            raise ValueError("official refund acquisition requires a timezone")
    full = meta.get("full_refund_confirmed") is True
    if ((status != CONFIRMED_REFUND and (horses or full))
            or (status == CONFIRMED_REFUND and not horses and not full)
            or (full and meta["race_state"] not in {"cancelled", "not_held"})):
        raise ValueError("official refund status and evidence disagree")
    return record


def official_tickets(record, race_state, marks, pre_horses, reported, awards, full_refund=False):
    """Return a confirmed map or a reason to leave the race unsettled."""
    if record["status"] == UNKNOWN:
        return None, "official_refund_unknown"
    horses = set(record["horse_numbers"])
    if race_state == "completed" and horses != {h for h, status in marks.items() if status in NON_RUNNER}:
        return None, "conflicting_official_refund"
    if full_refund:
        if awards or any(amount != 100 for amount in reported.values()):
            return None, "conflicting_official_refund"
        return dict.fromkeys(combinations(sorted(pre_horses), 3), 100), None
    if (any(amount != 100 or not horses.intersection(ticket) or not set(ticket) <= marks.keys() for ticket, amount in reported.items())
            or any(horses.intersection(ticket) for ticket in awards)):
        return None, "conflicting_official_refund"
    if record["status"] == CONFIRMED_NO_REFUND:
        return {}, None
    refunds = {ticket: 100 for ticket in combinations(sorted(marks), 3) if horses.intersection(ticket)}
    if not refunds:
        return None, "conflicting_official_refund"
    return refunds, None
