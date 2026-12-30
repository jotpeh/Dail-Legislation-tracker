"""Shared chamber inference for Dáil, Seanad, and Committee."""

from typing import Optional


def _infer_chamber_from_text(text: str) -> str:
    """Infer chamber from text using keyword heuristics. Defaults to Dáil."""
    if not text:
        return "Dáil"
    t = text.lower()
    if "seanad" in t or "senator" in t or "cathaoirleach" in t:
        return "Seanad"
    if "committee" in t or "select committee" in t or "joint committee" in t or "committee on" in t:
        return "Committee"
    if "dáil" in t or "dail" in t or "teachta" in t or "td" in t or "ceann comhairle" in t:
        return "Dáil"
    return "Dáil"


def infer_chamber_from_uri(uri: Optional[str]) -> Optional[str]:
    """Infer chamber from URI path. Returns None if no known chamber segment."""
    if not uri:
        return None
    normalized = (uri or "").lower()
    if "/dail/" in normalized:
        return "Dáil"
    if "/seanad/" in normalized:
        return "Seanad"
    if "committee" in normalized:
        return "Committee"
    return None


def infer_chamber(*, text: Optional[str] = None, uri: Optional[str] = None) -> str:
    """Infer chamber: URI wins if present, else text heuristics. Default Dáil."""
    chamber_from_uri = infer_chamber_from_uri(uri) if uri else None
    if chamber_from_uri is not None:
        return chamber_from_uri
    return _infer_chamber_from_text(text or "")
