"""
Verification helpers for LLM-generated debate summaries.

Produces QC flag dicts to merge into qc_flags: name_check (and optionally
name_check_failures, mentioned_persons), role_check (and optionally role_check_warnings).
"""

import re
import logging

logger = logging.getLogger(__name__)

# Stop-words that should not be part of a person name
_NAME_STOP = r"(?:and|the|for|of|to|said|asked|replied)\b"
# Patterns for "Title Name" - name is 1-3 words, including apostrophes in names
TITLE_NAME_RE = re.compile(
    r"\b(?:Deputy|Minister|TD|Senator)\s+([A-Za-zÀ-ÿ\-\.']+(?:\s+[A-Za-zÀ-ÿ\-\.']+){0,2})\b",
    re.UNICODE,
)
# "Name (Opposition)" or "Name (Sinn Féin)" etc. - capture name before parenthesis
NAME_PAREN_RE = re.compile(
    r"\b([A-Za-zÀ-ÿ\-\.']+(?:\s+[A-Za-zÀ-ÿ\-\.']+){0,2})\s*\((?:Opposition|Government|Sinn Féin|Fianna Fáil|Fine Gael|Labour|Green|Independent|Social Democrats|Aontú|PBP|etc\.?)\)",
    re.UNICODE | re.IGNORECASE,
)
# Opposition TD X, Government Minister Y
ROLE_NAME_RE = re.compile(
    r"\b(?:Opposition|Government)\s+(?:TD|Minister|Senator)?\s*([A-Za-zÀ-ÿ\-\.']+(?:\s+[A-Za-zÀ-ÿ\-\.']+){0,2})\b",
    re.UNICODE | re.IGNORECASE,
)


# Words that should not appear at end of a captured name (trailing verb/conjunction)
_TRAILING_STOP = {
    "and", "or", "the", "spoke", "said", "asked", "replied", "argued", "noted", "contributed", "also",
    "criticised", "criticized", "defended", "supported", "opposed", "welcomed",
}
_MIN_REFERENCE_MEMBER_COUNT = 50


def _looks_like_person_name(name):
    """
    Heuristic guard: keep only likely personal names.
    - Require at least 2 tokens
    - Each token starts with uppercase (allow Irish diacritics/apostrophes/hyphens)
    - Reject common connective/verb fragments
    """
    if not name:
        return False
    s = " ".join(name.split()).strip(" .,;:()[]{}\"'")
    parts = [p for p in s.split() if p]
    if len(parts) < 1 or len(parts) > 4:
        return False
    bad = {
        "argued", "stated", "responded", "highlighting", "expressed",
        "concerns", "also", "about", "that", "the", "for", "by", "of",
        "minister", "state",
    }
    for p in parts:
        pl = p.lower().strip(".,;:()[]{}\"'")
        if pl in bad:
            return False
        # Accept initials like "J." but otherwise require leading uppercase letter.
        if not re.match(r"^[A-ZÀ-Ý]", p):
            return False
    return True


def _has_person_language(summary):
    return bool(re.search(r"\b(deputy|minister|td|senator)\b", summary or "", re.IGNORECASE))


def _detect_summary_chamber(summary):
    text = summary or ""
    if re.search(r"\bcommittee\b", text, re.IGNORECASE):
        return "Committee"
    if re.search(r"\bseanad\b", text, re.IGNORECASE):
        return "Seanad"
    if re.search(r"\bd[áa]il\b", text, re.IGNORECASE):
        return "Dáil"
    return None


def _extract_names_from_summary(summary):
    """Extract person-like names from summary text. Returns set of normalized names."""
    if not summary or not isinstance(summary, str):
        return set()
    stop = {"the", "and", "for", "deputy", "minister", "td", "senator", "of", "to", "said", "asked", "replied"}
    names = set()
    for pat in (TITLE_NAME_RE, NAME_PAREN_RE, ROLE_NAME_RE):
        for m in pat.finditer(summary):
            name = (m.group(1) or "").strip()
            # Drop trailing non-name words (e.g. "John Doe spoke" -> "John Doe")
            words = name.split()
            while words and (
                words[-1].lower() in _TRAILING_STOP
                or not re.match(r"^[A-ZÀ-Ý]", words[-1])
            ):
                words.pop()
            name = " ".join(words)
            if len(name) > 1 and name.lower() not in stop:
                if " and " in name.lower():
                    for part in name.split(" and "):
                        part = part.strip()
                        if part and part.lower() not in stop and _looks_like_person_name(part):
                            names.add(part)
                else:
                    if _looks_like_person_name(name):
                        names.add(name)
    return names


def run_name_check(summary, transcript):
    """
    Check that every person name mentioned in the summary appears in the transcript.

    Returns a dict to merge into qc_flags:
      name_check: "pass" | "fail"
      name_check_failures: list of names not found (if any)
      mentioned_persons: list of names that were checked
    """
    names = _extract_names_from_summary(summary)
    if not names:
        return {"name_check": "pass", "mentioned_persons": []}
    transcript_lower = (transcript or "").lower()
    failures = []
    for name in names:
        if name.lower() not in transcript_lower:
            failures.append(name)
    return {
        "name_check": "pass" if not failures else "fail",
        "name_check_failures": failures,
        "mentioned_persons": list(names),
    }


def run_current_member_check(summary, reference):
    """
    Validate extracted summary names against the current-members reference list.
    """
    if reference is None:
        return {"current_member_check": "skip", "non_current_member_mentions": []}
    try:
        current = reference.get_current_member_names() or set()
    except AttributeError:
        return {"current_member_check": "skip", "non_current_member_mentions": []}
    if not current:
        return {"current_member_check": "skip", "non_current_member_mentions": []}

    names = _extract_names_from_summary(summary)
    if len(current) < _MIN_REFERENCE_MEMBER_COUNT:
        has_person = bool(names) or _has_person_language(summary)
        if has_person:
            return {
                "current_member_check": "fail",
                "non_current_member_mentions": ["reference_member_list_unreliable"],
            }
        return {"current_member_check": "skip", "non_current_member_mentions": []}

    # Build normalization helpers so we can distinguish:
    # - full-name misses (hard signal)
    # - surname-only mentions that are ambiguous (soft signal)
    current_norm = {_normalize_name_for_match(n) for n in current}
    # Map from surname -> set of full names with that surname
    surname_index = {}
    for full in current:
        tokens = [t for t in str(full).split() if t]
        if not tokens:
            continue
        last = tokens[-1].lower()
        surname_index.setdefault(last, set()).add(full)

    hard_missing = []
    soft_surname_flags = []

    for name in names:
        norm = _normalize_name_for_match(name)
        parts = [p for p in name.split() if p]
        if len(parts) >= 2:
            # Full (or multi-token) name: treat as high-confidence.
            if norm not in current_norm:
                hard_missing.append(name)
            continue

        # Single-token mention – treat as low-confidence surname-style reference.
        surname = parts[0].lower()
        candidates = surname_index.get(surname, set())
        if not candidates:
            # No obvious current member with this surname; treat as soft-only.
            soft_surname_flags.append(name)
            continue
        if len(candidates) == 1:
            # Unique surname among current members: upgrade to hard check.
            only_full = next(iter(candidates))
            if _normalize_name_for_match(only_full) not in current_norm:
                hard_missing.append(name)
        else:
            # Multiple current members share this surname; ambiguous -> soft flag.
            soft_surname_flags.append(name)

    return {
        "current_member_check": "pass" if not hard_missing else "fail",
        # Hard non-current members (typically full-name mismatches)
        "non_current_member_mentions": sorted(set(hard_missing)),
        # Ambiguous or surname-only mentions kept as a soft signal
        "non_current_member_mentions_soft": sorted(set(soft_surname_flags)),
    }


def _extract_role_attributions(summary):
    """
    Find (name, role) where role is 'government' or 'opposition'.
    Returns list of (name_normalized, 'government'|'opposition').
    """
    if not summary or not isinstance(summary, str):
        return []
    pairs = []
    # "Opposition TD X" / "Government Minister Y"
    for m in ROLE_NAME_RE.finditer(summary):
        name = (m.group(1) or "").strip()
        if not name:
            continue
        # Determine role from context: look at the word before the name
        start = max(0, m.start())
        snippet = summary[start : m.end()].lower()
        if "opposition" in snippet:
            pairs.append((name, "opposition"))
        elif "government" in snippet:
            pairs.append((name, "government"))
    # "X (Opposition)" style
    for m in re.finditer(
        r"\b([A-Za-zÀ-ÿ\-\.']+(?:\s+[A-Za-zÀ-ÿ\-\.']+){0,3})\s*\((Opposition|Government)\)",
        summary,
        re.UNICODE | re.IGNORECASE,
    ):
        name = (m.group(1) or "").strip()
        role = (m.group(2) or "").strip().lower()
        if name and role in ("opposition", "government"):
            pairs.append((name, role))
    return pairs


def _normalize_name_for_match(name):
    """Normalize for fuzzy matching: lowercase, collapse spaces."""
    return " ".join((name or "").lower().split())


def run_role_check(summary, reference):
    """
    Check that opposition/government attributions in the summary match the reference.

    reference must provide get_government_members() and get_opposition_members()
    returning sets of names.

    Returns a dict to merge into qc_flags:
      role_check: "pass" | "fail" | "skip"
      role_check_warnings: list of (name, stated_role, expected_role) or similar
    """
    if reference is None:
        return {"role_check": "skip"}
    try:
        gov = reference.get_government_members() or set()
        opp = reference.get_opposition_members() or set()
    except AttributeError:
        return {"role_check": "skip"}
    if not gov and not opp:
        return {"role_check": "skip"}
    # Normalize reference names for matching
    gov_norm = {_normalize_name_for_match(n): n for n in gov}
    opp_norm = {_normalize_name_for_match(n): n for n in opp}
    pairs = _extract_role_attributions(summary)
    if not pairs:
        return {"role_check": "pass", "role_check_warnings": []}
    warnings = []
    for name, stated_role in pairs:
        # Strip trailing verbs so "John Doe replied" -> "John Doe" for lookup
        words = name.split()
        while words and words[-1].lower() in _TRAILING_STOP:
            words.pop()
        name = " ".join(words)
        if not name:
            continue
        nnorm = _normalize_name_for_match(name)
        in_gov = nnorm in gov_norm
        in_opp = nnorm in opp_norm
        if stated_role == "government" and in_opp:
            # Hard contradiction: stated as government but reference says opposition.
            warnings.append((name, "government", "opposition"))
        elif stated_role == "opposition" and in_gov:
            # Hard contradiction: stated as opposition but reference says government.
            warnings.append((name, "opposition", "government"))
        # Strict mode: if a role is attributed but name is absent from both sets,
        # treat as unverifiable and flag it for review.
        elif not in_gov and not in_opp:
            # Name not found in either set – unverifiable, but treat as soft.
            warnings.append((name, stated_role, "unverifiable"))
    # Separate hard vs soft failures:
    hard = []
    soft = []
    for (nm, stated, expected) in warnings:
        if expected in ("government", "opposition"):
            hard.append((nm, stated, expected))
        else:
            soft.append((nm, stated, expected))

    if hard:
        role_state = "fail"
    elif soft:
        role_state = "soft_fail"
    else:
        role_state = "pass"

    result = {
        "role_check": role_state,
        "role_check_warnings": [list(w) for w in warnings],
    }
    return result


def run_summary_reference_sanity(summary, reference, expected_chamber=None):
    """
    Lightweight sanity check usable at report time (without transcript):
    - role labels must align to reference
    - named people should be current members
    """
    role = run_role_check(summary, reference)
    current = run_current_member_check(summary, reference)
    role_state = role.get("role_check")
    # Only hard role or member failures should flip the overall sanity check.
    failed = (
        role_state == "fail"
        or current.get("current_member_check") == "fail"
    )
    chamber_warning = None
    detected_chamber = _detect_summary_chamber(summary)
    if expected_chamber and detected_chamber and detected_chamber != expected_chamber:
        # Chamber mismatch is a soft signal: report it, but do not block publication.
        chamber_warning = [detected_chamber, expected_chamber, "chamber_mismatch"]
    out = {
        "reference_sanity": "fail" if failed else "pass",
        "role_check": role.get("role_check"),
        "role_check_warnings": role.get("role_check_warnings", []),
        "current_member_check": current.get("current_member_check"),
        "non_current_member_mentions": current.get("non_current_member_mentions", []),
    }
    if chamber_warning:
        out["chamber_check"] = "soft_fail"
        out["chamber_warning"] = chamber_warning
    elif expected_chamber:
        out["chamber_check"] = "pass"
    return out


def build_reference_roles_for_transcript(transcript, reference, cap=80):
    """
    Build a compact name->role map for names that appear in the transcript.
    This is passed to the LLM prompt to discourage role hallucinations.
    """
    if reference is None:
        return {}
    try:
        gov = reference.get_government_members() or set()
        opp = reference.get_opposition_members() or set()
    except AttributeError:
        return {}
    if not gov and not opp:
        return {}

    text = (transcript or "").lower()
    out = {}
    for name in gov:
        if name and name.lower() in text:
            out[name] = "government"
            if len(out) >= cap:
                return out
    for name in opp:
        if name and name.lower() in text:
            out[name] = "opposition"
            if len(out) >= cap:
                return out
    return out


# Chatbot-style replies (praise, follow-up offers) that are not a news summary.
_CONVERSATIONAL_OPENER = re.compile(
    r"^\W*(okay|ok|sure|certainly|absolutely|great|thank|here(?:['’]s| is)|"
    r"that(?:['’]s| is) an? (?:excellent|great|good|fantastic)|you(?:['’]ve| have))\b",
    re.IGNORECASE,
)
_CONVERSATIONAL_OFFER = re.compile(
    r"would you like me to|do you want me to|let me know if|"
    r"to build on this|i can (?:also )?(?:expand|provide|help|analy[sz]e)",
    re.IGNORECASE,
)


def looks_conversational(text):
    """True if the model replied to the reader instead of writing a summary."""
    text = text or ""
    return bool(_CONVERSATIONAL_OPENER.match(text) or _CONVERSATIONAL_OFFER.search(text))
