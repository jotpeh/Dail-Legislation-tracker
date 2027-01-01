"""
Verification helpers for LLM-generated debate summaries.

Produces QC flag dicts to merge into qc_flags: name_check (and optionally
name_check_failures, mentioned_persons), role_check (and optionally role_check_warnings).
"""

import re
import logging
import unicodedata

from reference_members import name_keys, normalize_name
from speakers import speaker_roles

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
            # "TD Carol Nolan." ends the sentence; a final initial ("Conor D.") keeps its dot.
            if name.endswith(".") and len(name.split()[-1].rstrip(".")) > 1:
                name = name.rstrip(".")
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


# A capitalised name word; the first needs two letters, later ones may be an initial or "Ó"/"O".
_NAME_FIRST = r"[A-ZÀ-Ý][A-Za-zÀ-ÿ'’\-]+"
_NAME_NEXT = r"[A-ZÀ-Ý][A-Za-zÀ-ÿ'’\-]*"
_NAME_WORDS = rf"{_NAME_FIRST}(?:\s+{_NAME_NEXT}){{0,2}}"
# Title followed by capitalised words only. TITLE_NAME_RE also takes lowercase words, so
# "the Minister was wrong. Senator X" swallows the next title; this pattern does not.
_CAP_TITLE_RE = re.compile(
    rf"\b(?:Deputy|Senator|Teachta|Minister of State|Minister|TD|Mr|Mrs|Ms|Dr|Professor|Prof)\.?\s+({_NAME_WORDS})"
)
# "Louise O'Reilly, a TD" / "Eoin Ó Broin, the Sinn Féin TD"
_APPOSITIVE_RE = re.compile(
    rf"\b({_NAME_FIRST}(?:\s+{_NAME_NEXT}){{1,2}}),?\s+(?:a|an|the)\s+(?:[\w\-]+\s+){{0,2}}(?:TD|Senator|Deputy|Teachta)\b",
    re.UNICODE,
)


_UNTITLED_RE = None


def _untitled_person_names(summary, reference):
    """Names written with no title before a claim verb ("Ged Nash argued…").

    Only words that are a member's first name in the reference start a person's name here,
    so "Sinn Féin said" or "Health Service Executive said" are not read as people.
    """
    global _UNTITLED_RE
    first_names = reference.first_name_keys() if reference is not None and hasattr(reference, "first_name_keys") else set()
    if not first_names:
        return set()
    if _UNTITLED_RE is None:
        _UNTITLED_RE = re.compile(
            rf"(?<![A-Za-zÀ-ÿ'\-])({_NAME_FIRST}(?:\s+{_NAME_NEXT}){{1,3}})\s+(?:{_CLAIM_VERBS})\b", re.UNICODE
        )
    names = set()
    for m in _UNTITLED_RE.finditer(summary):
        words = m.group(1).split()
        for start in range(len(words) - 1):  # leading words such as "Taoiseach" are skipped
            if name_keys(words[start]) & first_names:
                names.add(" ".join(words[start:]))
                break
    return names


def _extract_roster_names(summary, reference=None):
    """Names the roster check looks at: everything the existing extractor finds plus
    Teachta-titled, appositive ("X, a TD") and untitled-before-a-verb mentions."""
    # A typographic apostrophe would cut "Jim O’Callaghan" to "Jim O" in the older extractor.
    summary = (summary or "").replace("\u2019", "'").replace("\u2018", "'")
    # The existing extractor lets a name run across a full stop ("Smith. Deputy Sinn"); drop those.
    names = {n for n in _extract_names_from_summary(summary) if not re.search(r"\w{2,}\.", n)}
    for pattern in (_CAP_TITLE_RE, _APPOSITIVE_RE):
        for m in pattern.finditer(summary):
            words = m.group(1).split()
            while words and words[-1].lower() in _TRAILING_STOP:
                words.pop()
            name = " ".join(words)
            if name and _looks_like_person_name(name):
                names.add(name)
    names |= _untitled_person_names(summary, reference)
    # "Deputy Boyd Barrett's amendment": the person is Boyd Barrett.
    return {re.sub(r"'s$", "", n) for n in names}


def _speaker_full_keys(speaker, reference):
    keys = name_keys(speaker.get("display_name")) | name_keys(speaker.get("label"))
    code = speaker.get("member_code")
    if reference is not None and code:
        keys |= reference.alias_keys(code)
    return keys


def _speaker_surname_keys(speaker, reference):
    code = speaker.get("member_code")
    if reference is not None and code and reference.surname_keys(code):
        return reference.surname_keys(code)
    parts = normalize_name(speaker.get("display_name")).split()
    return name_keys(parts[-1]) if parts else set()


class _SpeakerIndex:
    """Finds the roster speaker a name in a summary refers to."""

    def __init__(self, speakers, reference):
        self.speakers = speakers
        self._full = [_speaker_full_keys(s, reference) for s in speakers]
        self._surname = [_speaker_surname_keys(s, reference) for s in speakers]

    def lookup(self, name):
        """(status, speakers): 'match' (one or more full-name hits, or one surname hit),
        'ambiguous' (a bare surname shared by several speakers) or 'missing'."""
        keys = name_keys(name)
        full = [i for i, fk in enumerate(self._full) if keys & fk]
        if full:
            return "match", [self.speakers[i] for i in full]
        surname = [i for i, sk in enumerate(self._surname) if keys & sk]
        if len(surname) == 1:
            return "match", [self.speakers[surname[0]]]
        if len(surname) > 1:
            return "ambiguous", [self.speakers[i] for i in surname]
        return "missing", []


def _fold(text):
    decomposed = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in decomposed if not unicodedata.combining(c)).lower().replace("\u2019", "'")


_CLAIM_VERBS = (
    "argued|said|stated|outlined|told|replied|responded|noted|stressed|insisted|claimed|explained|"
    "defended|confirmed|acknowledged|welcomed|criticised|criticized|announced|added|emphasised|"
    "emphasized|highlighted|maintained|rejected|described|suggested|proposed|moved|introduced|"
    "expressed|warned|accepted|conceded|ruled|urged|told the House|pointed out"
)
# Verbs that say the office holder made a case, which needs more than a word or two of speech.
_ARGUMENT_VERBS = {
    "argued", "outlined", "explained", "stressed", "insisted", "claimed", "defended", "highlighted",
    "emphasised", "emphasized", "maintained", "described", "suggested", "proposed", "criticised",
    "criticized", "warned", "rejected", "urged", "introduced",
}
MIN_ARGUMENT_WORDS = 25
_OFFICE_CLAIM_RE = re.compile(
    r"\b[Tt]he\s+(Minister of State|Minister|Taoiseach|Tánaiste|Ceann Comhairle|Leas-Cheann Comhairle|"
    r"Leas-Chathaoirleach|Cathaoirleach)\b(?P<rest>[^.;:!?]{0,100}?)\b(?P<verb>" + _CLAIM_VERBS + r")\b",
    re.UNICODE,
)
_PORTFOLIO_RE = re.compile(r"^\s+for\s+(?P<portfolio>[A-Z][^.;:!?]*?)\s*$")
# "for Housing, Deputy Browne, said": only the first segment is the portfolio; a portfolio
# such as "Housing, Local Government and Heritage" is matched on its first segment.
_PORTFOLIO_END_RE = re.compile(r"[,(]")


def _speaker_role_texts(speaker):
    roles = [_fold(r) for r in speaker_roles(speaker)]
    if not speaker.get("is_member"):
        roles += [_fold(speaker.get("display_name")), _fold(speaker.get("label"))]
    return roles


def _office_held(office, portfolio, speakers, min_words=None):
    """True if a speaker held `office` (and, when `min_words` is given and the roster counts
    words, said at least that many)."""
    office_f = _fold(office)
    for speaker in speakers:
        if min_words and speaker.get("word_count") is not None and speaker["word_count"] < min_words:
            continue
        for role in _speaker_role_texts(speaker):
            if office_f not in role:
                continue
            if portfolio and office_f.startswith("minister") and _fold(portfolio) not in role:
                continue
            return True
    return False


def run_office_claim_check(summary, roster):
    """Every "the Minister argued…" style claim needs a speaker who held that office.

    Returns:
      office_claim_check: "pass" | "fail" | "skip" (no roster)
      office_claims_unmatched: the claimed offices no speaker held on the debate date
    """
    speakers = (roster or {}).get("speakers") or []
    if not speakers:
        return {"office_claim_check": "skip", "office_claims_unmatched": []}
    unmatched = []
    for m in _OFFICE_CLAIM_RE.finditer(summary or ""):
        office = m.group(1)
        portfolio = None
        pm = _PORTFOLIO_RE.match(m.group("rest") or "")
        if pm and office.startswith("Minister"):
            portfolio = _PORTFOLIO_END_RE.split(pm.group("portfolio"))[0].strip(" ,") or None
        needs_substance = m.group("verb") in _ARGUMENT_VERBS
        if not _office_held(office, portfolio, speakers, MIN_ARGUMENT_WORDS if needs_substance else None):
            claim = f"the {office}" + (f" for {portfolio}" if portfolio else "")
            if claim not in unmatched:
                unmatched.append(claim)
    return {
        "office_claim_check": "fail" if unmatched else "pass",
        "office_claims_unmatched": unmatched,
    }


def _appears_in_transcript(name, folded_transcript):
    pattern = r"\b" + r"\s+".join(re.escape(part) for part in _fold(name).split()) + r"\b"
    return re.search(pattern, folded_transcript) is not None


def run_roster_name_check(summary, roster, reference=None, transcript=None):
    """Every person named in the summary must be a recorded speaker or be named in the transcript.

    A name matching no speaker is a hard failure unless `transcript` is given and the full name
    appears in it (for example an official thanked by a member who did not speak): that is a
    soft note, since the summary is faithful to the record.

    Returns:
      roster_name_check: "pass" | "fail" | "skip" (no roster stored for this debate)
      names_not_in_roster: names matching no speaker and absent from the transcript (hard failure)
      names_mentioned_not_speaking: names matching no speaker but present in the transcript (soft)
      ambiguous_surnames: bare surnames matching two or more speakers (soft)
      no_roster_recorded: True when there is no roster to check against
    """
    speakers = (roster or {}).get("speakers") or []
    if not speakers:
        return {
            "roster_name_check": "skip",
            "names_not_in_roster": [],
            "names_mentioned_not_speaking": [],
            "ambiguous_surnames": [],
            "no_roster_recorded": True,
        }
    index = _SpeakerIndex(speakers, reference)
    missing, mentioned, ambiguous = [], [], []
    folded_transcript = _fold(transcript) if transcript else None
    for name in sorted(_extract_roster_names(summary, reference)):
        status, _ = index.lookup(name)
        if status == "missing":
            if folded_transcript and len(name.split()) > 1 and _appears_in_transcript(name, folded_transcript):
                mentioned.append(name)
            else:
                missing.append(name)
        elif status == "ambiguous":
            ambiguous.append(name)
    return {
        "roster_name_check": "fail" if missing else "pass",
        "names_not_in_roster": missing,
        "names_mentioned_not_speaking": mentioned,
        "ambiguous_surnames": ambiguous,
        "no_roster_recorded": False,
    }


def _current_member_check_as_of(summary, reference, debate_date):
    """Each named member must have held a seat on `debate_date` (not merely today)."""
    hard, soft = [], []
    for name in sorted(_extract_roster_names(summary, reference)):
        matches = reference.find_by_name(name)
        single_word = len(name.split()) == 1
        if not matches:
            (soft if single_word else hard).append(name)
            continue
        if any(reference.memberships_on(m["member_code"], debate_date) for m in matches):
            continue
        # Known member(s), none in a seat on that date: hard unless a bare surname is ambiguous.
        (soft if single_word and len(matches) > 1 else hard).append(name)
    return {
        "current_member_check": "fail" if hard else "pass",
        "non_current_member_mentions": sorted(set(hard)),
        "non_current_member_mentions_soft": sorted(set(soft)),
    }


def run_current_member_check(summary, reference, debate_date=None):
    """
    Validate extracted summary names against the members reference.

    With a `debate_date` (YYYY-MM-DD) and a dated reference, a member counts if they held
    a seat on that date, so someone who left or joined mid-term is judged as of the
    debate, not as of today. Otherwise the names are checked against today's members.
    """
    if reference is None:
        return {"current_member_check": "skip", "non_current_member_mentions": []}
    if debate_date and getattr(reference, "members", None):
        return _current_member_check_as_of(summary, reference, debate_date)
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


def _run_roster_role_check(summary, roster, reference):
    """Role labels checked against the debate's speakers: a minister on the date is
    Government; anyone else is Government or Opposition only if the maintainer's CSV says so."""
    index = _SpeakerIndex(roster["speakers"], reference)
    warnings = []
    for name, stated in _extract_role_attributions(summary):
        words = name.split()
        while words and words[-1].lower() in _TRAILING_STOP:
            words.pop()
        name = " ".join(words)
        # The role patterns are case-insensitive and can capture "whips on votes" after "Government".
        if not name or not _looks_like_person_name(name):
            continue
        status, found = index.lookup(name)
        sides = {s.get("side") for s in found}
        if status == "match" and len(sides) == 1 and next(iter(sides)) in ("government", "opposition"):
            expected = next(iter(sides))
            if expected != stated:
                warnings.append((name, stated, expected))
        else:
            warnings.append((name, stated, "unverifiable"))
    hard = [w for w in warnings if w[2] in ("government", "opposition")]
    state = "fail" if hard else ("soft_fail" if warnings else "pass")
    return {"role_check": state, "role_check_warnings": [list(w) for w in warnings]}


def run_role_check(summary, reference, roster=None):
    """
    Check that opposition/government attributions in the summary are supported.

    With a roster, each labelled person is looked up among the debate's speakers (a
    minister on the debate date is Government; other labels come from the CSV).
    Without one, the labels are checked against reference.get_government_members() and
    get_opposition_members(); with neither roster nor CSV data the check skips.

    Returns a dict to merge into qc_flags:
      role_check: "pass" | "soft_fail" | "fail" | "skip"
      role_check_warnings: list of (name, stated_role, expected_role) or similar
    """
    if roster and roster.get("speakers"):
        return _run_roster_role_check(summary, roster, reference)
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


def run_summary_reference_sanity(summary, reference, expected_chamber=None, debate_date=None):
    """
    Lightweight sanity check usable at report time (without transcript):
    - role labels must align to reference
    - named people should have been members on the debate date (today's members if no date)
    """
    role = run_role_check(summary, reference)
    current = run_current_member_check(summary, reference, debate_date)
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
