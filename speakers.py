"""
Who spoke in a debate, taken from the official record and the member reference.

The debate XML names each speaker (`by`), the capacity they spoke in (`as`) and the
label shown for the speech (`<from>`). Member speakers are resolved through the XML's
own TLCPerson table; everyone else (witnesses, officials, acting chairs) keeps the
record's label verbatim and is never given a member's name, party or office.

Roster shape and prompt block: specs/002-accurate-speaker-identity/contracts/speaker-roster.md
"""

import logging
import re

from reference_members import house_for_chamber, name_keys

logger = logging.getLogger(__name__)

MAX_PROMPT_SPEAKERS = 40
# Non-member labels that name no one ("A Deputy", "Deputies", "Interruptions").
_GENERIC_LABEL = re.compile(
    r"^(?:an?|some|several|many|other|all)?\s*(?:deputy|deputies|senators?|members?|voices?|colleagues?|interruptions?)\b\.?$",
    re.IGNORECASE,
)
_MEMBER_HREF_MARKER = "/member/id/"

PROMPT_HEADER = "Participants in this debate (the only people you may name):"
PROMPT_RULES = (
    "Name only the people listed above, spelled exactly as listed. Credit an argument to an office "
    "(for example \"the Minister\") only when a person listed above holds that office. If you are "
    "unsure who said something, write \"a speaker\" instead of guessing."
)


def member_code_from_href(href):
    """The member code at the end of a TLCPerson href, or None."""
    text = href or ""
    if _MEMBER_HREF_MARKER not in text:
        return None
    return text.split(_MEMBER_HREF_MARKER, 1)[1].strip() or None


def clean_label(text):
    return " ".join((text or "").split())


def clean_capacity(as_attr):
    """`#Minister_for_Housing,_Local_Government` -> `Minister for Housing, Local Government`."""
    return clean_label((as_attr or "").lstrip("#").replace("_", " "))


def speech_identity(speech, people):
    """Identity of one speech's speaker.

    speech: {"by": "#EoinOBroin" or "#" or "", "as": "#Role_Name" or "", "from": "label"}
    people: {eId: {"member_code": str|None, "show_as": str}} from the record's TLCPerson table.
    """
    record_id = (speech.get("by") or "").lstrip("#").strip()
    label = clean_label(speech.get("from"))
    capacity = clean_capacity(speech.get("as"))
    person = people.get(record_id) if record_id else None
    if person and person.get("member_code"):
        display = clean_label(person.get("show_as")) or label
        return {
            "record_id": record_id,
            "label": label,
            "display_name": display,
            "is_member": True,
            "member_code": person["member_code"],
            "capacity": capacity,
        }
    if record_id:
        logger.warning("Speaker id %r is not in the record's member table; using its label %r.", record_id, label)
    return {
        "record_id": record_id,
        "label": label,
        "display_name": label or "Unknown speaker",
        "is_member": False,
        "member_code": None,
        "capacity": capacity,
    }


def speech_label(identity):
    """Label that prefixes a speech in the transcript shown to the model."""
    name = identity["display_name"]
    if identity["is_member"] and identity["capacity"]:
        return f"{name} ({identity['capacity']})"
    return name


def collect_speakers(identities):
    """Aggregate per-speech identities into one entry per speaker, most active first."""
    by_key = {}
    for ident in identities:
        if not ident["is_member"] and (not ident["label"] or _GENERIC_LABEL.match(ident["label"])):
            continue  # no identity, or a label that names no one: nothing to name
        key = ident["member_code"] if ident["is_member"] else ("label", ident["display_name"])
        entry = by_key.get(key)
        if entry is None:
            entry = by_key[key] = {
                "record_id": ident["record_id"],
                "label": ident["label"],
                "display_name": ident["display_name"],
                "is_member": ident["is_member"],
                "member_code": ident["member_code"],
                "capacities": [],
                "speech_count": 0,
                "word_count": 0,
            }
        entry["speech_count"] += 1
        entry["word_count"] += ident.get("words", 0)
        if ident["capacity"] and ident["capacity"] not in entry["capacities"]:
            entry["capacities"].append(ident["capacity"])
    return sorted(by_key.values(), key=lambda s: -s["speech_count"])


def _side_on_date(reference, code, offices):
    """'government' for a minister on the date, else the maintainer CSV's label, else None.

    Party membership alone never makes someone Government or Opposition.
    """
    if any(o["kind"] in ("minister", "minister_of_state") for o in offices):
        return "government"
    keys = reference.alias_keys(code)
    for label, names in (
        ("government", reference.get_government_members()),
        ("opposition", reference.get_opposition_members()),
    ):
        if any(name_keys(n) & keys for n in names):
            return label
    return None


def build_roster(raw_speakers, reference, debate_date, chamber):
    """Add party, constituency/panel and offices on `debate_date` to each speaker.

    Non-members get no party, constituency or offices. A member missing from the
    reference keeps the name the record gives them and is marked `in_reference: False`.
    """
    house = house_for_chamber(chamber)
    speakers = []
    for raw in raw_speakers:
        speaker = dict(raw)
        speaker.update(
            {"house": None, "party": None, "represents": None, "offices_on_date": [], "side": None, "in_reference": False}
        )
        code = raw.get("member_code")
        if raw.get("is_member") and code and reference is not None:
            if reference.find_by_code(code) is None:
                logger.warning("Member %s is in the record but not in the member reference.", code)
            else:
                speaker["in_reference"] = True
                info = reference.member_as_of(code, debate_date, house) or reference.member_as_of(code, debate_date)
                if info:
                    speaker["house"] = info["membership"]["house"]
                    speaker["party"] = info["party"]
                    speaker["represents"] = info["represents"]
                    seen_offices = []
                    for o in info["offices"]:
                        office = {"name": o["name"], "kind": o["kind"]}
                        if office not in seen_offices:  # the API can list an office twice for overlapping dates
                            seen_offices.append(office)
                    speaker["offices_on_date"] = seen_offices
                    speaker["side"] = _side_on_date(reference, code, speaker["offices_on_date"])
        speakers.append(speaker)
    return {"debate_date": debate_date, "chamber": chamber, "speakers": speakers}


def speaker_roles(speaker):
    """Office names on the debate date plus any capacity spoken in, without repeats."""
    roles = [o["name"] for o in speaker.get("offices_on_date") or []]
    for capacity in speaker.get("capacities") or []:
        if capacity not in roles:
            roles.append(capacity)
    return roles


def _prompt_line(speaker):
    name = speaker["display_name"]
    if not speaker.get("is_member"):
        return f"- {name} (not a member of the Oireachtas)"
    title = {"dail": "TD", "seanad": "Senator"}.get(speaker.get("house"), "member of the Oireachtas")
    parts = [name, title]
    if speaker.get("party"):
        parts.append(speaker["party"])
    if speaker.get("represents"):
        parts.append(speaker["represents"])
    parts.extend(speaker_roles(speaker))
    if speaker.get("side"):
        parts.append(speaker["side"].capitalize())
    return "- " + ", ".join(parts)


def roster_prompt_block(roster, cap=MAX_PROMPT_SPEAKERS):
    """The participants block for the model prompt; empty when there is no roster."""
    speakers = (roster or {}).get("speakers") or []
    if not speakers:
        return ""
    lines = [_prompt_line(s) for s in speakers[:cap]]
    if len(speakers) > cap:
        lines.append(f"- …and {len(speakers) - cap} others (do not name them; write \"a speaker\")")
    return "\n".join([PROMPT_HEADER, *lines, "", PROMPT_RULES])
