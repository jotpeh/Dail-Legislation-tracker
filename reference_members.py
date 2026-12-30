"""
Reference data for current Oireachtas members and government/opposition roles.

Data source: Oireachtas API GET https://api.oireachtas.ie/v1/members
Government/opposition: Optional CSV override at data/government_opposition.csv
  Columns: name, role (government|opposition). Names are matched case-insensitively.

Cache: JSON file (default data/members_cache.json) stores current member names
and optional role overrides so the pipeline can run offline after refresh.
"""

import json
import logging
from datetime import datetime
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://api.oireachtas.ie/v1"
DEFAULT_CACHE_PATH = "data/members_cache.json"
DEFAULT_CSV_PATH = "data/government_opposition.csv"
CACHE_MAX_AGE_DAYS = 7
MIN_REASONABLE_MEMBER_COUNT = 50


class ReferenceMembers:
    """Holds current member names and government/opposition sets for verification."""

    def __init__(self, member_names=None, government=None, opposition=None):
        self._member_names = set(member_names or [])
        self._government = set(government or [])
        self._opposition = set(opposition or [])

    def get_current_member_names(self):
        """Return set of current member names (full name / showAs style)."""
        return set(self._member_names)

    def get_government_members(self):
        """Return set of names considered government (from CSV override or empty)."""
        return set(self._government)

    def get_opposition_members(self):
        """Return set of names considered opposition (from CSV override or empty)."""
        return set(self._opposition)


def _fetch_members_from_api(timeout=30):
    """Fetch all members from API and filter to current Dáil/Seanad membership.

    Returns a set of display names suitable for matching in summaries/transcripts.
    """
    session = requests.Session()
    today = datetime.now().strftime("%Y-%m-%d")
    all_names = set()
    skip = 0
    limit = 50
    safety = 5000

    while skip < safety:
        try:
            r = session.get(f"{BASE_URL}/members", params={"limit": limit, "skip": skip}, timeout=timeout)
            r.raise_for_status()
            data = r.json()
            results = data.get("results") or []
            page_added = 0
            if not results:
                break
            for item in results:
                mem = item.get("member") or {}
                memberships = mem.get("memberships") or []
                for m in memberships:
                    mship = m.get("membership") or {}
                    dr = mship.get("dateRange") or {}
                    end = (dr.get("end") or "").strip()
                    # Current: no end date or end >= today
                    if not end or end >= today:
                        # Prefer the Oireachtas "showAs" display name where available,
                        # falling back to fullName so our reference set includes
                        # both formal and commonly-used variants.
                        name = mem.get("showAs") or mem.get("fullName") or ""
                        if name:
                            before = len(all_names)
                            all_names.add(name)
                            if len(all_names) > before:
                                page_added += 1
                        # Also add "FirstName LastName" style for matching
                        first = (mem.get("firstName") or "").strip()
                        last = (mem.get("lastName") or "").strip()
                        if first and last:
                            before = len(all_names)
                            all_names.add(f"{first} {last}")
                            if len(all_names) > before:
                                page_added += 1
            if len(results) < limit:
                break
            skip += limit
        except Exception as e:
            logger.warning("Members API request failed: %s", e)
            break
    return all_names


def _load_csv_override(csv_path):
    """Load government/opposition from CSV. Returns (government_set, opposition_set).

    The CSV is expected to have at least the following columns:
      - name: display name of the member (case-insensitive match)
      - role: 'government' or 'opposition'
      - house (optional): e.g. 'Dáil' or 'Seanad'
      - party (optional)
    """
    gov = set()
    opp = set()
    path = Path(csv_path)
    if not path.exists():
        return gov, opp
    try:
        import csv as csv_module
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv_module.DictReader(f)
            for row in reader:
                name = (row.get("name") or "").strip()
                role = (row.get("role") or "").strip().lower()
                if not name:
                    continue
                if role == "government":
                    gov.add(name)
                elif role == "opposition":
                    opp.add(name)
    except Exception as e:
        logger.warning("Failed to load government/opposition CSV %s: %s", csv_path, e)
    return gov, opp


def load_or_refresh(cache_path=None, csv_path=None, force_refresh=False):
    """
    Load reference from cache, or refresh from API and optional CSV override.

    cache_path: JSON cache file (default data/members_cache.json)
    csv_path: CSV for government/opposition (default data/government_opposition.csv)
    force_refresh: if True, always fetch from API and overwrite cache.

    Returns ReferenceMembers instance. If API fails and no cache exists, returns
    empty ReferenceMembers (get_government_members/get_opposition_members may still
    be populated from CSV).
    """
    cache_path = cache_path or DEFAULT_CACHE_PATH
    csv_path = csv_path or DEFAULT_CSV_PATH
    path = Path(cache_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    gov, opp = _load_csv_override(csv_path)
    member_names = set()

    if not force_refresh and path.exists():
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            member_names = set(data.get("member_names") or [])
            # CSV overrides cache for roles; cache may also store roles in future
            if not gov and not opp:
                gov = set(data.get("government") or [])
                opp = set(data.get("opposition") or [])
        except Exception as e:
            logger.warning("Failed to load members cache %s: %s", cache_path, e)

    force_due_to_small_cache = (not force_refresh and member_names and len(member_names) < MIN_REASONABLE_MEMBER_COUNT)

    if force_refresh or not member_names or force_due_to_small_cache:
        try:
            member_names = _fetch_members_from_api()
            with open(path, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "member_names": list(member_names),
                        "government": list(gov),
                        "opposition": list(opp),
                        "updated": datetime.now().isoformat(),
                    },
                    f,
                    indent=2,
                )
        except Exception as e:
            logger.warning("Failed to refresh members from API: %s", e)
            if not member_names:
                member_names = set()
        # Reload CSV in case we only had cache before
        if not gov and not opp:
            gov, opp = _load_csv_override(csv_path)

    return ReferenceMembers(
        member_names=member_names,
        government=gov,
        opposition=opp,
    )


def refresh(cache_path=None, csv_path=None):
    """Force refresh from API and save cache. Returns ReferenceMembers."""
    return load_or_refresh(cache_path=cache_path, csv_path=csv_path, force_refresh=True)


def _validate_csv_against_api(cache_path=None, csv_path=None):
    """
    Helper for manual QC: validate government_opposition.csv against the current
    members list from the API/cache.

    Prints a short report listing:
      - CSV rows whose names are not found in the current-member reference set.
      - Current members who are missing from the CSV entirely.
    """
    cache_path = cache_path or DEFAULT_CACHE_PATH
    csv_path = csv_path or DEFAULT_CSV_PATH
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    ref = load_or_refresh(cache_path=cache_path, csv_path=csv_path, force_refresh=False)
    current = {n.lower() for n in ref.get_current_member_names()}

    gov, opp = _load_csv_override(csv_path)
    csv_names = {n.lower() for n in gov.union(opp)}

    missing_in_api = sorted(n for n in csv_names if n not in current)
    missing_in_csv = sorted(n for n in current if n not in csv_names)

    logger.info("CSV validation against member reference:")
    logger.info("  Current members in reference: %d", len(current))
    logger.info("  Names in CSV (gov+opp): %d", len(csv_names))

    if missing_in_api:
        logger.info("⚠️  %d CSV names not found in current members:", len(missing_in_api))
        for name in missing_in_api:
            logger.info("  - %s", name)
    else:
        logger.info("✅ All CSV names correspond to current members.")

    if missing_in_csv:
        logger.info("ℹ️ %d current members missing from CSV (no role mapping):", len(missing_in_csv))
        for name in missing_in_csv[:50]:
            logger.info("  - %s", name)
        if len(missing_in_csv) > 50:
            logger.info("  ... and %d more", len(missing_in_csv) - 50)
    else:
        logger.info("✅ Every current member has a role entry in the CSV.")


def main():
    """CLI for reference members and government/opposition role data.

    Usage:
      python -m reference_members           # load from cache or API and print counts
      python -m reference_members refresh   # force refresh cache from API
      python -m reference_members validate-csv  # compare CSV roles to current members
    """
    import sys
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    cmd = sys.argv[1].strip().lower() if len(sys.argv) > 1 else ""
    if cmd == "refresh":
        ref = load_or_refresh(force_refresh=True)
    else:
        ref = load_or_refresh(force_refresh=False)

    logger.info(
        "Members: %d names, government: %d, opposition: %d",
        len(ref.get_current_member_names()),
        len(ref.get_government_members()),
        len(ref.get_opposition_members()),
    )

    if cmd in {"validate-csv", "validate", "check-csv"}:
        _validate_csv_against_api()


if __name__ == "__main__":
    main()
