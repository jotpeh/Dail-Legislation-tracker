import logging
import re
import json
from collections import defaultdict

from chamber import infer_chamber
from parser import OireachtasParser

# Minimum length for a word to count as a title token (filters single-letter noise).
_MIN_TITLE_TOKEN_LEN = 2

logger = logging.getLogger(__name__)

class LegislativeBrain:
    def __init__(self, db_manager):
        self.db = db_manager
        self.dumped_unknown = 0
        # Reuse a single XML parser instance for all debate transcripts.
        self._parser = OireachtasParser()

    def find_relevant_content(self, harvester):
        """Identifies primary agenda debates using an aggressive deep-search."""
        active_bills = self.db.get_all_active_bills()
        logger.debug(f"Brain cross-referencing {len(active_bills)} bills.")
        # Precompute normalized titles once per run
        for b in active_bills:
            b["_norm_title"] = self._normalize_title(b.get("title"))

        # Token-to-bill index: for fallback path, only consider bills whose title tokens appear in section/transcript.
        token_to_bill_index = defaultdict(list)
        for i, b in enumerate(active_bills):
            norm = b.get("_norm_title") or ""
            for token in self._tokens_from_normalized_text(norm):
                token_to_bill_index[token].append(i)

        # Batch fetch debates once (30-day window)
        debates = harvester.get_recent_debates()
        pending_summaries = []
        bill_by_uri = {self._normalize_uri(b['uri']): b for b in active_bills if b.get('uri')}
        seen = set()

        for item in debates:
            # item is a debateRecord (day/sitting)
            debate_uri = item.get("uri")
            debate_date = item.get("date") or (item.get("context") or {}).get("date")
            
            # 1. Get XML sections map (if available)
            xml_sections_map = self._extract_transcript_sections(item)
            
            # 2. Get list of sections from JSON
            json_sections = item.get('debateSections', []) or item.get('showDebateSections', [])
            
            # Fallback: if no sections, treat the whole item as one section
            if not json_sections:
                json_sections = [{'debateSection': item}]
            
            for section in json_sections:
                sec_data = section.get('debateSection') or section
                
                # Metadata
                sec_id = sec_data.get('debateSectionId')
                section_name = (
                    sec_data.get('showAs') or 
                    sec_data.get('title') or 
                    sec_data.get('sectionName') or 
                    sec_data.get('heading')
                )
                
                if not section_name:
                    continue

                # Bill refs extraction
                bill_refs = []
                # Check direct bill object
                if sec_data.get('bill'):
                    b = sec_data['bill']
                    ref = b.get('billRef') or b.get('billUri') or b.get('uri')
                    if ref: bill_refs.append(ref)
                # Check bills list
                for b in sec_data.get('bills', []) or []:
                     ref = b.get('billRef') or b.get('billUri') or b.get('uri')
                     if ref: bill_refs.append(ref)
                
                # Transcript extraction
                transcript = ""
                speakers = []
                source = "json_fallback"
                
                if sec_id and sec_id in xml_sections_map:
                    record = xml_sections_map[sec_id]
                    transcript = record.transcript
                    speakers = record.speakers
                    source = "xml_section"
                else:
                    # Fallback: extract from JSON section object
                    transcript = self._extract_full_text(sec_data)
                    source = "json_section_fallback"
                
                # Chamber inference
                # Use section URI if available, else debate URI
                sec_uri = sec_data.get('uri') or debate_uri
                chamber = infer_chamber(text=f"{section_name or ''} {transcript or ''}", uri=sec_uri)

                # Matching Logic
                matched = False
                section_key = self._normalize_text(section_name)
                # Use sec_id or section_key for uniqueness within the day
                base_key = f"{debate_date}-{sec_id or section_key}"

                # Prefer explicit bill references
                if bill_refs:
                    for ref in set(self._normalize_uri(r) for r in bill_refs if r):
                        bill = bill_by_uri.get(ref)
                        if not bill:
                            continue
                        if self._is_primary_agenda(bill, section_name, bill_refs, transcript):
                            debate_id = f"{base_key}-{bill['bill_id']}"
                            key = (debate_id, bill['bill_id'])
                            if key not in seen:
                                seen.add(key)
                                logger.info(f"🎯 Match Found: '{bill['title']}' in '{section_name}'")
                                pending_summaries.append({
                                    'bill_id': bill['bill_id'],
                                    'title': bill['title'],
                                    'debate_id': debate_id,
                                    'date': debate_date,
                                    'chamber': chamber,
                                    'transcript': transcript,
                                    'speakers': speakers,
                                })
                            matched = True

                # Fallback: title-based match if no explicit refs (only check bills whose title tokens appear in section/lead).
                if not matched:
                    normalized_section = self._normalize_text(section_name)
                    normalized_lead = self._normalize_text(transcript[:2000])
                    combined = f"{normalized_section} {normalized_lead}"
                    section_tokens = self._tokens_from_normalized_text(combined)
                    candidate_idxs = set()
                    for token in section_tokens:
                        candidate_idxs.update(token_to_bill_index.get(token, ()))
                    for i in candidate_idxs:
                        bill = active_bills[i]
                        if self._is_primary_agenda(bill, section_name, bill_refs, transcript):
                            debate_id = f"{base_key}-{bill['bill_id']}"
                            key = (debate_id, bill['bill_id'])
                            if key not in seen:
                                seen.add(key)
                                logger.info(f"🎯 Match Found: '{bill['title']}' in '{section_name}'")
                                pending_summaries.append({
                                    'bill_id': bill['bill_id'],
                                    'title': bill['title'],
                                    'debate_id': debate_id,
                                    'date': debate_date,
                                    'chamber': chamber,
                                    'transcript': transcript,
                                    'speakers': speakers,
                                })

        return pending_summaries

    def _extract_transcript_sections(self, item):
        """
        Fetches XML and parses it into a map of section_id -> SectionRecord (transcript, speakers).
        Returns empty dict if XML unavailable or fetch fails.
        """
        xml_uri = (item.get("formats") or {}).get("xml", {}).get("uri")
        if not xml_uri:
            return {}
            
        try:
            xml_content = self._parser.fetch_and_cache_xml(xml_uri)
            return self._parser.parse_debate_sections(xml_content)
        except Exception as e:
            logger.debug("XML section extraction failed for %s: %s", xml_uri, e)
            return {}

    def _extract_transcript_for_debate(self, item):
        # Deprecated: kept for compatibility if needed, but find_relevant_content uses _extract_transcript_sections now
        pass

    def _extract_metadata_robustly(self, item):
        """Aggressive search for the debate title + bill links in nested 2026 JSON."""
        # Priority list of keys for the title
        section_name = (
            item.get('debateSection', {}).get('sectionName') or
            item.get('context', {}).get('heading') or
            item.get('sectionName') or
            item.get('title')
        )

        # Prep bill refs accumulator
        bill_refs = []

        # If the record is a list of segments, check them
        sections = item.get('debateSections', []) or item.get('showDebateSections', [])
        for sec in sections:
            block = sec.get('debateSection') if isinstance(sec, dict) else None
            block = block or sec
            if not section_name:
                section_name = (
                    block.get('sectionName') or
                    block.get('showAs') or
                    block.get('heading') or
                    block.get('title')
                )
            # Bill info can live inside each section
            bill_obj = block.get('bill') if isinstance(block, dict) else None
            if bill_obj and isinstance(bill_obj, dict):
                ref = bill_obj.get('billRef') or bill_obj.get('billUri') or bill_obj.get('uri')
                if ref:
                    bill_refs.append(ref)

        # Extract linked bills if present (API commonly provides a 'bills' list)
        for b in item.get('bills', []) or []:
            if isinstance(b, dict):
                ref = b.get('billRef') or b.get('billUri') or b.get('uri')
                if ref:
                    bill_refs.append(ref)

        # Deep fallback: crawl nested JSON for section name and bill refs
        section_candidates = []
        if not section_name or not bill_refs:
            self._find_section_candidates(item, section_candidates)
            if not section_name and section_candidates:
                section_name = self._pick_best_section_name(section_candidates)

            if not bill_refs:
                self._find_bill_refs(item, bill_refs)

        if not section_name:
            section_name = "Unknown Topic"

        if section_name == "Unknown Topic" or not bill_refs:
            self._maybe_dump_unknown(item, section_name, section_candidates, bill_refs)

        return section_name, bill_refs

    def _is_primary_agenda(self, bill, section_name, bill_refs, transcript):
        """Standardizes matching using a 3-layer safety net."""
        # Layer 1: Direct API Link
        if bill['uri'] and bill_refs:
            target = self._normalize_uri(bill['uri'])
            for ref in bill_refs:
                if target == self._normalize_uri(ref):
                    return True
        
        # Layer 2: Fuzzy Title in Section Heading
        clean_title = bill.get("_norm_title") or self._normalize_title(bill['title'])
        if clean_title and clean_title in self._normalize_text(section_name):
            return True
            
        # Layer 3: Contextual Lead-Text Match (Crucial for 2026 'Unknown Topic' issues)
        # If the bill name appears in the first 2000 characters, it's the main topic.
        lead = self._normalize_text(transcript[:2000])
        if clean_title and clean_title in lead:
            return True

        return False

    def _normalize_text(self, text):
        if not text:
            return ""
        # Lowercase and remove punctuation for stable substring matching
        cleaned = re.sub(r"[^a-z0-9\s]", " ", text.lower())
        return re.sub(r"\s+", " ", cleaned).strip()

    def _normalize_title(self, title):
        if not title:
            return ""
        cleaned = self._normalize_text(title)
        # Soften common boilerplate without fully deleting signal words
        cleaned = cleaned.replace(" the ", " ")
        cleaned = cleaned.replace(" bill ", " ")
        cleaned = cleaned.replace(" 2026 ", " ")
        return re.sub(r"\s+", " ", cleaned).strip()

    def _tokens_from_normalized_text(self, normalized_text):
        """Return tokens (words of length >= _MIN_TITLE_TOKEN_LEN) from already-normalized text. Used for bill titles and section/lead text."""
        if not normalized_text:
            return []
        return [w for w in normalized_text.split() if len(w) >= _MIN_TITLE_TOKEN_LEN]

    def _normalize_uri(self, uri):
        if not uri:
            return ""
        # Strip scheme/host and normalize slashes
        uri = re.sub(r"^https?://[^/]+", "", uri)
        uri = uri.strip()
        if uri.startswith("/"):
            uri = uri[1:]
        return uri

    def _find_section_candidates(self, obj, out):
        if isinstance(obj, dict):
            for k, v in obj.items():
                if isinstance(v, str):
                    if k in ("sectionName", "heading", "title", "topic", "showAs") and len(v.strip()) > 3:
                        out.append(v.strip())
                else:
                    self._find_section_candidates(v, out)
        elif isinstance(obj, list):
            for v in obj:
                self._find_section_candidates(v, out)

    def _find_bill_refs(self, obj, out):
        if isinstance(obj, dict):
            for k, v in obj.items():
                if isinstance(v, str):
                    if k in ("billRef", "billUri", "billURI", "uri") or "bill" in k.lower():
                        if "/bill/" in v:
                            out.append(v)
                else:
                    self._find_bill_refs(v, out)
        elif isinstance(obj, list):
            for v in obj:
                self._find_bill_refs(v, out)

    def _pick_best_section_name(self, candidates):
        # Prefer longer, descriptive headings
        return sorted(candidates, key=lambda s: (len(s.split()), len(s)), reverse=True)[0]

    def _maybe_dump_unknown(self, item, section_name, section_candidates, bill_refs):
        """Persist a few unknown-topic records for offline inspection."""
        if not logger.isEnabledFor(logging.DEBUG):
            return
        if self.dumped_unknown >= 5:
            return
        payload = {
            "section_name": section_name,
            "section_candidates": section_candidates[:5],
            "bill_refs": bill_refs[:5],
            "record": item,
        }
        try:
            with open("unknown_debates.jsonl", "a", encoding="utf-8") as f:
                json.dump(payload, f)
                f.write("\n")
            self.dumped_unknown += 1
        except Exception as e:
            logger.debug(f"DEBUG: Failed to dump unknown debate: {e}")

    def _extract_full_text(self, item):
        """Extracts actual speech while filtering out metadata URLs and tags."""
        text_blocks = []
    
        def find_text_recursively(obj):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    if isinstance(value, str):
                        # FILTER: Ignore URLs and very short procedural strings
                        if value.startswith('http') or len(value) < 30:
                            continue
                    
                        # CLEAN: Remove HTML/XML tags
                        clean_text = re.sub('<[^<]+?>', '', value).strip()
                        if clean_text:
                            text_blocks.append(clean_text)
                    else:
                        find_text_recursively(value)
            elif isinstance(obj, list):
                for element in obj:
                    find_text_recursively(element)

        find_text_recursively(item)
        return " ".join(text_blocks)
