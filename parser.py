import json
import os
import sys
import xml.etree.ElementTree as ET
from collections import namedtuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from speakers import (
    collect_speakers,
    member_code_from_href,
    speech_identity,
    speech_label,
)

# Timeout for XML fetches (seconds); avoids indefinite hang on stalled endpoints.
XML_FETCH_TIMEOUT = 10

# One debate section: the transcript shown to the model and its speakers (before
# party and office details are added from the member reference).
SectionRecord = namedtuple("SectionRecord", ["transcript", "speakers"])


class OireachtasParser:
    def __init__(self, raw_data_dir="raw_data"):
        self.raw_data_dir = raw_data_dir
        # Ensure cache directory exists so XML writes do not fail.
        try:
            os.makedirs(self.raw_data_dir, exist_ok=True)
        except Exception:
            # Directory creation failure will be surfaced later via fetch errors,
            # but should not crash import-time initialisation.
            pass
        # The Oireachtas XML uses specific namespaces
        self.namespaces = {
            'ns': 'http://docs.oasis-open.org/legaldocml/ns/akn/3.0/CSD13',
            'xsi': 'http://www.w3.org/2001/XMLSchema-instance'
        }
        # Shared session with retries/backoff so fetches don't hang and transient failures are retried.
        self._session = self._make_session()

    def _make_session(self):
        session = requests.Session()
        retries = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=(502, 503, 504),
        )
        session.mount("https://", HTTPAdapter(max_retries=retries))
        session.mount("http://", HTTPAdapter(max_retries=retries))
        return session

    def load_json_record(self, date_str):
        """Loads the metadata JSON we fetched in Module A."""
        filepath = f"{self.raw_data_dir}/dail_debates_{date_str}.json"
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"No data found for {date_str}. Run ingestor first.")
        
        with open(filepath, 'r', encoding='utf-8') as f:
            return json.load(f)

    def fetch_and_cache_xml(self, uri):
        """Fetches XML transcript and saves it locally."""
        # Use a safe filename derived from the full URI to avoid collisions
        # e.g. /akn/ie/debateRecord/seanad/2026-03-05/debate/mul@/main.xml -> seanad_2026-03-05_debate_mul_main.xml
        safe_name = uri.replace("https://", "").replace("http://", "").replace("/", "_").replace("@", "")
        if not safe_name.endswith('.xml'):
            safe_name += ".xml"
            
        local_path = os.path.join(self.raw_data_dir, safe_name)

        if os.path.exists(local_path):
            with open(local_path, 'rb') as f:
                content = f.read()
            return content
        
        full_url = uri if uri.startswith('http') else f"https://data.oireachtas.ie{uri}"

        print(f"Fetching XML transcript: {full_url}")
        try:
            response = self._session.get(full_url, timeout=XML_FETCH_TIMEOUT)
        except requests.exceptions.RequestException as e:
            print(f"Failed to download XML: {e}")
            return None

        if response.status_code == 200:
            with open(local_path, 'wb') as f:
                f.write(response.content)
            return response.content
        else:
            print(f"Failed to download XML: {response.status_code}")
            return None

    def parse_debate_sections(self, xml_content):
        """Extracts a SectionRecord (transcript, speakers) per debate section ID."""
        if not xml_content:
            return {}

        try:
            root = ET.fromstring(xml_content)
        except ET.ParseError:
            return {}
            
        sections_map = {}

        def is_tag(elem, local_name):
            tag = elem.tag or ""
            return tag.endswith(f"}}{local_name}") or tag == local_name

        # The record's own table of people: eId -> member code and display name.
        people = {}
        for elem in root.iter():
            if is_tag(elem, "TLCPerson") and elem.get("eId"):
                people[elem.get("eId")] = {
                    "member_code": member_code_from_href(elem.get("href")),
                    "show_as": elem.get("showAs") or "",
                }

        # Find all debate sections
        for section in root.iter():
            if is_tag(section, "debateSection"):
                # Get ID - try 'eId' (Akoma Ntoso standard) or 'id'
                sec_id = section.get('eId') or section.get('id')
                
                # Handle namespaced attributes if necessary
                if not sec_id:
                    for k, v in section.attrib.items():
                        if k.endswith("}eId") or k.endswith("}id"):
                            sec_id = v
                            break
                
                if not sec_id:
                    continue

                # Extract speeches within this section
                speeches = []
                identities = []
                for elem in section.iter():
                    if is_tag(elem, "speech"):
                        from_text = ""
                        for child in elem:
                            if is_tag(child, "from"):
                                from_text = "".join(child.itertext())
                                break
                        identity = speech_identity(
                            {"by": elem.get("by"), "as": elem.get("as"), "from": from_text}, people
                        )

                        paragraphs = []
                        for p in elem.iter():
                            if is_tag(p, "p"):
                                text = "".join(p.itertext()).strip()
                                if text:
                                    paragraphs.append(text)

                        text = "\n".join(paragraphs)
                        if text:
                            speeches.append(f"{speech_label(identity)}: {text}")
                            identities.append(dict(identity, words=len(text.split())))

                full_text = "\n\n".join(speeches)
                if full_text:
                    sections_map[sec_id] = SectionRecord(full_text, collect_speakers(identities))
                    
        return sections_map

    def parse_debate_xml(self, xml_content):
        """Extracts clean text from the Akoma Ntoso XML."""
        if not xml_content:
            return []

        # xml_content may be bytes or str; ElementTree handles both.
        root = ET.fromstring(xml_content)
        results = []

        # Be robust to namespace changes by matching on local tag names.
        def is_tag(elem, local_name):
            tag = elem.tag or ""
            return tag.endswith(f"}}{local_name}") or tag == local_name

        speeches = [elem for elem in root.iter() if is_tag(elem, "speech")]

        for speech in speeches:
            by_attrib = speech.get('by')
            speaker_name = by_attrib.replace('#', '') if by_attrib else "Unknown"

            paragraphs = []
            for p in speech.iter():
                if is_tag(p, "p"):
                    text = "".join(p.itertext()).strip()
                    if text:
                        paragraphs.append(text)

            text_content = "\n".join(paragraphs)

            if text_content.strip():
                results.append({
                    'speaker': speaker_name,
                    'text': text_content
                })

        return results

    def run(self, date_str):
        data = self.load_json_record(date_str)
        results = data.get('results', [])
        
        daily_summary = []
        print(f"Parsing {len(results)} debate sections...")

        for result in results:
            # Depending on API version, contextDate or date might be used
            topic_name = result.get('contextDate', date_str) 
            
            # Try to find a human-readable title if possible, else fallback
            if 'debateRecord' in result and 'title' in result['debateRecord']:
                 topic_name = result['debateRecord']['title']

            uri = result['debateRecord']['formats']['xml']['uri']
            
            if uri:
                xml_content = self.fetch_and_cache_xml(uri)
                speeches = self.parse_debate_xml(xml_content)
                
                daily_summary.append({
                    'topic': topic_name,
                    'speeches': speeches
                })
        
        return daily_summary

# --- MAIN EXECUTION BLOCK ---
if __name__ == "__main__":
    parser = OireachtasParser()
    target_date = None
    
    # 1. Check if date provided via command line
    if len(sys.argv) > 1:
        target_date = sys.argv[1]
    else:
        # 2. Auto-detect latest file
        try:
            if not os.path.exists("raw_data"):
                print("Error: 'raw_data' folder not found.")
                sys.exit(1)
                
            files = [f for f in os.listdir("raw_data") if f.startswith("dail_debates_")]
            files.sort(reverse=True)
            
            if files:
                target_date = files[0].replace("dail_debates_", "").replace(".json", "")
                print(f"Auto-detected latest file: {target_date}")
            else:
                print("No data files found. Run ingestor.py first.")
                sys.exit(1)
        except Exception as e:
            print(f"Error detecting file: {e}")
            sys.exit(1)

    # 3. Run Parser
    if target_date:
        try:
            parsed_data = parser.run(target_date)
            
            # Save to JSON
            output_filename = f"parsed_debates_{target_date}.json"
            with open(output_filename, 'w', encoding='utf-8') as f:
                json.dump(parsed_data, f, indent=4, ensure_ascii=False)
                
            print(f"\nSUCCESS: Parsed {len(parsed_data)} sections.")
            print(f"Saved structured data to: {output_filename}")
            
        except Exception as e:
            print(f"Error during parsing: {e}")
