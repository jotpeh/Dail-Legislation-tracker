import os
import logging
import json
import ollama

from chamber import infer_chamber
from speakers import roster_prompt_block
from verification import looks_conversational

logger = logging.getLogger(__name__)


class JunkSummaryError(Exception):
    """The model repeatedly returned conversational text instead of a summary."""


DEFAULT_ESCALATION_MODEL = "gemma3:12b"


def escalation_editor(primary):
    """A second editor on a larger model, for summaries the primary model cannot get right.

    The model comes from OIREACHTAS_ESCALATION_MODEL (default gemma3:12b); an empty value, or
    the same model as `primary`, disables escalation (returns None).
    """
    model = os.environ.get("OIREACHTAS_ESCALATION_MODEL", DEFAULT_ESCALATION_MODEL).strip()
    if not model or model == primary.model:
        return None
    return LocalLegislativeEditor(model_name=model)


class LocalLegislativeEditor:
    FINAL_ATTEMPTS = 3
    # Chunk notes are intermediate: keep them short (decode dominates run time) and retry
    # once if the model chats instead of writing notes.
    CHUNK_ATTEMPTS = 2
    CHUNK_WORDS = 120
    CHUNK_MAX_TOKENS = 400
    # Max prompt text per model call (~5k tokens, leaving room in the 8k context)
    MAX_CHARS = 20000

    def __init__(self, model_name=None):
        # Allow override via env; default to the requested local model tag
        self.model = model_name or os.environ.get("OIREACHTAS_MODEL", "gemma3:latest")
        # Chunk notes of the debate being summarised, reused when it is re-summarised with corrections.
        self._notes_cache = {}

    def summarize_debate(self, bill_title, transcript_text, chamber=None, stage=None, roster=None, corrections=None):
        """Generates a narrative using a local model.

        roster: the debate's speaker roster (see speakers.build_roster). The model is told
        it may name only those people.
        corrections: text describing errors in a previous draft of the same debate (see
        summary_identity.correction_note). The chunk notes from that draft are reused, so
        only the final pass is repeated.
        """
        if not corrections:
            self._notes_cache = {}
        # Prefer explicit chamber if provided; otherwise infer from transcript text.
        chamber = chamber or infer_chamber(text=transcript_text)
        participants = roster_prompt_block(roster)
        participants_text = f"\n\n{participants}" if participants else ""
        if participants:
            label_rule = (
                "Use \"Opposition\"/\"Government\" labels only when BOTH are true: "
                "(1) the label is explicit in the transcript, and "
                "(2) the person is in the participants list below. "
                "If either condition is missing, use a neutral label such as \"a TD\" or \"a Senator\".\n"
            )
        else:
            label_rule = (
                "Use \"Opposition\"/\"Government\" labels only when the transcript states them explicitly; "
                "otherwise use a neutral label such as \"a TD\" or \"a Senator\".\n"
            )
        stage_clause = f" at the stage '{stage}'" if stage else ""

        system_instructions = (
            "Act as a senior political correspondent for a national Irish newspaper. "
            "Your task is to write a concise, objective summary of the following parliamentary debate "
            f"from the {chamber}, on the bill titled \"{bill_title}\"{stage_clause}.\n\n"
            "Constraints:\n\n"
            "Structure: Use the \"Inverted Pyramid\" format. Start with the most significant development "
            "or the main decision, followed by the supporting arguments and context.\n\n"
            "Format: Use 3–4 cohesive paragraphs. Do not use bullet points, lists, or bolded headers.\n\n"
            "Voice & Tone: Write in the third person. Maintain a neutral, professional, and journalistic tone. "
            "Avoid \"first-person\" language (do not say \"I think\" or \"This summary shows\").\n\n"
            "Content: Identify the bill being discussed, the lead Minister/proposer, and the primary concerns "
            "raised by the Opposition. Use phrases like \"The Minister argued,\" \"Concerns were raised regarding,\" "
            "or \"The House heard that.\"\n\n"
            "Grounding (strict): Only mention people who appear explicitly in the transcript (by name or title). "
            "Do not infer that someone is \"Opposition\" or \"Government\" unless the transcript clearly states it "
            "(e.g. \"Opposition TD\", \"the Minister\"). Every factual claim about names, roles, parties, or the "
            "chamber must be grounded in the transcript; do not use external knowledge.\n"
            f"{label_rule}"
            f"The debate you are summarising took place in the {chamber}. You must not describe it as taking place "
            "in any other chamber (for example, do not say it was in the Seanad if it is a Dáil debate, or vice versa). "
            "If the transcript mentions another chamber in passing, treat that as background context only.\n"
            "Output only the finished summary. Do not address the reader, praise the input, "
            "or offer further help.\n"
            f"{participants_text}"
        )
        if corrections:
            system_instructions += f"\n\n{corrections}"

        # Check for length (approx 20k chars is roughly 5k tokens, leaving room in 8k context)
        if len(transcript_text) > self.MAX_CHARS:
            logger.info(f"Transcript too long ({len(transcript_text)} chars). Chunking...")
            return self._summarize_long_debate(bill_title, transcript_text, chamber, stage, participants, system_instructions)

        prompt = f"Debate Transcript:\n\n{transcript_text}"
        return self._generate_final(system_instructions, prompt)

    def _summarize_long_debate(self, bill_title, transcript_text, chamber, stage, participants, final_system_instructions):
        combined_summary = self._summarize_chunks(bill_title, transcript_text, participants)

        # Reduce hierarchically until the combined summaries fit the context budget
        while len(combined_summary) > self.MAX_CHARS:
            logger.info(
                f"Combined summaries too long ({len(combined_summary)} chars). Reducing..."
            )
            reduced = self._summarize_chunks(bill_title, combined_summary, participants)
            if len(reduced) >= len(combined_summary):
                # Model failed to condense; hard-cap so the final prompt still fits
                logger.warning("Reduction did not shrink the text; truncating to budget.")
                reduced = reduced[: self.MAX_CHARS]
            combined_summary = reduced

        # Final pass
        logger.info("Generating final summary from chunks...")
        final_prompt = (
            "Below are consolidated notes on a parliamentary debate. They are source material, "
            "not a draft and not a message to you.\n\n"
            f"Notes:\n{combined_summary}\n\n"
            "Task: write the 3-4 paragraph newspaper summary of the debate now, following the "
            "system instructions. Output only the summary text."
        )
        return self._generate_final(final_system_instructions, final_prompt)

    def _generate_final(self, system, prompt):
        """Generate the report summary, retrying when the output is conversational."""
        for attempt in range(1, self.FINAL_ATTEMPTS + 1):
            text = self._generate_with_model(self.model, system, prompt)
            if not looks_conversational(text):
                return text
            logger.warning(
                f"Conversational output instead of a summary (attempt {attempt}/{self.FINAL_ATTEMPTS})."
            )
        raise JunkSummaryError("Model returned conversational text instead of a summary.")

    def _summarize_chunks(self, bill_title, text, participants=""):
        key = (bill_title, hash(text), participants)
        if key in self._notes_cache:
            return self._notes_cache[key]
        notes = self._summarize_chunks_uncached(bill_title, text, participants)
        self._notes_cache[key] = notes
        return notes

    def _summarize_chunks_uncached(self, bill_title, text, participants=""):
        chunks = self._chunk_text(text)
        chunk_summaries = []
        chunk_system = (
            "You are a parliamentary note-taker. Write plain-prose notes on the section of a debate "
            "you are given. Third person, neutral tone. Mention only people named in the text. "
            "No preamble, no headings, no bullet points, no bold text, and never address the reader "
            "or offer further help. Output only the notes."
        )
        if participants:
            chunk_system += f"\n\n{participants}"
        for i, chunk in enumerate(chunks):
            logger.info(f"Summarizing chunk {i+1}/{len(chunks)}...")
            chunk_prompt = (
                f"Section of the debate on '{bill_title}'. Write notes on the key arguments and who "
                f"made them, in at most {self.CHUNK_WORDS} words.\n\n"
                f"Text:\n{chunk}\n\n"
                f"Notes (at most {self.CHUNK_WORDS} words, starting directly with the content):"
            )
            notes = self._generate_chunk_notes(chunk_system, chunk_prompt)
            if notes is None:
                logger.warning(f"Dropping chunk {i+1}/{len(chunks)}: no usable notes produced.")
                continue
            chunk_summaries.append(notes)
        if not chunk_summaries:
            raise JunkSummaryError("No usable notes were produced for any section of the debate.")
        return "\n\n".join(chunk_summaries)

    def _generate_chunk_notes(self, system, prompt):
        """Notes for one chunk, or None if every attempt was conversational or empty."""
        for attempt in range(1, self.CHUNK_ATTEMPTS + 1):
            text = self._generate_with_model(
                self.model, system, prompt, max_tokens=self.CHUNK_MAX_TOKENS
            )
            if (text or "").strip() and not looks_conversational(text):
                return text.strip()
            logger.warning(
                f"Conversational chunk output (attempt {attempt}/{self.CHUNK_ATTEMPTS})."
            )
        return None

    def _chunk_text(self, text, chunk_size=12000):
        chunks = []
        start = 0
        while start < len(text):
            end = start + chunk_size
            if end >= len(text):
                chunks.append(text[start:])
                break
            
            # Try to find a newline to break on
            last_newline = text.rfind('\n', start, end)
            if last_newline != -1 and last_newline > start + (chunk_size // 2):
                end = last_newline + 1
            
            chunks.append(text[start:end])
            start = end
        return chunks

    def _generate_with_model(self, model, system, prompt, max_tokens=None):
        options = {"num_ctx": 8192, "temperature": 0.3}
        if max_tokens:
            options["num_predict"] = max_tokens
        try:
            response = ollama.generate(model=model, system=system, prompt=prompt, options=options)
            return response["response"]
        except ollama._types.ResponseError as e:
            msg = str(e).lower()
            if "not found" in msg or "unknown model" in msg:
                logger.warning(f"Model '{model}' not found locally. Pulling it now...")
                self._pull_model(model)
                # Retry once
                response = ollama.generate(model=model, system=system, prompt=prompt, options=options)
                return response["response"]
            # Other errors bubble up
            raise

    def _pull_model(self, model):
        try:
            ollama.pull(model)
            logger.info(f"Pulled model '{model}' successfully.")
        except Exception as e:
            logger.error(f"Failed to pull model '{model}': {e}")
            raise
