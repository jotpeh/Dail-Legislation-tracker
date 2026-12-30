import os
import re
import logging
import json
import ollama

from chamber import infer_chamber

logger = logging.getLogger(__name__)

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


class JunkSummaryError(Exception):
    """The model repeatedly returned conversational text instead of a summary."""


class LocalLegislativeEditor:
    FINAL_ATTEMPTS = 3
    # Max prompt text per model call (~5k tokens, leaving room in the 8k context)
    MAX_CHARS = 20000

    def __init__(self, model_name=None):
        # Allow override via env; default to the requested local model tag
        self.model = model_name or os.environ.get("OIREACHTAS_MODEL", "gemma3:latest")

    def summarize_debate(self, bill_title, transcript_text, chamber=None, stage=None, reference_roles=None):
        """Generates a narrative using a local model."""
        # Prefer explicit chamber if provided; otherwise infer from transcript text.
        chamber = chamber or infer_chamber(text=transcript_text)
        roles_text = ""
        if reference_roles:
            # Keep context compact to avoid prompt bloat.
            sample = list(reference_roles.items())[:80]
            roles_text = (
                "\n\nReference role hints (only for names already in the transcript):\n"
                + "\n".join([f"- {n}: {r}" for n, r in sample])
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
            "Use \"Opposition\"/\"Government\" labels only when BOTH are true: "
            "(1) the label is explicit in the transcript, and "
            "(2) the label matches the supplied reference role hints for that person. "
            "If either condition is missing, use a neutral label such as \"a TD\" or \"a Senator\".\n"
            f"The debate you are summarising took place in the {chamber}. You must not describe it as taking place "
            "in any other chamber (for example, do not say it was in the Seanad if it is a Dáil debate, or vice versa). "
            "If the transcript mentions another chamber in passing, treat that as background context only.\n"
            "Output only the finished summary. Do not address the reader, praise the input, "
            "or offer further help.\n"
            f"{roles_text}"
        )

        # Check for length (approx 20k chars is roughly 5k tokens, leaving room in 8k context)
        if len(transcript_text) > self.MAX_CHARS:
            logger.info(f"Transcript too long ({len(transcript_text)} chars). Chunking...")
            return self._summarize_long_debate(bill_title, transcript_text, chamber, stage, reference_roles, system_instructions)

        prompt = f"Debate Transcript:\n\n{transcript_text}"
        return self._generate_final(system_instructions, prompt)

    def _summarize_long_debate(self, bill_title, transcript_text, chamber, stage, reference_roles, final_system_instructions):
        combined_summary = self._summarize_chunks(bill_title, transcript_text)

        # Reduce hierarchically until the combined summaries fit the context budget
        while len(combined_summary) > self.MAX_CHARS:
            logger.info(
                f"Combined summaries too long ({len(combined_summary)} chars). Reducing..."
            )
            reduced = self._summarize_chunks(bill_title, combined_summary)
            if len(reduced) >= len(combined_summary):
                # Model failed to condense; hard-cap so the final prompt still fits
                logger.warning("Reduction did not shrink the text; truncating to budget.")
                reduced = reduced[: self.MAX_CHARS]
            combined_summary = reduced

        # Final pass
        logger.info("Generating final summary from chunks...")
        final_prompt = (
            "Consolidated notes on the debate (source material, not a draft). "
            f"Write the summary from them:\n\n{combined_summary}"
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

    def _summarize_chunks(self, bill_title, text):
        chunks = self._chunk_text(text)
        chunk_summaries = []
        for i, chunk in enumerate(chunks):
            logger.info(f"Summarizing chunk {i+1}/{len(chunks)}...")
            chunk_prompt = f"Summarize this section of the debate on '{bill_title}'. Focus on key arguments and speakers.\n\nTranscript:\n{chunk}"
            # Use a simpler system prompt for chunks
            chunk_system = "You are a helpful assistant summarizing a section of a parliamentary debate."
            chunk_summaries.append(
                self._generate_with_model(self.model, chunk_system, chunk_prompt)
            )
        return "\n\n".join(chunk_summaries)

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

    def _generate_with_model(self, model, system, prompt):
        try:
            response = ollama.generate(
                model=model,
                system=system,
                prompt=prompt,
                options={
                    "num_ctx": 8192,
                    "temperature": 0.3
                }
            )
            return response["response"]
        except ollama._types.ResponseError as e:
            msg = str(e).lower()
            if "not found" in msg or "unknown model" in msg:
                logger.warning(f"Model '{model}' not found locally. Pulling it now...")
                self._pull_model(model)
                # Retry once
                response = ollama.generate(
                    model=model,
                    system=system,
                    prompt=prompt,
                    options={
                        "num_ctx": 8192,
                        "temperature": 0.3
                    }
                )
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
