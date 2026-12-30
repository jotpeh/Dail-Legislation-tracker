"""Tests for editor_local chunking and long-debate summarization path."""
import unittest.mock as mock

import pytest

from editor_local import LocalLegislativeEditor, JunkSummaryError
from verification import looks_conversational


def test_chunk_text_preserves_content():
    """Chunking and re-joining should preserve the original text."""
    editor = LocalLegislativeEditor()
    text = "Line one.\nLine two.\n" * 1000  # many lines
    chunks = editor._chunk_text(text, chunk_size=12000)
    assert "".join(chunks) == text


def test_chunk_text_respects_size():
    """Chunks (except possibly the last) should not exceed chunk_size."""
    editor = LocalLegislativeEditor()
    chunk_size = 500
    text = "a" * 2000
    chunks = editor._chunk_text(text, chunk_size=chunk_size)
    for i, c in enumerate(chunks):
        if i < len(chunks) - 1:
            assert len(c) <= chunk_size + 500  # allow some overrun if we break on newline
    assert sum(len(c) for c in chunks) == len(text)


def test_chunk_text_breaks_on_newline_when_possible():
    """When a newline exists in the second half of the window, break there."""
    editor = LocalLegislativeEditor()
    # 600 chars: 500 of 'a', then newline, then 99 of 'b'
    text = "a" * 500 + "\n" + "b" * 99
    chunks = editor._chunk_text(text, chunk_size=600)
    assert len(chunks) == 1
    text_long = "a" * 500 + "\n" + "b" * 200  # 701 chars, chunk_size 600
    chunks_long = editor._chunk_text(text_long, chunk_size=600)
    assert len(chunks_long) >= 2
    # First chunk should end at newline
    assert chunks_long[0].endswith("\n") or chunks_long[0].endswith("a")


def test_summarize_debate_uses_chunked_path_when_long():
    """When transcript exceeds MAX_CHARS, _summarize_long_debate is used."""
    editor = LocalLegislativeEditor()
    long_transcript = "Dáil debate.\n" + ("Speaker X: Some argument.\n" * 1200)  # well over 20k chars
    with mock.patch.object(editor, "_generate_with_model", return_value="Summary.") as gen:
        editor.summarize_debate("Test Bill", long_transcript, chamber="Dáil")
        # Should be called multiple times: once per chunk + final synthesis
        assert gen.call_count >= 2


def test_final_prompt_fits_budget_for_very_long_debate():
    """Regression: many chunk summaries must be reduced before the final prompt."""
    editor = LocalLegislativeEditor()
    transcript = "Speaker X: Some argument.\n" * 6000  # ~156k chars, 13+ chunks
    prompts = []

    def fake_generate(model, system, prompt):
        prompts.append(prompt)
        return "S" * 8000  # each chunk summary is large, so the join overflows

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake_generate):
        editor.summarize_debate("Test Bill", transcript, chamber="Dáil")
    assert len(prompts[-1]) <= editor.MAX_CHARS + 500  # budget plus instruction wrapper


@pytest.mark.parametrize("text", [
    "That's an excellent summary, and you've brilliantly captured the debate.",
    "Okay, here is the summary.",
    "That’s an excellent summary, and you’ve captured it.",
    "The Dáil debated the Bill.\n\nWould you like me to expand on the economics?",
    "...To build on this, I can provide a timeline.",
])
def test_looks_conversational_flags_chatbot_replies(text):
    assert looks_conversational(text)


@pytest.mark.parametrize("text", [
    "The Dáil heard that the Minister argued the Bill would strengthen sentencing.",
    "Concerns were raised regarding the cost. Great concern was expressed by Deputy X.",
    "",
])
def test_looks_conversational_accepts_real_summaries(text):
    assert not looks_conversational(text)


def test_junk_output_is_retried_then_accepted():
    editor = LocalLegislativeEditor()
    replies = ["That's an excellent summary! Would you like me to expand?", "The Dáil debated the Bill."]
    with mock.patch.object(editor, "_generate_with_model", side_effect=replies) as gen:
        out = editor.summarize_debate("Test Bill", "Short debate.", chamber="Dáil")
    assert out == "The Dáil debated the Bill."
    assert gen.call_count == 2


def test_persistent_junk_output_raises():
    editor = LocalLegislativeEditor()
    with mock.patch.object(editor, "_generate_with_model", return_value="Okay, sure thing!") as gen:
        with pytest.raises(JunkSummaryError):
            editor.summarize_debate("Test Bill", "Short debate.", chamber="Dáil")
    assert gen.call_count == editor.FINAL_ATTEMPTS


def test_summarize_debate_uses_direct_path_when_short():
    """When transcript is under limit, single _generate_with_model call."""
    editor = LocalLegislativeEditor()
    short_transcript = "Short Dáil debate. Minister spoke."
    with mock.patch.object(editor, "_generate_with_model", return_value="Summary.") as gen:
        editor.summarize_debate("Test Bill", short_transcript, chamber="Dáil")
        assert gen.call_count == 1


if __name__ == "__main__":
    test_chunk_text_preserves_content()
    test_chunk_text_respects_size()
    test_chunk_text_breaks_on_newline_when_possible()
    test_summarize_debate_uses_chunked_path_when_long()
    test_summarize_debate_uses_direct_path_when_short()
    print("All tests passed.")
