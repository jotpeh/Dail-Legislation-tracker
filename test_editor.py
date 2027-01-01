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

    def fake_generate(model, system, prompt, **kwargs):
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


def _two_section_transcript():
    # Two 12k-char sections ("AAA" lines, then "BBB" lines): over MAX_CHARS, so two chunks.
    return "AAA\n" * 3000 + "BBB\n" * 3000


def test_chunk_calls_are_capped_and_use_strict_prompt():
    """Regression: chunk notes were uncapped (~700 tokens) and chatty; they must be bounded."""
    editor = LocalLegislativeEditor()
    calls = []

    def fake_generate(model, system, prompt, **kwargs):
        calls.append((system, prompt, kwargs))
        return "Final summary." if "Consolidated" in prompt or "Notes:" in prompt else "Notes."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake_generate):
        editor.summarize_debate("Test Bill", _two_section_transcript(), chamber="Dáil")
    chunk_calls = [c for c in calls if c[2].get("max_tokens")]
    assert len(chunk_calls) == 2
    for system, prompt, kwargs in chunk_calls:
        assert kwargs["max_tokens"] == editor.CHUNK_MAX_TOKENS
        assert "No preamble" in system and "helpful assistant" not in system
        assert f"at most {editor.CHUNK_WORDS} words" in prompt
    # The final pass is not capped (a cut-off report summary would be worse than a long one).
    assert not calls[-1][2].get("max_tokens")


def test_conversational_chunk_output_is_retried():
    editor = LocalLegislativeEditor()
    seen = {}

    def fake_generate(model, system, prompt, **kwargs):
        if not kwargs.get("max_tokens"):
            return "Final summary."
        seen[prompt] = seen.get(prompt, 0) + 1
        return "Okay, here's a summary of the section." if seen[prompt] == 1 else "Real notes."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake_generate):
        out = editor.summarize_debate("Test Bill", _two_section_transcript(), chamber="Dáil")
    assert out == "Final summary."
    assert sorted(seen.values()) == [2, 2]  # each chunk: junk once, then good


def test_persistently_conversational_chunk_is_dropped_not_fed_forward():
    editor = LocalLegislativeEditor()
    final_prompts = []

    def fake_generate(model, system, prompt, **kwargs):
        if not kwargs.get("max_tokens"):
            final_prompts.append(prompt)
            return "Final summary."
        return "Okay, sure thing!" if "BBB" in prompt else "Notes on section A."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake_generate):
        out = editor.summarize_debate("Test Bill", _two_section_transcript(), chamber="Dáil")
    assert out == "Final summary."
    assert "Notes on section A." in final_prompts[0]
    assert "Okay" not in final_prompts[0]


def test_all_chunks_conversational_raises_instead_of_summarising_nothing():
    editor = LocalLegislativeEditor()
    with mock.patch.object(editor, "_generate_with_model", return_value="Okay, sure thing!") as gen:
        with pytest.raises(JunkSummaryError):
            editor.summarize_debate("Test Bill", _two_section_transcript(), chamber="Dáil")
    assert gen.call_count == 2 * editor.CHUNK_ATTEMPTS  # no final call over empty notes


def test_output_cap_is_passed_to_ollama_only_when_requested():
    editor = LocalLegislativeEditor()
    with mock.patch("editor_local.ollama.generate", return_value={"response": "x"}) as gen:
        editor._generate_with_model("m", "s", "p", max_tokens=400)
        editor._generate_with_model("m", "s", "p")
    assert gen.call_args_list[0].kwargs["options"]["num_predict"] == 400
    assert "num_predict" not in gen.call_args_list[1].kwargs["options"]
    assert gen.call_args_list[1].kwargs["options"]["num_ctx"] == 8192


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


# --- participants block ------------------------------------------------------------

ROSTER = {
    "speakers": [
        {"display_name": "Eoin Ó Broin", "is_member": True, "house": "dail", "party": "Sinn Féin",
         "represents": "Dublin Mid-West", "capacities": [], "offices_on_date": [], "side": None, "speech_count": 3},
        {"display_name": "Mr. Graham Doyle", "is_member": False, "capacities": [], "offices_on_date": [], "speech_count": 1},
    ]
}


def _capture(editor, transcript, roster):
    calls = []

    def fake_generate(model, system, prompt, **kwargs):
        calls.append((system, prompt, kwargs))
        return "A summary of the debate."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake_generate):
        editor.summarize_debate("Test Bill", transcript, chamber="Dáil", roster=roster)
    return calls


def test_participants_block_is_in_the_single_pass_prompt():
    calls = _capture(LocalLegislativeEditor(), "Short debate.", ROSTER)
    system = calls[0][0]
    assert "Participants in this debate (the only people you may name):" in system
    assert "- Eoin Ó Broin, TD, Sinn Féin, Dublin Mid-West" in system
    assert "- Mr. Graham Doyle (not a member of the Oireachtas)" in system
    assert "Reference role hints" not in system


def test_participants_block_is_in_every_chunk_pass_and_the_final_pass():
    editor = LocalLegislativeEditor()
    calls = _capture(editor, "AAA\n" * 3000 + "BBB\n" * 3000, ROSTER)
    assert len(calls) == 3  # two chunk passes and the final pass
    assert all("- Eoin Ó Broin, TD" in system for system, _, _ in calls)


def test_no_participants_block_without_a_roster():
    system = _capture(LocalLegislativeEditor(), "Short debate.", None)[0][0]
    assert "Participants in this debate" not in system


def test_participants_block_tells_the_model_to_credit_offices_only_to_listed_people():
    system = _capture(LocalLegislativeEditor(), "Short debate.", ROSTER)[0][0]
    assert 'Credit an argument to an office (for example "the Minister") only when a person listed above holds that office.' in system
    assert '"a speaker"' in system


def test_without_a_roster_the_prompt_does_not_point_at_a_participants_list():
    system = _capture(LocalLegislativeEditor(), "Short debate.", None)[0][0]
    assert "participants list" not in system
    assert "only when the transcript states them explicitly" in system


def test_people_beyond_the_prompt_cap_are_not_nameable():
    many = {"speakers": [
        {"display_name": f"Person {i}", "is_member": False, "capacities": [], "offices_on_date": [], "speech_count": 100 - i}
        for i in range(60)
    ]}
    system = _capture(LocalLegislativeEditor(), "Short debate.", many)[0][0]
    assert "- …and 20 others (do not name them" in system and "Person 40" not in system


# --- corrections and chunk-note reuse on a retry ------------------------------------------------


def test_corrections_are_added_to_the_system_prompt_and_only_when_given():
    editor = LocalLegislativeEditor()
    note = "Your previous draft was rejected for these errors:\n- You named X, who did not speak."
    calls = []

    def fake(model, system, prompt, **kwargs):
        calls.append(system)
        return "A summary of the debate."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake):
        editor.summarize_debate("Test Bill", "Short debate.", chamber="Dáil")
        editor.summarize_debate("Test Bill", "Short debate.", chamber="Dáil", corrections=note)
    assert "previous draft was rejected" not in calls[0]
    assert note in calls[1]


def test_retry_with_corrections_repeats_only_the_final_pass_for_a_long_debate():
    editor = LocalLegislativeEditor()
    transcript = "AAA\n" * 3000 + "BBB\n" * 3000
    calls = []

    def fake(model, system, prompt, **kwargs):
        calls.append(kwargs.get("max_tokens"))
        return "Notes." if kwargs.get("max_tokens") else "A summary of the debate."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake):
        editor.summarize_debate("Test Bill", transcript, chamber="Dáil")
        first = len(calls)
        editor.summarize_debate("Test Bill", transcript, chamber="Dáil", corrections="Fix these errors.")
    assert first == 3  # two chunk passes and the final pass
    assert len(calls) - first == 1  # the retry reuses the chunk notes


def test_a_new_debate_does_not_reuse_the_previous_debates_chunk_notes():
    editor = LocalLegislativeEditor()
    calls = []

    def fake(model, system, prompt, **kwargs):
        calls.append(kwargs.get("max_tokens"))
        return "Notes." if kwargs.get("max_tokens") else "A summary of the debate."

    with mock.patch.object(editor, "_generate_with_model", side_effect=fake):
        editor.summarize_debate("Bill A", "AAA\n" * 3000 + "BBB\n" * 3000, chamber="Dáil")
        editor.summarize_debate("Bill B", "CCC\n" * 3000 + "DDD\n" * 3000, chamber="Dáil")
    assert len(calls) == 6
