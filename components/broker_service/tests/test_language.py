"""The language of the replies: one mechanism in the broker for all agents."""
from __future__ import annotations

from gustav_agent_broker_service.language import TextLanguages, detector

POLISH = "Zmieniłem konfigurację i testy przechodzą bez błędów."
ENGLISH = "I changed the configuration and the tests pass."


def fixed(answers: dict[str, str | None]) -> TextLanguages:
    return TextLanguages(lambda text: answers.get(text), "en", 4)


def test_first_reply_and_short_replies_keep_the_current_language() -> None:
    languages = fixed({POLISH: "pl", "OK": "pl", "Tak.": "pl"})
    assert languages.language("claude", "s1", "c1", "OK") == "en"              # short: the default
    assert languages.language("claude", "s1", "c2", POLISH) == "pl"
    assert languages.language("claude", "s1", "c3", "Tak.") == "pl"            # short: the current language
    assert languages.language("claude", "s1", "c4", ENGLISH) == "pl"           # below the threshold: kept
    assert languages.language("claude", "s2", "c5", "OK") == "en"              # each session has its own


def test_replay_gets_the_same_language() -> None:
    languages = fixed({POLISH: "pl", ENGLISH: "en"})
    assert languages.language("claude", "s1", "c1", POLISH) == "pl"
    assert languages.language("claude", "s1", "c1", POLISH) == "pl"
    assert languages.language("claude", "s1", "c2", ENGLISH) == "en"


def test_slash_command_reply_is_en_and_keeps_the_current_language() -> None:
    languages = fixed({POLISH: "pl", "Model zmieniony na opus i gotowe.": "pl"})
    assert languages.language("claude", "s1", "c1", POLISH) == "pl"
    languages.note_command("claude", "s1", "c2", "/model opus")
    assert languages.language("claude", "s1", "c2", "Model zmieniony na opus i gotowe.") == "en"
    assert languages.language("claude", "s1", "c3", "Dobrze.") == "pl"


def test_forget_resets_the_session() -> None:
    languages = fixed({POLISH: "pl"})
    languages.language("claude", "s1", "c1", POLISH)
    languages.forget("claude", "s1")
    assert languages.language("claude", "s1", "c2", "OK") == "en"


def test_real_detector() -> None:
    detect = detector(("en", "pl"), 0.70)
    assert detect(POLISH) == "pl" and detect(ENGLISH) == "en" and detect("  ") is None


def test_notice_text_gets_a_language_and_only_a_sticky_text_changes_the_current_language() -> None:
    languages = fixed({POLISH: "pl", ENGLISH: "en"})
    assert languages.text_language("claude", "s1", ENGLISH) == "en"
    assert languages.language("claude", "s1", "c1", "OK") == "en"                  # not sticky: still the default
    assert languages.text_language("claude", "s1", POLISH, sticky=True) == "pl"
    assert languages.language("claude", "s1", "c2", "OK") == "pl"                  # the background result is sticky
    assert languages.text_language("claude", "s1", "Failed.") == "pl"              # short: the current language


def test_text_without_session_uses_the_default() -> None:
    languages = fixed({POLISH: "pl"})
    languages.language("claude", "s1", "c1", POLISH)
    assert languages.text_language("claude", None, "Started.") == "en"
    assert languages.text_language("claude", None, POLISH) == "pl"
