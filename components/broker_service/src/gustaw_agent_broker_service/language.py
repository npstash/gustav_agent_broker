"""The language of each free text of an agent. The broker detects it for a text with no language of the agent."""
from __future__ import annotations

from collections.abc import Callable

from lingua import Language, LanguageDetectorBuilder

LINGUA: dict[str, Language] = {"en": Language.ENGLISH, "pl": Language.POLISH}


def detector(languages: tuple[str, ...], threshold: float) -> Callable[[str], str | None]:
    """A function that gives the language of a text, or None below the threshold or for an empty text."""
    known = [LINGUA[code] for code in languages if code in LINGUA]
    built = LanguageDetectorBuilder.from_languages(*known).build() if len(known) >= 2 else None
    codes = {language: code for code, language in LINGUA.items()}

    def detect(text: str) -> str | None:
        if not text.strip():
            return None
        if built is None:
            return languages[0] if languages else None
        values = built.compute_language_confidence_values(text)
        if not values or values[0].value < threshold:
            return None
        return codes.get(values[0].language)

    return detect


class TextLanguages:
    """The language of each free text of an agent, for all agents: the broker detects it if the agent gives none.

    A free text is the message of a reply, the text of a notice and the text of a status.
    Each session has a current language: at first ``default``. A text of fewer than ``min_words`` words, or
    a text below the threshold of ``detect``, gets the current language. A reply and a background result change
    the current language; the other texts do not. The reply to a slash command has the language en and does not
    change the current language. A reply that comes again (a replay) gets the same language as the first time.
    A text with no session, e.g. a notice of the broker stream, uses ``default`` as the current language.
    """

    def __init__(self, detect: Callable[[str], str | None], default: str, min_words: int):
        self._detect = detect
        self.default = default
        self.min_words = min_words
        self._current: dict[tuple[str, str], str] = {}
        self._last: dict[tuple[str, str], tuple[str, str]] = {}     # (agent, session) -> (command ID, language)
        self._slash: dict[tuple[str, str], str] = {}                 # (agent, session) -> ID of a slash command

    def note_command(self, agent: str, session_id: str, command_id: str, text: str) -> None:
        """Keep a slash command: its reply has the language en."""
        if text.lstrip().startswith("/"):
            self._slash[(agent, session_id)] = command_id

    def _of(self, text: str, current: str) -> str:
        detected = self._detect(text) if len(text.split()) >= self.min_words else None
        return detected or current

    def language(self, agent: str, session_id: str, command_id: str, message: str) -> str:
        """The language of a reply."""
        key = (agent, session_id)
        last = self._last.get(key)
        if last is not None and last[0] == command_id:
            return last[1]
        if self._slash.get(key) == command_id:
            result = "en"
        else:
            result = self._of(message, self._current.get(key, self.default))
            self._current[key] = result
        self._last[key] = (command_id, result)
        return result

    def text_language(self, agent: str, session_id: str | None, text: str, *, sticky: bool = False) -> str:
        """The language of a notice or a status. ``sticky``: the language becomes the current language."""
        if session_id is None:
            return self._of(text, self.default)
        key = (agent, session_id)
        result = self._of(text, self._current.get(key, self.default))
        if sticky:
            self._current[key] = result
        return result

    def forget(self, agent: str, session_id: str) -> None:
        for table in (self._current, self._last, self._slash):
            table.pop((agent, session_id), None)
