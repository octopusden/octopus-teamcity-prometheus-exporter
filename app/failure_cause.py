"""Decide why a build failed and who should look at it.

Works only on text the caller already has: TeamCity's build problems and the lines of a build log.
It makes no network calls and knows nothing about the TeamCity API.
"""

import json
import re
from collections import deque
from dataclasses import dataclass

RULE_OWNERS = ("user", "tooling", "infra")


@dataclass(frozen=True)
class Problem:
    """A TeamCity build problem, e.g. type ``TC_FAILED_TESTS``."""
    type: str
    details: str


@dataclass(frozen=True)
class Verdict:
    cause: str
    owner: str


@dataclass(frozen=True)
class Rule:
    pattern: re.Pattern
    verdict: Verdict


@dataclass(frozen=True)
class FailedStep:
    """What a build log says about the step that broke the build. ``main_error`` can be too general
    to classify ("/bin/bash finished with non-zero exit value"), so ``last_lines`` keeps the end of
    the step, where the useful line usually is. Both are empty when no failed step was found."""
    main_error: str
    last_lines: tuple


UNKNOWN = Verdict("unknown", "unknown")

_VERDICT_BY_PROBLEM_TYPE = {
    "TC_FAILED_TESTS": Verdict("tests", "user"),
    "TC_COMPILATION_ERROR": Verdict("compilation", "user"),
}

_CAUSE_NAME = re.compile(r"[a-z][a-z0-9_]*")
# TeamCity appends the step name, which would match rules meant for the error itself.
_STEP_TAIL = re.compile(r"\s*\(Step: .*$", re.S)

LAST_LINES_KEPT = 50
_MAX_LINE_LENGTH = 2000

# '[07:02:57]E: Step 9/12: Scan (...)' is a top-level line; lines inside a step have a tab after the
# colon. TeamCity marks the header of a failed step with 'E'.
_TOP_LEVEL_LINE = re.compile(r"^\[\d{2}:\d{2}:\d{2}\](.): (?!\t)")
_FAILED_STEP_HEADER = re.compile(r"^\[\d{2}:\d{2}:\d{2}\]E: Step \d+/\d+: ")
# '[07:02:57]W:\t\t [Step 1/4] text' -> 'text'. Only one bracket goes: Maven's own '[ERROR]' stays.
_BLOCK_PREFIX = re.compile(r"^\[\d{2}:\d{2}:\d{2}\].?:\t+ ?(?:\[[^\]]*\] ?)?")
_STEP_FAILED = re.compile(r"^Step .+ failed$")
# Lines that carry no reason, or repeat step names and command lines that rules could match by accident.
_NOISE = re.compile(
    r"^\s*(?:"
    r"(?:\[[A-Z]+\]\s+)?at [\w.$/<>@-]+\("
    # Maven puts a space before the source, so only a real source tells a frame from a sentence.
    r"|(?:\[[A-Z]+\]\s+)?at [\w.$/<>@-]+ \((?:\w+\.(?:java|kt|groovy|scala)(?::\d+)?|Native Method|Unknown Source)\)"
    r"|(?:\[[A-Z]+\]\s+)?\.\.\. \d+ (?:more|common frames omitted)"
    # Maven's closing summary, which grows with the number of modules.
    r"|\[(?:INFO|WARNING|ERROR)\]\s*$"
    r"|\[INFO\] (?:-{20,}$|Reactor Summary|BUILD FAILURE$|Total time: |Finished at: )"
    r"|\[INFO\] .+ (?:(?:SUCCESS|FAILURE) \[[^\]]+\]|\.\.+ SKIPPED)$"
    r"|\[ERROR\]\s+(?:Re-run Maven |For more information about the errors|\[Help \d+\]"
    r"|After correcting the problems, |mvn <args> )"
    r"|\[Maven Watcher\]"
    r"|Process exited with code -?\d+"
    r"|(?:Error message: )?Step .+ failed$"
    r"|Step \d+/\d+: "
    r"|Changed build status to failed"
    r"|Error processing service message"
    r"|Starting: "
    r"|in directory: "
    r"|$)"
)
_EXCEPTION_WITH_MESSAGE = re.compile(r"(?:Exception|Error)\b.*?: .+")
_EXCEPTION_WITHOUT_MESSAGE = re.compile(r"^[\w.$]+(?:Exception|Error)\s*:?\s*$")
_ERROR_PREFIXES = ("[ERROR]", "ERROR:")
_SCANNER_FAILURE = "Error during SonarScanner execution"
_UNINFORMATIVE_ERRORS = (
    "Re-run Maven",
    "For more information",
    "[Help",
    "BUILD FAILURE",
    "To see the full stack trace",
    "Please refer to",
    _SCANNER_FAILURE,
    "Re-run SonarScanner",
)


def parse_rules(raw_json):
    """Parse the JSON rule list. An invalid entry rejects the whole list, because dropping one
    rule would silently hand its failures to a later one. Raises ValueError."""
    if not raw_json or not raw_json.strip():
        raise ValueError("no rules are set")
    entries = json.loads(raw_json)
    if not isinstance(entries, list):
        raise ValueError("rules must be a JSON list")
    return [_parse_rule(number, entry) for number, entry in enumerate(entries, start=1)]


def _parse_rule(number, entry):
    if not isinstance(entry, dict):
        raise ValueError(f"rule {number} must be a JSON object")
    match, cause, owner = entry.get("match"), entry.get("cause"), entry.get("owner")
    if not isinstance(match, str) or not match:
        raise ValueError(f"rule {number}: match must be a non-empty string")
    if not isinstance(cause, str) or not _CAUSE_NAME.fullmatch(cause):
        raise ValueError(f"rule {number}: cause must be a snake_case name")
    if owner not in RULE_OWNERS:
        raise ValueError(f"rule {number}: owner must be one of {', '.join(RULE_OWNERS)}")
    try:
        pattern = re.compile(match, re.IGNORECASE)
    except re.error as e:
        raise ValueError(f"rule {number}: match is not a valid regular expression: {e}") from e
    return Rule(pattern, Verdict(cause, owner))


def classify_problems(problems, rules):
    """Verdict from TeamCity's own build problems: their text first, then their type.

    Returns None when neither says why the build failed.
    """
    texts = [_collapse_whitespace(_STEP_TAIL.sub("", p.details)) for p in problems]
    verdict = _first_match(texts, rules)
    if verdict:
        return verdict
    types = {p.type for p in problems}
    return next((v for t, v in _VERDICT_BY_PROBLEM_TYPE.items() if t in types), None)


def read_failed_step(lines):
    """Read the step that broke the build from the lines of a TeamCity build log.

    That is the first step TeamCity reports as failed: later ones, such as cleanup that always runs,
    often fail only because of it. A step can also be marked red just for logging an error, so such
    a step is used only when none is reported as failed. Stops reading as soon as it knows.
    """
    marked_red = None
    step = None
    for line in lines:
        if _TOP_LEVEL_LINE.match(line):
            if step and step.reported_failed:
                break
            marked_red = marked_red or step
            step = _StepReader() if _FAILED_STEP_HEADER.match(line) else None
        elif step:
            step.feed(line)
    if not (step and step.reported_failed):
        step = marked_red or step
    return FailedStep(step.main_error(), tuple(step.last_lines)) if step else FailedStep("", ())


def classify_log(step, rules):
    """Verdict from the failed step: its main error first, then its last lines. None if no rule matches."""
    return _first_match([step.main_error], rules) or _first_match(step.last_lines, rules)


class _StepReader:
    """Keeps the candidates for a step's main error and its last lines, never the whole step."""

    def __init__(self):
        self.last_lines = deque(maxlen=LAST_LINES_KEPT)
        self.reported_failed = False
        self._caused_by = None
        self._caused_by_with_message = None
        self._maven_goal = None
        self._gradle = []
        self._in_gradle_reason = False
        self._exception = None
        self._error_line = None
        self._scanner_failed = False
        self._scanner_error = None

    def feed(self, raw):
        line = _BLOCK_PREFIX.sub("", raw[:_MAX_LINE_LENGTH]).rstrip()
        if _NOISE.match(line):
            self.reported_failed = self.reported_failed or bool(_STEP_FAILED.match(line))
            return
        self.last_lines.append(_collapse_whitespace(line))
        self._note_gradle_reason(line)
        self._note_exception(line)
        self._note_error_line(line)

    def _note_gradle_reason(self, line):
        if "What went wrong" in line:
            if not self._gradle:
                self._forget_earlier_causes()
                self._in_gradle_reason = True
        elif line.startswith("* "):
            self._in_gradle_reason = False
        elif self._in_gradle_reason:
            self._gradle.append(line)
            self._in_gradle_reason = len(self._gradle) < LAST_LINES_KEPT

    def _note_exception(self, line):
        if self._maven_goal is None and "Failed to execute goal" in line:
            self._forget_earlier_causes()
            self._maven_goal = line
        if "Caused by:" in line:
            cause = line.split("Caused by:", 1)[1].strip()
            self._caused_by = cause
            if cause and not _EXCEPTION_WITHOUT_MESSAGE.match(cause):
                self._caused_by_with_message = cause
        elif self._exception is None and "[INFO]" not in line and _EXCEPTION_WITH_MESSAGE.search(line):
            self._exception = line

    def _note_error_line(self, line):
        if _SCANNER_FAILURE in line:
            self._scanner_failed = True
        for prefix in _ERROR_PREFIXES:
            if line.startswith(prefix):
                body = line[len(prefix):].strip()
                if body and not body.startswith(_UNINFORMATIVE_ERRORS):
                    self._error_line = self._error_line or body
                    if self._scanner_failed:
                        self._scanner_error = self._scanner_error or body

    def _forget_earlier_causes(self):
        """The build tool prints its own causes after announcing the failure. Those before it come
        from output such as passing tests or retried calls."""
        self._caused_by = self._caused_by_with_message = None

    def main_error(self):
        return _collapse_whitespace(
            self._scanner_error
            or self._caused_by_with_message
            or self._maven_goal
            or self._caused_by
            or " ".join(self._gradle)
            or self._exception
            or self._error_line
            or ""
        )


def _first_match(texts, rules):
    """Rule order decides, whichever text matches."""
    for rule in rules:
        if any(rule.pattern.search(text) for text in texts):
            return rule.verdict
    return None


def _collapse_whitespace(text):
    return " ".join(text.split())
