import json

import pytest

from failure_cause import Problem, Verdict, classify_problems, parse_rules


def rules(*entries):
    return parse_rules(json.dumps([
        {"match": match, "cause": cause, "owner": owner} for match, cause, owner in entries
    ]))


def test_parsed_rule_ignores_case_and_matches_anywhere():
    parsed = rules(("no space left on device", "agent_disk", "infra"))
    problems = [Problem("TC_SERVICE_MESSAGE", "write failed: No Space Left On Device (28)")]
    assert classify_problems(problems, parsed) == Verdict("agent_disk", "infra")


def test_empty_rule_list_is_valid():
    assert parse_rules("[]\n") == []


@pytest.mark.parametrize("raw", [
    None,
    "",
    "not json",
    '{"match": "x", "cause": "y", "owner": "user"}',
    '["x"]',
    '[{"cause": "y", "owner": "user"}]',
    '[{"match": "", "cause": "y", "owner": "user"}]',
    '[{"match": "(", "cause": "y", "owner": "user"}]',
    '[{"match": 5, "cause": "y", "owner": "user"}]',
    '[{"match": "x", "cause": "Not Snake", "owner": "user"}]',
    '[{"match": "x", "cause": "y", "owner": "unknown"}]',
    '[{"match": "x", "cause": "y", "owner": ["user"]}]',
    '[{"match": "x", "cause": "y", "owner": "platform"}]',
])
def test_missing_or_malformed_rules_are_rejected(raw):
    with pytest.raises(ValueError):
        parse_rules(raw)


def test_error_names_the_broken_rule():
    raw = json.dumps([
        {"match": "ok", "cause": "ok", "owner": "user"},
        {"match": "(", "cause": "broken", "owner": "user"},
    ])
    with pytest.raises(ValueError, match="rule 2"):
        parse_rules(raw)


def test_first_rule_wins_over_the_order_of_problems():
    parsed = rules(("image .* does not exist", "missing_image", "user"),
                   ("acme-publish-plugin", "publish_plugin", "tooling"))
    problems = [
        Problem("gradleBuildProblem", "Task of acme-publish-plugin failed"),
        Problem("gradleBuildProblem", "image demo:1 does not exist"),
    ]
    assert classify_problems(problems, parsed) == Verdict("missing_image", "user")


def test_rule_beats_problem_type():
    parsed = rules(("no space left", "agent_disk", "infra"))
    problems = [Problem("TC_FAILED_TESTS", "3 failed tests detected"),
                Problem("TC_SERVICE_MESSAGE", "No space left on device")]
    assert classify_problems(problems, parsed) == Verdict("agent_disk", "infra")


@pytest.mark.parametrize("problem_type, cause", [
    ("TC_FAILED_TESTS", "tests"),
    ("TC_COMPILATION_ERROR", "compilation"),
])
def test_problem_type_needs_no_rule(problem_type, cause):
    problems = [Problem("TC_EXIT_CODE", "Process exited with code 1"), Problem(problem_type, "")]
    assert classify_problems(problems, []) == Verdict(cause, "user")


def test_step_name_in_the_problem_text_is_not_matched():
    parsed = rules(("sonar", "quality_gate", "user"))
    problems = [Problem("TC_EXIT_CODE", "Process exited with code 1 (Step: Sonar scan (Maven)) (new)")]
    assert classify_problems(problems, parsed) is None


def test_text_wrapped_over_lines_still_matches():
    parsed = rules(("could not find artifact", "missing_dependency", "user"))
    problems = [Problem("TC_SERVICE_MESSAGE", "Could not\n  find artifact com.acme:demo:1")]
    assert classify_problems(problems, parsed) == Verdict("missing_dependency", "user")


@pytest.mark.parametrize("problems", [[], [Problem("TC_EXIT_CODE", "Process exited with code 1")]])
def test_no_verdict_when_nothing_matches(problems):
    assert classify_problems(problems, rules(("disk", "agent_disk", "infra"))) is None
