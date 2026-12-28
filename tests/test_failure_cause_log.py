import json

import pytest

from failure_cause import FailedStep, Verdict, classify_log, parse_rules, read_failed_step


def rule(match, cause="some_cause", owner="infra"):
    return {"match": match, "cause": cause, "owner": owner}


def verdict_for(lines, *rules):
    return classify_log(read_failed_step(lines), parse_rules(json.dumps(rules)))


def failed_step(*body, number=2, name="Build (Gradle)"):
    """Log lines of a failed top-level step, with the lines TeamCity adds around the output."""
    return [
        f"[10:00:00]E: Step {number}/9: {name} (5s)",
        *(f"[10:00:01] :\t [Step {number}/9] {line}" for line in body),
        f"[10:00:02]W:\t [Step {number}/9] Process exited with code 1",
        f"[10:00:02]E:\t [Step {number}/9] Process exited with code 1 (Step: {name})",
        f"[10:00:02]E:\t [Step {number}/9] Step {name} failed",
    ]


def test_main_error_is_the_named_goal_when_the_exception_has_no_message():
    step = read_failed_step(failed_step(
        "[ERROR] Failed to execute goal com.acme:license-maven-plugin:1.2:check on project x: no license",
        "Caused by: org.apache.maven.plugin.MojoExecutionException:",
    ))
    assert "license-maven-plugin" in step.main_error


def test_main_error_is_the_deepest_cause_with_a_message():
    step = read_failed_step(failed_step(
        "* What went wrong:",
        "Execution failed for task ':publish'.",
        "* Exception is:",
        "org.gradle.api.GradleException: Publishing failed",
        "Caused by: java.lang.IllegalStateException: wrapper",
        "Caused by: java.net.SocketException: Broken pipe",
    ))
    assert step.main_error == "java.net.SocketException: Broken pipe"


def test_exceptions_logged_before_the_failure_was_announced_are_not_the_main_error():
    step = read_failed_step(failed_step(
        "Caused by: java.net.ConnectException: Connection refused: registry.example.com",
        "[ERROR] Failed to execute goal enforcer:enforce on project demo: wrong Maven version",
    ))
    assert "wrong Maven version" in step.main_error


def test_main_error_includes_the_reason_gradle_prints_under_the_failed_task():
    step = read_failed_step(failed_step(
        "* What went wrong:",
        "Execution failed for task ':image'.",
        "> no space left on device",
        "",
        "* Try:",
        "> Run with --info",
    ))
    assert step.main_error == "Execution failed for task ':image'. > no space left on device"


def test_scanner_fatal_error_beats_an_earlier_analyzer_complaint():
    step = read_failed_step(failed_step(
        "ERROR: Failed to parse tsconfig /w/tsconfig.json: Error: No inputs were found",
        "ERROR: Error during SonarScanner execution",
        "ERROR: CE Task finished abnormally with status: FAILED",
        "ERROR: ",
        "ERROR: Re-run SonarScanner using the -X switch",
    ))
    assert step.main_error == "CE Task finished abnormally with status: FAILED"


def test_teamcity_service_message_warning_is_not_the_main_error():
    step = read_failed_step(failed_step(
        "Error processing service message: Missing attributes: value",
        "ERROR: Analysis rejected",
    ))
    assert step.main_error == "Analysis rejected"


def test_nested_blocks_of_the_failed_step_are_read():
    lines = [
        "[10:00:00]E: Step 7/9: Build (Gradle) (5s)",
        "[10:00:01]E:\t [Step 7/9] Gradle failure report",
        "[10:00:01]E:\t\t [Gradle failure report] * What went wrong:",
        "[10:00:01]E:\t\t [Gradle failure report] Task 'scan' not found in root project 'demo'.",
        "[10:00:01]E:\t [Step 7/9] Step Build (Gradle) failed",
    ]
    assert read_failed_step(lines).main_error == "Task 'scan' not found in root project 'demo'."


def test_useful_line_is_found_when_the_main_error_is_too_general():
    lines = failed_step(
        "/usr/bin/python3.9: No such file or directory",
        "* What went wrong:",
        "Execution failed for task ':docs'.",
        "> Process 'command '/bin/bash'' finished with non-zero exit value 1",
    )
    assert "/bin/bash" in read_failed_step(lines).main_error
    assert verdict_for(lines, rule("python3.9: No such file", "agent_tools")) == Verdict("agent_tools", "infra")


def test_long_stack_trace_does_not_push_the_useful_line_out():
    frames = [f"\tat java.base/com.acme.Task$Inner.<init>(Task.java:{n})" for n in range(500)]
    lines = failed_step("python3.9: No such file or directory", *frames, "\t... 19 more")
    assert verdict_for(lines, rule("python3.9: No such file")) is not None


@pytest.mark.parametrize("frame", [
    "    at org.apache.maven.cli.MavenCli.main (MavenCli.java:192)",
    "    at jdk.internal.reflect.NativeMethodAccessorImpl.invoke0 (Native Method)",
    "    at com.sun.proxy.$Proxy32.load (Unknown Source)",
    "[ERROR] \tat com.acme.Task.run(Task.java:12)",
    "[ERROR]     at com.acme.TaskKt.run (Task.kt:12)",
    "[ERROR] \t... 25 more",
])
def test_long_maven_stack_trace_does_not_push_the_useful_line_out(frame):
    lines = failed_step("python3.9: No such file or directory", *[frame] * 60)
    assert verdict_for(lines, rule("python3.9: No such file")) is not None


@pytest.mark.parametrize("line", [
    "at startup (attempt 3) the disk was full",
    "at registry.example.com (port 443) the connection was refused",
    "[ERROR] at least one module failed (see above)",
    "[ERROR] ... 3 tests skipped",
])
def test_text_that_only_resembles_a_stack_frame_is_kept(line):
    assert line in read_failed_step(failed_step(line)).last_lines


def test_maven_closing_summary_does_not_push_the_useful_line_out():
    lines = failed_step(
        "Could not connect to database",
        "[Maven Watcher] ",
        "[INFO] ------------------------------------------------------------------------",
        "[INFO] Reactor Summary for demo-parent 1.0:",
        "[INFO] ",
        "[INFO] demo-parent ........................................ SUCCESS [  7.287 s]",
        "[INFO] a module name too long for the dots of the summary FAILURE [01:02 min]",
        *(f"[INFO] demo-module-{n} .............................. SKIPPED" for n in range(60)),
        "[INFO] BUILD FAILURE",
        "[INFO] Total time:  29.349 s",
        "[INFO] Finished at: 2026-01-01T10:00:00Z",
        "[Maven Watcher] done writing report",
        "[ERROR] Failed to execute goal com.acme:demo-plugin:1.0:generate on project demo: exit code 11",
        "[ERROR] ",
        "[ERROR] Re-run Maven using the -X switch to enable full debug logging.",
        "[ERROR] For more information about the errors and possible solutions, please read:",
        "[ERROR] [Help 1] http://example.com/MojoExecutionException",
        "[ERROR] After correcting the problems, you can resume the build with the command",
        "[ERROR]   mvn <args> -rf :demo",
    )
    assert read_failed_step(lines).last_lines == (
        "Could not connect to database",
        "[ERROR] Failed to execute goal com.acme:demo-plugin:1.0:generate on project demo: exit code 11",
    )


@pytest.mark.parametrize("line", [
    "[INFO] QUALITY GATE STATUS: FAILED - View details on https://example.com",
    "[ERROR] After correcting the clock the server refused the token",
    "[INFO] login FAILURE for user demo",
])
def test_maven_output_outside_the_closing_summary_is_kept(line):
    assert line in read_failed_step(failed_step(line)).last_lines


def test_main_error_is_checked_before_the_last_lines():
    lines = failed_step(
        "connection timeout, retrying",
        "[ERROR] Failed to execute goal enforcer:enforce on project demo: wrong Maven version",
    )
    timeout_first = [rule("timeout", "network", "infra"), rule("wrong Maven version", "setup", "user")]
    assert verdict_for(lines, *timeout_first) == Verdict("setup", "user")


def test_lines_far_from_the_end_of_the_step_are_ignored():
    lines = failed_step("no space left on device", *(f"line {n}" for n in range(1000)))
    assert verdict_for(lines, rule("no space left")) is None


def test_errors_of_other_steps_are_ignored():
    lines = [
        "[09:59:00] : Step 1/9: Resolve (Maven) (1s)",
        "[09:59:01] :\t [Step 1/9] Caused by: java.net.ConnectException: Connection refused",
        *failed_step("something odd happened"),
        "[10:00:03] : Step 3/9: Report (Maven) (1s)",
        "[10:00:04] :\t [Step 3/9] Connection refused",
    ]
    assert verdict_for(lines, rule("connection refused")) is None


def test_first_failed_step_wins_over_a_later_cleanup_failure():
    lines = [
        *failed_step("quota exceeded", number=2, name="Create stand (Command Line)"),
        *failed_step("Caused by: java.net.UnknownHostException: stand.example.com",
                     number=3, name="Collect logs (Ant)"),
    ]
    rules = [rule("UnknownHostException", "network"), rule("quota exceeded", "quota")]
    assert verdict_for(lines, *rules) == Verdict("quota", "infra")


def test_step_that_only_logged_an_error_does_not_hide_the_failed_one():
    lines = [
        "[09:59:00]E: Step 1/9: Resolve (Maven) (1s)",
        "[09:59:01]E:\t [Step 1/9] connection refused, using the cache",
        "[09:59:01] :\t [Step 1/9] Process exited with code 0",
        *failed_step("quota exceeded"),
    ]
    rules = [rule("connection refused", "network"), rule("quota exceeded", "quota")]
    assert verdict_for(lines, *rules) == Verdict("quota", "infra")


def test_step_marked_red_is_used_when_no_step_is_reported_as_failed():
    lines = ["[10:00:00]E: Step 1/1: Build (Maven) (1s)", "[10:00:01]E:\t [Step 1/1] quota exceeded"]
    assert verdict_for(lines, rule("quota exceeded")) is not None


def test_lines_teamcity_writes_after_the_last_step_are_ignored():
    lines = [
        "[10:00:00]E: Step 1/1: Build (Maven) (1s)",
        "[10:00:01]E:\t [Step 1/1] something odd happened",
        "[10:00:02]W: Publishing artifacts",
        "[10:00:02]W:\t [Publishing artifacts] Artifacts path 'report' not found",
    ]
    assert verdict_for(lines, rule("not found")) is None


@pytest.mark.parametrize("name", ["Sonar scan (Maven)", "Run sonar (Private recipe 'sonar') / Run (Ant)"])
def test_step_name_is_not_matched(name):
    lines = failed_step(
        "Step 1/2: Run sonar (Command Line)",
        "Starting: bash gradlew -Dsonar.host.url=https://sonar.example.com build",
        f"Error message: Step {name} failed",
        name=name,
    )
    assert verdict_for(lines, rule("sonar")) is None


def test_continuation_lines_without_a_timestamp_belong_to_the_step():
    lines = failed_step("first line of a message")
    lines.insert(2, "no space left on device")
    assert verdict_for(lines, rule("no space left")) is not None


@pytest.mark.parametrize("lines", [
    [],
    ["[10:00:00] : Step 1/1: Build (Maven) (1s)", "[10:00:01] :\t [Step 1/1] no space left on device"],
])
def test_log_without_a_failed_step_gives_no_verdict(lines):
    assert read_failed_step(lines) == FailedStep("", ())
    assert verdict_for(lines, rule("no space left")) is None


def test_reading_stops_once_the_failed_step_is_over():
    def log():
        yield from failed_step("quota exceeded")
        yield "[10:00:03] : Step 3/9: Report (Maven) (1s)"
        raise AssertionError("read past the failed step")

    assert "quota exceeded" in read_failed_step(log()).last_lines
