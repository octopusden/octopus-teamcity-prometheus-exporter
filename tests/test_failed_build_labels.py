"""teamcity_failed_build end to end, against a fake TeamCity served over HTTP."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pytest
from prometheus_client import REGISTRY

import main
from failure_cause import parse_rules

EXIT_CODE = ("TC_EXIT_CODE", "Process exited with code 1 (Step: Build (Gradle))")
DISK_LOG = "\n".join([
    "[10:00:00]E: Step 1/1: Build (Gradle) (5s)",
    "[10:00:01]E:\t [Step 1/1] write failed: no space left on device \u2716",
    "[10:00:02]E:\t [Step 1/1] Step Build (Gradle) failed",
])
RULES = [
    {"match": "release check failed", "cause": "release_check", "owner": "user"},
    {"match": "no space left on device", "cause": "agent_disk", "owner": "infra"},
]


class FakeTeamCity:
    """One build configuration, 'Demo_Build', whose latest build on the default branch is ``build``."""

    def __init__(self):
        self.log = DISK_LOG
        self.log_status = 200
        self.dropped_log_connections = 0
        self.log_requests = []
        self.latest_build_status = 200
        self.failed_step = "RUNNER_1"
        self.set_build(1, EXIT_CODE)

    def set_build(self, build_id, *problems, status="FAILURE"):
        self.build = {
            "id": build_id, "status": status, "buildTypeId": "Demo_Build", "defaultBranch": True,
            "finishDate": "20260101T100000+0000",
            "problemOccurrences": {"problemOccurrence": [
                {"type": p[0], "details": p[1], "muted": len(p) > 2} for p in problems
            ]},
        }

    def respond(self, path, query, headers):
        if headers.get("Authorization") != main.HEADERS["Authorization"]:
            return 401, "text/plain", ""
        if path == "/downloadBuildLog.html":
            self.log_requests.append(query["buildId"][0])
            return self.log_status, "text/plain", self.log
        if path == "/app/rest/buildTypes":
            return self._json({"buildType": [{
                "id": "Demo_Build", "name": "Build", "projectName": "Demo", "webUrl": "http://tc/demo",
                "steps": {"step": [{"id": "RUNNER_1", "name": "Build", "type": "DemoRunner"}]},
            }]})
        if path == "/app/rest/projects":
            return self._json({"project": []})
        if path.endswith("/resulting-properties"):
            return self._json({"property": [
                {"name": f"teamcity.build.step.status.{self.failed_step}", "value": "failure"},
            ]})
        if path == "/app/rest/builds":
            if "count:1" in query["locator"][0]:
                return self._json({"build": [self.build]}, self.latest_build_status)
            return self._json({"build": [
                {k: self.build[k] for k in ("id", "buildTypeId", "finishDate")}
            ]})
        return 404, "text/plain", ""

    @staticmethod
    def _json(body, status=200):
        return status, "application/json", json.dumps(body)


@pytest.fixture
def teamcity(monkeypatch):
    fake = FakeTeamCity()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            if url.path == "/downloadBuildLog.html" and fake.dropped_log_connections:
                fake.dropped_log_connections -= 1
                self.close_connection = True
                return
            status, content_type, body = fake.respond(url.path, parse_qs(url.query), self.headers)
            payload = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    monkeypatch.setattr(main, "TEAMCITY_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(main, "PARENT_PROJECT_ID", "Demo")
    monkeypatch.setattr(main, "EXCLUDE_PROJECT_IDS", [])
    monkeypatch.setattr(main, "WINDOW_DAYS", 1)
    monkeypatch.setattr(main, "REQUEST_RETRIES", 0)
    monkeypatch.setattr(main, "FAILURE_CAUSE_RULES", parse_rules(json.dumps(RULES)))
    main.FAILED_BUILD_GAUGE.clear()
    main._VERDICTS_BY_BUILD_ID.clear()
    yield fake
    server.shutdown()
    server.server_close()


def run_cycle():
    """Run one failed-builds cycle; return (cause, owner) of every exposed series."""
    main.update_failed_build_metrics(["DemoRunner"])
    return [
        (s.labels["cause"], s.labels["owner"])
        for metric in REGISTRY.collect() if metric.name == "teamcity_failed_build"
        for s in metric.samples
    ]


def test_problem_text_decides_without_reading_the_log(teamcity):
    teamcity.set_build(1, EXIT_CODE, ("TC_SERVICE_MESSAGE", "Release check failed: demo 1.0"))
    assert run_cycle() == [("release_check", "user")]
    assert teamcity.log_requests == []


def test_log_decides_when_the_problem_text_says_nothing(teamcity):
    assert run_cycle() == [("agent_disk", "infra")]


def test_unmatched_failure_is_exposed_as_unknown(teamcity):
    teamcity.log = "nothing useful"
    assert run_cycle() == [("unknown", "unknown")]


def test_muted_problem_is_not_the_cause(teamcity):
    teamcity.set_build(1, EXIT_CODE, ("TC_FAILED_TESTS", "1 failed test detected", "muted"))
    assert run_cycle() == [("agent_disk", "infra")]


@pytest.mark.parametrize("log", [DISK_LOG, "nothing useful"])
def test_each_log_is_read_once(teamcity, log):
    teamcity.log = log
    assert run_cycle() == run_cycle()
    assert teamcity.log_requests == ["1"]


def test_new_build_is_classified_again(teamcity):
    run_cycle()
    teamcity.set_build(2, ("TC_FAILED_TESTS", "1 failed test detected"))
    assert run_cycle() == [("tests", "user")]


@pytest.mark.parametrize("status", [403, 500])
def test_unreadable_log_gives_unknown_and_is_tried_again(teamcity, status):
    teamcity.log_status = status
    assert run_cycle() == [("unknown", "unknown")]
    teamcity.log_status = 200
    assert run_cycle() == [("agent_disk", "infra")]


def test_dropped_connection_is_retried_within_the_cycle(teamcity, monkeypatch):
    monkeypatch.setattr(main, "REQUEST_RETRIES", 1)
    monkeypatch.setattr(main.time, "sleep", lambda seconds: None)
    teamcity.dropped_log_connections = 1
    assert run_cycle() == [("agent_disk", "infra")]


def test_classification_error_keeps_the_build(teamcity, monkeypatch):
    def broken(*args):
        raise RuntimeError("boom")

    monkeypatch.setattr(main, "classify_problems", broken)
    assert run_cycle() == [("unknown", "unknown")]


def test_known_cause_survives_a_failed_latest_build_lookup(teamcity):
    run_cycle()
    teamcity.latest_build_status = 500
    assert run_cycle() == [("agent_disk", "infra")]


def test_failed_latest_build_lookup_of_a_new_build_gives_unknown(teamcity):
    teamcity.latest_build_status = 500
    assert run_cycle() == [("unknown", "unknown")]


def test_recovered_build_is_forgotten(teamcity):
    run_cycle()
    teamcity.set_build(2, status="SUCCESS")
    assert run_cycle() == []
    assert main._VERDICTS_BY_BUILD_ID == {}


def test_log_is_not_read_for_a_build_that_is_not_exposed(teamcity):
    teamcity.failed_step = "RUNNER_99"
    assert run_cycle() == []
    assert teamcity.log_requests == []


def test_log_is_not_read_without_rules(teamcity, monkeypatch):
    monkeypatch.setattr(main, "FAILURE_CAUSE_RULES", [])
    assert run_cycle() == [("unknown", "unknown")]
    assert teamcity.log_requests == []


@pytest.mark.parametrize("raw", [None, "not json"])
def test_missing_or_invalid_setting_means_no_rules(raw):
    assert main.load_failure_cause_rules(raw) == []
