"""teamcity_build_configuration_skip, against a fake TeamCity and a fake Components Registry."""

from urllib.parse import unquote

import pytest
import requests
from prometheus_client import REGISTRY

import main

TEMPLATE = "Demo_Template"


class FakeServers:
    def __init__(self):
        self.configs = {}
        self.archived_projects = []
        self.archived_components = set()
        self.unsupported_versions = set()
        self.registry_down = False
        self.versions_down = False
        self.version_requests = []

    def add(self, config_id, component, status, number=None, project="Demo"):
        self.configs[config_id] = {"component": component, "status": status, "number": number, "project": project}

    def teamcity(self, path, params=None, timeout=None):
        if path == "/app/rest/projects":
            return {"project": [{"id": p} for p in self.archived_projects]}
        if path == "/app/rest/builds":
            cfg = self.configs[params["locator"].split(",")[0].removeprefix("buildType:")]
            if cfg["status"] is None:
                return {}
            return {"build": [{"id": 1, "status": cfg["status"], "number": cfg["number"]}]}
        assert path == "/app/rest/buildTypes"
        if "parameters" in params.get("fields", ""):
            return {"buildType": [
                {"id": cid, "parameters": {"property": [{"name": "COMPONENT_NAME", "value": c["component"]}]
                                           if c["component"] else []}}
                for cid, c in self.configs.items()]}
        return {"buildType": [
            {"id": cid, "name": cid, "projectId": c["project"], "webUrl": f"https://tc.example.com/{cid}"}
            for cid, c in self.configs.items()]}

    def registry(self, path):
        if self.registry_down:
            raise requests.ConnectionError("registry is down")
        if path == "/rest/api/2/components":
            return {"components": [{"id": "alive", "archived": False}]
                    + [{"id": c, "archived": True} for c in self.archived_components]}
        self.version_requests.append(path)
        if self.versions_down:
            raise requests.ConnectionError("registry is down")
        component, version = path.removeprefix("/rest/api/2/components/").split("/versions/")
        unsupported = (unquote(component), unquote(version)) in self.unsupported_versions
        return {"escrow": {"generation": "UNSUPPORTED" if unsupported else "AUTO"}}


@pytest.fixture
def servers(monkeypatch):
    fake = FakeServers()
    monkeypatch.setattr(main, "_tc_get_json", fake.teamcity)
    monkeypatch.setattr(main, "_registry_get_json", fake.registry)
    monkeypatch.setattr(main, "excluded_build_type_ids", lambda: set())
    monkeypatch.setattr(main, "TEMPLATE_IDS", [TEMPLATE])
    monkeypatch.setattr(main, "COMPONENTS_REGISTRY_URL", "https://registry.example.com")
    monkeypatch.setattr(main, "COMPONENTS_REGISTRY_TEMPLATE_IDS", [TEMPLATE])
    main._skip_reasons.clear()
    main.BUILD_SKIP_GAUGE.clear()
    main.BUILD_STATUS_GAUGE.clear()
    return fake


def skip(config_id):
    """The reasons set to 1; None when the configuration has no series at all."""
    values = {
        reason: REGISTRY.get_sample_value("teamcity_build_configuration_skip", {
            "template_id": TEMPLATE, "build_type_id": config_id, "reason": reason})
        for reason in main.SKIP_REASONS
    }
    if set(values.values()) == {None}:
        return None
    assert None not in values.values(), "every reason must be written"
    return [reason for reason, value in values.items() if value == 1]


def status(config_id):
    return REGISTRY.get_sample_value("teamcity_last_build_status", {
        "template_id": TEMPLATE, "build_type_id": config_id, "build_type_name": config_id,
        "build_url": f"https://tc.example.com/{config_id}"})


def test_maintained_component_is_written_as_not_skipped(servers):
    servers.add("Red", "alive", "FAILURE", "alive:1.0")
    servers.add("Green", "alive", "SUCCESS", "alive:1.1")
    main.update_build_status_metrics()
    assert skip("Red") == [] and skip("Green") == []


@pytest.mark.parametrize("last_status", ["SUCCESS", "FAILURE", None])
def test_archived_component_is_skipped_whatever_its_status(servers, last_status):
    servers.archived_components = {"old"}
    servers.add("Old", "old", last_status, "old:1.0")
    main.update_build_status_metrics()
    assert skip("Old") == ["component_archived"]


def test_failed_unsupported_version_is_skipped(servers):
    servers.unsupported_versions = {("alive", "1.0/a")}
    servers.add("Red", "alive", "FAILURE", "alive:1.0/a")
    main.update_build_status_metrics()
    assert skip("Red") == ["version_unsupported"]


def test_successful_unsupported_version_still_counts(servers):
    servers.unsupported_versions = {("alive", "1.0")}
    servers.add("Green", "alive", "SUCCESS", "alive:1.0")
    main.update_build_status_metrics()
    assert skip("Green") == []
    assert servers.version_requests == []


def test_verdict_ends_with_the_next_version(servers):
    servers.unsupported_versions = {("alive", "1.0")}
    servers.add("Red", "alive", "FAILURE", "alive:1.0")
    main.update_build_status_metrics()
    servers.add("Red", "alive", "FAILURE", "alive:1.1")
    main.update_build_status_metrics()
    assert skip("Red") == []


@pytest.mark.parametrize("number", ["50", "alive:", ":1.0", None])
def test_build_number_without_a_version_is_not_looked_up(servers, number):
    servers.add("Red", "alive", "FAILURE", number)
    main.update_build_status_metrics()
    assert skip("Red") == []
    assert servers.version_requests == []


def test_configuration_without_a_component_name_counts(servers):
    servers.archived_components = {"old"}
    servers.add("Plain", None, "SUCCESS", "7")
    main.update_build_status_metrics()
    assert skip("Plain") == []


def test_paused_configuration_is_skipped_and_comes_back(servers):
    servers.add("Red", "alive", "FAILURE", "alive:1.0")
    servers.add("Green", "alive", "SUCCESS", "alive:1.0")
    main.update_build_status_metrics()
    paused = servers.configs.pop("Red")
    main.update_build_status_metrics()
    assert skip("Red") == ["configuration_inactive"]
    servers.configs["Red"] = paused
    main.update_build_status_metrics()
    assert skip("Red") == []


@pytest.mark.parametrize("outage", ["registry_down", "versions_down"])
def test_registry_outage_keeps_verdicts_and_statuses_fresh(servers, outage):
    servers.unsupported_versions = {("alive", "1.0")}
    servers.archived_components = {"old"}
    servers.add("Red", "alive", "FAILURE", "alive:1.0")
    servers.add("Old", "old", "FAILURE", "old:1.0")
    servers.add("Green", "alive", "SUCCESS", "alive:1.0")
    main.update_build_status_metrics()
    setattr(servers, outage, True)
    servers.configs["Green"]["status"] = "FAILURE"
    main.update_build_status_metrics()
    assert skip("Red") == ["version_unsupported"]
    assert skip("Old") == ["component_archived"]
    assert skip("Green") == []
    assert status("Green") == 0


def test_off_by_default(servers, monkeypatch):
    monkeypatch.setattr(main, "COMPONENTS_REGISTRY_URL", "")
    servers.add("Red", "alive", "FAILURE", "alive:1.0")
    main.update_build_status_metrics()
    assert skip("Red") is None
    assert status("Red") == 0


def test_unknown_version_is_not_unsupported(monkeypatch):
    response = requests.Response()
    response.status_code = 404
    monkeypatch.setattr(main.requests, "get", lambda *a, **k: response)
    assert main.is_version_unsupported("alive:9.9") is False
