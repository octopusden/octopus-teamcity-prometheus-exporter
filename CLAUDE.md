# CLAUDE.md

Guidance for Claude Code when working in this repository. The terms it uses are defined in
[CONTEXT.md](CONTEXT.md).

## What this is

A Prometheus exporter that polls the TeamCity REST API and exposes build health as metrics.
`app/main.py` makes the TeamCity calls and sets the metrics; `app/failure_cause.py` decides why a
build failed and makes no network calls. Both are packaged as a Docker image (`python:3.12-slim`,
port 8000). Tests in `tests/` cover `teamcity_failed_build` with its labels and
`teamcity_build_configuration_skip`: see "Verifying a change".

## Run locally

```bash
pip install -r requirements.txt
export TEAMCITY_URL=https://teamcity.example.com TEAMCITY_TOKEN=... \
       TEAMCITY_TEMPLATE_IDS=tmplA,tmplB JDK_PROJECT_ID=SomeProject
python app/main.py          # metrics on :8000/metrics
```
The four variables above are required. The process raises at startup if any is missing.
Use `LOG_FORMAT=text` for readable local logs (the default is `json`).

## Verifying a change

Run the tests first. They need no TeamCity, and CI runs them on every push:

```bash
pip install -r requirements-dev.txt
python -m pytest
```

They don't cover the other metrics, and this repo provides no TeamCity instance to test against:
use one your token can read.

```bash
python -m py_compile app/main.py app/failure_cause.py
(cd app && python -c "import main")      # reads env and defaults; starts nothing without TeamCity
# then run against TeamCity (see Run locally) and read what is exposed:
curl -s localhost:8000/metrics | grep '^teamcity_'
```
Every loop starts immediately, but the full loop can take many minutes on a large server.
Wait for that loop's "Sleeping for ... seconds" log line (the probe logs "Probe succeeded" or
"Probe failed" instead) before concluding a series is missing.
For a change to one update path, the quickest check is to call its update function with
`_tc_get_json` mocked and read the result with `prometheus_client`'s exposition output.

## Threads (all daemon; the main thread only sleeps)

| Loop | Interval env (default) | Sets |
|---|---|---|
| full metrics | `SCRAPE_INTERVAL` (84600) | JDK distribution, total configs, status, duration, project chain duration |
| status | `STATUS_SCRAPE_INTERVAL` (1800) | status, then skip verdicts |
| known-answer probe | `PROBE_INTERVAL` (900), `PROBE_TEMPLATE_ID` (`CDRelease`), `PROBE_TIMEOUT` (60) | `teamcity_exporter_probe_success_total` |
| failed builds | `FAILED_BUILDS_SCRAPE_INTERVAL` (86400) | `teamcity_failed_build` |

The failed-builds loop is effectively always on. `RECIPES_PROJECT_ID` falls back to
`PARENT_PROJECT_ID`, which falls back to `JDK_PROJECT_ID`.

**Set `PROBE_TEMPLATE_ID` for every deployment.** The default `CDRelease` is one specific
template; on a server without it the probe never succeeds, and that looks exactly like
stale data. The probe also goes through the HTTP retries (`REQUEST_RETRIES`), so with the
defaults one probe can take about 3 × `PROBE_TIMEOUT` (about 3 minutes) before it fails.

Other env vars:
- HTTP: `REQUEST_TIMEOUT` (600), `REQUEST_RETRIES` (2; retries on timeout/connection only),
  `PAGE_SIZE` (100).
- Failed-builds scope: `META_RUNNER_IDS`, `EXCLUDE_PROJECT_IDS`, `WINDOW_DAYS` (7),
  `BUILDS_CHUNK_HOURS` (24), `FAILED_BUILDS_CHUNK_COUNT`, `MAX_WORKERS` (8),
  `BUILD_STEP_PATTERNS` ("Build & Publish,Publish").
- Failure causes: `FAILURE_CAUSE_RULES`, see "Failure causes".
- Skip verdicts: `COMPONENTS_REGISTRY_URL`, `COMPONENTS_REGISTRY_TEMPLATE_IDS` (both unset: off),
  `COMPONENTS_REGISTRY_TIMEOUT` (60), `COMPONENT_NAME_PARAMETER` (`COMPONENT_NAME`), see "Skip verdicts".
- Chain duration: `START_PROJECT_CHAIN`, `STOP_PROJECT_CHAIN`.

Every default can be overridden through the environment, so check the deployment's values
before reasoning about timing. All are defined near the top of `app/main.py`. Read them there
rather than trusting README.md, which is partly out of date.

## Metrics are a public contract

Downstream alert rules and dashboards select these names and labels. Renaming or removing a
metric or label, or changing its value semantics, is a **breaking change**: say so in the
PR and the release notes.

| Metric | Labels | Value |
|---|---|---|
| `teamcity_last_build_status` | build_type_name, template_id, build_type_id, build_url | 1 success, 0 failure, -1 other/none |
| `teamcity_build_configuration_skip` | template_id, build_type_id, reason | 1 when the status should not be counted for that reason, else 0 |
| `teamcity_last_build_duration_seconds` | same as `teamcity_last_build_status` | only set when the last build succeeded |
| `teamcity_project_duration_seconds` | projectId, project_url, project_name, finished_number | chain duration |
| `teamcity_total_build_configurations` | — | count |
| `teamcity_jdk_build_configurations` | jdk_version | count per `env.JAVA_HOME` value (or a sentinel such as `not_set`) |
| `teamcity_failed_build` | build_type_id, build_type_name, project_name, branch, build_url, meta_runner_ids, cause, owner | 1 per currently failing (config, branch); replaced on each completed cycle (see below) |
| `teamcity_exporter_probe_success_total` | — | counter; stops increasing when the exporter can't get correct answers from TeamCity |

Gotchas:
- Which gauges are cleared:
  - `teamcity_failed_build` is cleared and rebuilt only when a failed-builds cycle gets past
    candidate enumeration and the recovery checks. A cycle that is skipped (no meta-runner
    ids resolved) or that raises before that point keeps the previous series.
  - `teamcity_jdk_build_configurations` is cleared and rebuilt in each full cycle that
    fetches the config list, so a JDK version that disappears drops out.
    `teamcity_total_build_configurations` is recomputed in the same step.
  - `teamcity_last_build_status`, `teamcity_last_build_duration_seconds` and
    `teamcity_project_duration_seconds` are never cleared: removed configs keep their last
    value until restart.
- `meta_runner_ids="<attribution-error>"` on `teamcity_failed_build` means a TeamCity lookup
  failed during the recovery or step check. The series is kept (value 1) but the failure is
  not confirmed to be at a monitored step.
- `cause` and `owner` can change while a build stays red, for example after a rule change or once
  a log can be read. That starts a new series, so count distinct `build_type_id` and `branch`
  when a query looks back over time.
- `finished_number` makes `teamcity_project_duration_seconds` grow one series per chain run.
- Archived projects and `EXCLUDE_PROJECT_IDS` subtrees, by update path:
  - Status, duration, project duration and JDK metrics: both are filtered. If the archived
    or excluded lookup fails, the whole cycle is skipped and the previous values stay.
  - Failed builds: the excluded subtree is filtered, and a failure to resolve it skips the
    cycle. If the archived-projects lookup fails, that cycle runs **without** archived
    filtering.
  - Known-answer probe: no filtering. It counts a success whenever `PROBE_TEMPLATE_ID` has
    an active config, even one under an excluded subtree.
  - An excluded project id that returns 404 (gone, renamed or mistyped) is logged and
    ignored. The cycle continues without it.
- Loops update metrics while they collect, then sleep for their interval (900s to 86400s by
  default). So a scrape in the middle of a cycle can see a mix of old and new values, and a
  cleared gauge is briefly empty: `teamcity_jdk_build_configurations` has no series while the
  JDK versions are being fetched. Don't rely on sub-minute freshness or on a cycle being atomic.

## Skip verdicts

`teamcity_build_configuration_skip` says which statuses a success rate should leave out. It covers the
templates in `COMPONENTS_REGISTRY_TEMPLATE_IDS`; they must also be in `TEAMCITY_TEMPLATE_IDS`.

| `reason` | 1 when |
|---|---|
| `component_archived` | the component in `COMPONENT_NAME_PARAMETER` is archived in the Components Registry |
| `version_unsupported` | the last build failed and the registry marks its version (build number `<component>:<version>`) as escrow `UNSUPPORTED` |
| `configuration_inactive` | the configuration was seen before and is now paused, deleted or archived in TeamCity |

- At most one reason is 1. All three are always written, so a query over a time window sees a verdict end.
- The verdicts are set after all statuses. A registry failure keeps the previous ones and never touches
  the statuses. After a restart there are none until the registry answers.
- Use the same time window on both sides, longer than the scrape interval:

```promql
last_over_time(teamcity_last_build_status{template_id="T"}[31m])
  unless on(template_id, build_type_id)
(last_over_time(teamcity_build_configuration_skip{template_id="T"}[31m]) == 1)
```

## Failure causes

`FAILURE_CAUSE_RULES` is a JSON list. The first matching rule wins, so put user rules before
tooling rules:

```json
[{"match": "no space left on device", "cause": "agent_disk", "owner": "infra"}]
```

- `match` is a Python regular expression that ignores case and matches anywhere in the text.
  `cause` is a `snake_case` name. `owner` is `user`, `tooling` or `infra`.
- A missing or invalid setting is logged as an error, and the exporter runs without rules.
- The first match decides: problem text against the rules, problem type (`tests` and
  `compilation`, both `user`), main error of the failed step in the log, last lines of that step.
  Otherwise both labels are `unknown`.
- Only the first failed step is read, never the whole log: errors elsewhere are often unrelated.
- The log is downloaded only when TeamCity's problems don't decide, so the token must be allowed to
  download build logs. Without that, those builds stay `unknown` and a warning is logged.
- A verdict is kept in memory while the build is red. One that failed on an error is tried again in
  the next cycle.
- Keep real rules in the deployment settings, because this repository is public.

## CI / release

- `.github/workflows/test.yml`: every push and pull request runs the tests.
- `.github/workflows/on-push.yml`: every push builds `ghcr.io/octopusden/octopus-teamcity-prometheus-exporter:<branch>`.
- `.github/workflows/on-release.yml`: publishing a GitHub release builds `:<tag>` and `:latest`.
- Release tags follow `release-X.Y.Z` (semver).
- Both workflows use the shared `octopusden/octopus-base` docker workflow.

## Conventions

- Branch names describe the change (e.g. `add-queue-metric`).
- Releases use semver: a new metric, field or env var is minor; a fix is patch; a rename or
  removal is major.

- Commit messages: one imperative sentence describing the behaviour change.
- This repository is public. Keep code, comments, commits and docs free of
  organisation-specific hostnames, project names and credentials.
