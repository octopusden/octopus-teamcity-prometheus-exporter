# octopus-teamcity-prometheus-exporter

This exporter is used to retrieve the build status from **TeamCity** for builds that inherit from specific templates and exclude paused.

## Environment Variables

The following environment variables **must** be set when running the exporter:

| Variable                | Description                                   |
|-------------------------|-----------------------------------------------|
| `TEAMCITY_TOKEN`        | Token for connecting to TeamCity              |
| `TEAMCITY_URL`          | URL of the TeamCity instance                  |
| `TEAMCITY_TEMPLATE_IDS` | List of template IDs whose builds are processed |

Optional:

| Variable        | Description                                                      |
|-----------------|------------------------------------------------------------------|
| `LOG_LEVEL`     | Set needed level for logging (number or name), default INFO (20) |
| `LOG_FORMAT`    | Logging output format: `json` (default) or `text`                |
| `METRICS_PORT`     | Set needed port for scrape metrics. default 8000                 |
| `SCRAPE_INTERVAL`     | Set needed interval scrape. default 6000                         |
| `PROBE_TEMPLATE_ID`   | Template whose active build configurations the probe checks for. default `CDRelease` |
| `PROBE_INTERVAL`      | Seconds between probes. default 900                              |
| `PROBE_TIMEOUT`       | HTTP timeout in seconds for a probe request. default 60          |
| `EXCLUDE_PROJECT_IDS` | Comma-separated project ids whose whole subtree, including subprojects, is excluded from all metrics |
| `COMPONENTS_REGISTRY_URL` | Components Registry URL. Together with the next variable turns on `teamcity_build_configuration_skip`. default empty (off) |
| `COMPONENTS_REGISTRY_TEMPLATE_IDS` | Comma-separated template ids to check in the registry; each must also be in `TEAMCITY_TEMPLATE_IDS`. default empty (off) |
| `COMPONENTS_REGISTRY_TIMEOUT` | HTTP timeout in seconds for a registry request. default 60 |
| `COMPONENT_NAME_PARAMETER` | Build configuration parameter that holds the component name. default `COMPONENT_NAME` |
| `FAILURE_CAUSE_RULES` | JSON list of rules that set `cause` and `owner` on `teamcity_failed_build`, see [Failed builds](#failed-builds). Without it, only failed tests and compilation errors get a cause |

## Logging

Logging is configured through [octopus-oc-corelibs-logging](https://github.com/octopusden/octopus-oc-corelibs-logging)
(`oc-logging`, structlog-based). Every record carries the level, the message, a UTC timestamp
and the calling function name:

```json
{"level": "info", "message": "Start teamcity exporter", "timestamp": "2025-10-09 15:05:43", "func_name": "<module>"}
```

Records coming from third-party libraries (`urllib3`, `requests`) are rendered in the same
one-line format and carry an extra `logger` field with the library logger name. This matters for
log collectors: a bare, multi-line library message gets merged into the preceding record and
breaks JSON parsing on ingest.

```json
{"level": "debug", "message": "Starting new HTTPS connection (1): teamcity.example.com:443", "timestamp": "2025-10-09 15:05:43", "func_name": "_new_conn", "logger": "urllib3.connectionpool"}
```

## Metric Format

The exporter outputs Prometheus metrics in the following format:

```text
teamcity_last_build_status{
  template_id="<< ID template name >>",
  build_type_id="<< ID of the build being checked >>",
  build_type_name="<< name of the specific build >>",
  build_url="<< build URL >>"
} << build result >>
```

### Possible build result values

| Value | Status               |
|----------|-------------------|
| `1`      | Successful build|
| `0`      | Failed build|
| `-1`     | No results |

## Failed builds

`teamcity_failed_build` has one series, with value 1, for each build configuration and branch that
is currently failing at a monitored step:

```text
teamcity_failed_build{
  build_type_id="<< ID of the build configuration >>",
  build_type_name="<< its name >>",
  project_name="<< name of its project >>",
  branch="<< branch >>",
  build_url="<< build configuration URL for that branch >>",
  meta_runner_ids="<< meta-runners or build step that failed >>",
  cause="<< why it failed >>",
  owner="<< user, tooling, infra or unknown >>"
} 1
```

`cause` and `owner` come from the rules in `FAILURE_CAUSE_RULES`. The first matching rule wins:

```json
[
  {"match": "could not find artifact", "cause": "missing_dependency", "owner": "user"},
  {"match": "no space left on device", "cause": "agent_disk", "owner": "infra"}
]
```

- `match` is a Python regular expression. It ignores case and can match anywhere in the text.
- `cause` is a short name in `snake_case`. `owner` is `user`, `tooling` or `infra`.
- Rules are checked against TeamCity's build problems first, then against the failed step in the
  build log. The token needs permission to download build logs for the second part.
- Failed tests and compilation errors need no rule: they get `cause="tests"` or
  `cause="compilation"`, with `owner="user"`.
- A failure that matches nothing gets `unknown` for both labels.

## Probe

The build metrics above are refreshed in background loops, and a loop that fails keeps serving the
last values it had. An expired token, lost permissions or a full Prometheus disk therefore leave
`up` at 1 and the series in place while the numbers stop being true.

To make that visible, the exporter asks TeamCity a question with a known answer every
`PROBE_INTERVAL` seconds, starting at startup: does template `PROBE_TEMPLATE_ID` have at least one
active build configuration? The counter below increases only when the answer is yes. An error, a
timeout, or an empty answer leave it unchanged and are logged.

```text
teamcity_exporter_probe_success_total << number of successful probes since the exporter started >>
```

Alert when it stops increasing, and when it is missing:

```promql
increase(teamcity_exporter_probe_success_total[45m]) == 0
or absent_over_time(teamcity_exporter_probe_success_total[30m])
```
