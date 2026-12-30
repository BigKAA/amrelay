#!/usr/bin/env python3
"""Generate the Keep fork formatter fixtures for the amrelay conformance test.

The script runs INSIDE the keep-test-runner image with a Keep fork checkout
as the working directory (tools/gen-fixtures.sh wraps the docker run):

    docker run --rm --entrypoint sh -e SKIP_DOCKER=true -e PYTHONPATH=/src \
        -v <fork-checkout>:/src:ro -v <amrelay-repo>:/work -w /src \
        keep-test-runner:latest \
        -c "python /work/tools/gen_fixtures.py \
            /work/internal/keep/testdata/fork_formatter_fixtures.json"

It imports PrometheusProvider from the fork checkout on PYTHONPATH, formats
a fixed set of Alertmanager WEBHOOK alerts through
PrometheusProvider._format_alert, and writes one JSON document:

    {
      "fork_commit": <git HEAD of the fork checkout>,
      "dto_fields": [
        {
          "name": <AlertDto attribute name>,
          "alias": <only present when the model sets one>,
          "default": <null when the runtime attribute can be None, otherwise
                      {"kind": "always-set" | <type name>, "value": ...}>,
          "raw_string_ok": <true when the declared type validates the raw
                            string "qa"; false when it does not and the
                            runtime attribute cannot be None; null when it
                            does not and the runtime attribute CAN be None>
        }
      ],
      "cases": [
        {
          "name": <case name>,
          "input": <webhook alert>,
          "output": <AlertDto serialized with by_alias, all fields, JSON mode>,
          "nondeterministic": [<DTO field names that carry random values>]
        }
      ],
      "skipped": [{"name": <case name>, "error": <why it could not run>}]
    }

Case inputs use the per-alert status STRING "firing" on purpose: the
formatter pops the status key and the Alertmanager API v2 status OBJECT
would end up unmapped in the DTO payload.

raw_string_ok records whether a top-level label value of that name could
survive the generic endpoint's pydantic validation. The endpoint parses
every payload entry into AlertDto, and the fork's setattr loop writes raw
label values into declared fields WITHOUT validation, so the endpoint's
parse is the only check a colliding label value ever passes. The marker
validates the declared TYPE only, through a one-field probe model
(pydantic.create_model plus parse_obj), deliberately not through the
field's own or the model's validators: those are fork-internal behavior
the relay cannot reproduce. The three states:

  - true:  "qa" validates through the field's outer type; a label of this
    name may legally reach the endpoint as a top-level key (as long as the
    name is not suppressed by one of the builder sets).
  - false: "qa" fails validation AND the field's default marker is not null
    (the attribute cannot be None, so the fork's setattr loop never writes
    labels into it; the marker still pins the type fact).
  - null:  "qa" fails validation AND the field's default marker is null
    (the attribute can be None, so the fork WOULD write a raw label value
    into it): exactly the deliberate-divergence class of url and
    description_format. amrelay must suppress such a field, and null marks
    "not raw-string-safe, safe only through suppression".

Cases whose output carries random values (no alertname and no UUID id -> a
random uuid4 for id, name and description) are kept and marked with
"nondeterministic"; the Go conformance test skips exactly those fields.
Cases where the fork formatter itself fails are recorded under "skipped"
with the error text; they pin the incompatibility instead of hiding it.
"""

import copy
import json
import os
import subprocess
import sys

OUTPUT_PATH = (
    sys.argv[1]
    if len(sys.argv) > 1
    else "internal/keep/testdata/fork_formatter_fixtures.json"
)


def fork_commit():
    """Return the git HEAD of the fork checkout this run imports from.

    The wrapper resolves the commit on the host (the checkout may be a git
    worktree whose .git file points at a host path that does not exist
    inside the container, and the image carries no git binary) and passes
    it through the FORK_COMMIT environment variable. The in-container
    fallbacks below cover a direct manual run.
    """
    from_env = os.environ.get("FORK_COMMIT", "").strip()
    if from_env:
        return from_env
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except OSError:
        pass
    # Fallback without a git binary: read .git/HEAD and the ref it names,
    # then packed-refs. All paths are relative to the current directory.
    try:
        with open(os.path.join(".git", "HEAD"), encoding="utf-8") as handle:
            head = handle.read().strip()
        if head.startswith("ref: "):
            ref = head[5:]
            loose = os.path.join(".git", ref)
            if os.path.exists(loose):
                with open(loose, encoding="utf-8") as handle:
                    return handle.read().strip()
            packed = os.path.join(".git", "packed-refs")
            if os.path.exists(packed):
                with open(packed, encoding="utf-8") as handle:
                    for line in handle:
                        parts = line.split()
                        if len(parts) == 2 and parts[1] == ref:
                            return parts[0]
        return head
    except OSError:
        return "unknown"


def alert(**kwargs):
    """One Alertmanager webhook alert with the fixed firing status string."""
    base = {
        "status": "firing",
        "startsAt": "2026-03-01T10:00:00Z",
        "endsAt": "0001-01-01T00:00:00Z",
        "generatorURL": "http://am.example:9093/graph?g0.expr=alert",
        "fingerprint": "fp-" + kwargs.get("labels", {}).get("alertname", "x").lower(),
    }
    base.update(kwargs)
    return base


# Every case is (name, webhook alert, [nondeterministic DTO field names]).
# The list mirrors the plan: plain, severity/service, environment,
# annotations of all kinds, no annotations, id, receiver and unknown extra
# fields, severity variants, with/without times, mixed-case label names and
# labels named instance/job/service.
CASES = [
    (
        "plain",
        alert(labels={"alertname": "PlainAlert", "instance": "web-1"},
              annotations={"summary": "cpu above 90%"},
              endsAt="2026-03-01T11:00:00Z"),
        [],
    ),
    (
        "severity-critical-service",
        alert(labels={"alertname": "BillingDown", "severity": "critical",
                      "service": "billing"},
              annotations={"summary": "billing is down"},
              generatorURL="http://am.example:9093/graph?g0.expr=billing"),
        [],
    ),
    (
        "environment-production",
        alert(labels={"alertname": "EnvAlert", "environment": "production"},
              annotations={"summary": "env alert"}),
        [],
    ),
    (
        "annotations-all-kinds",
        alert(labels={"alertname": "Annotated"},
              annotations={
                  "description": "full description text",
                  "summary": "short summary",
                  "runbook_url": "https://runbooks.example/annotated",
                  "team_note": "check the dashboards",
              }),
        [],
    ),
    (
        "no-annotations",
        alert(labels={"alertname": "Naked", "instance": "host-1"},
              endsAt="2026-03-01T12:00:00Z"),
        [],
    ),
    (
        # The formatter reads alert["id"] but never pops it, and the
        # AlertDto constructor receives id explicitly plus **alert: a
        # duplicate keyword argument. Recorded under "skipped" if Python
        # rejects it; the fixture file is the ground truth either way.
        "id-uuid",
        {"id": "0b3cbb7c-3301-4d5f-93a5-7d03c9a7db5a",
         "labels": {"alertname": "WithID"},
         "status": "firing",
         "fingerprint": "fp-withid"},
        [],
    ),
    (
        "receivers-and-extra",
        alert(labels={"alertname": "WithExtras"},
              annotations={"summary": "with extras"},
              receivers=[{"name": "slack"}],
              unknown_field="surprise"),
        [],
    ),
    (
        "severity-warning",
        alert(labels={"alertname": "WarnAlert", "severity": "warning"}),
        [],
    ),
    (
        "severity-info",
        alert(labels={"alertname": "InfoAlert", "severity": "info"}),
        [],
    ),
    (
        "severity-low",
        alert(labels={"alertname": "LowAlert", "severity": "low"}),
        [],
    ),
    (
        "severity-high",
        alert(labels={"alertname": "HighAlert", "severity": "high"}),
        [],
    ),
    (
        "severity-error",
        alert(labels={"alertname": "ErrorAlert", "severity": "error"}),
        [],
    ),
    (
        "severity-unknown",
        alert(labels={"alertname": "UnknownSevAlert", "severity": "banana"}),
        [],
    ),
    (
        # No startsAt/endsAt/generatorURL at all: the payload stays empty.
        "no-times",
        {"labels": {"alertname": "NoTimes"},
         "status": "firing",
         "fingerprint": "fp-notimes"},
        [],
    ),
    (
        "starts-at-only",
        {"labels": {"alertname": "StartedOnly"},
         "status": "firing",
         "startsAt": "2026-03-01T10:00:00Z",
         "fingerprint": "fp-startedonly"},
        [],
    ),
    (
        "generator-url-only",
        {"labels": {"alertname": "GeneratorOnly"},
         "status": "firing",
         "generatorURL": "http://am.example:9093/graph?g0.expr=alert",
         "fingerprint": "fp-generatoronly"},
        [],
    ),
    (
        "mixed-case-labels",
        alert(labels={"alertname": "MixedCase", "Team": "platform",
                      "Instance": "host-7"},
              annotations={"Summary": "capital summary"}),
        [],
    ),
    (
        "label-instance-job-service",
        alert(labels={"alertname": "CommonLabels", "instance": "i-1",
                      "job": "my-job", "service": "svc-a"}),
        [],
    ),
    (
        # No alertname and no id: the formatter falls back to a random
        # uuid4 for id, name and description. The fingerprint stays
        # deterministic because the input carries one. The Go test skips
        # the listed fields for this case.
        "no-alertname",
        alert(labels={"severity": "info"}),
        ["id", "name", "description"],
    ),
    (
        # A capital-D Description key is NOT popped by the formatter (the
        # pop is case-sensitive): it stays in the lowercased annotations.
        "capital-description",
        alert(labels={"alertname": "CapitalDesc"},
              annotations={"Description": "capital description",
                           "summary": "small summary"}),
        [],
    ),
    # Labels colliding with AlertDto attribute names after lowercasing, one
    # key per case so the per-key expectation stays explicit. Python
    # attribute lookup is case-sensitive: lastreceived and sourcelabels
    # never match an attribute and the setattr loop adds them as extras,
    # while comments_count and enriched_fields match attributes with a
    # non-null default and are skipped. url and description_format match
    # attributes with a None default: the fork writes the raw label value
    # into the validated fields through setattr (amrelay suppresses them -
    # the generic endpoint validates these fields and would reject the
    # batch).
    (
        "label-collision-lastreceived",
        alert(labels={"alertname": "CollisionLastReceived",
                      "LastReceived": "qa-lastreceived-value"}),
        [],
    ),
    (
        "label-collision-sourcelabels",
        alert(labels={"alertname": "CollisionSourceLabels",
                      "SourceLabels": "qa-sourcelabels-value"}),
        [],
    ),
    (
        "label-collision-comments-count",
        alert(labels={"alertname": "CollisionCommentsCount",
                      "Comments_Count": "42"}),
        [],
    ),
    (
        "label-collision-url",
        alert(labels={"alertname": "CollisionURL",
                      "url": "qa-url-value"}),
        [],
    ),
    (
        "label-collision-comments-count-lowercase",
        alert(labels={"alertname": "CollisionCommentsCountLower",
                      "comments_count": "42"}),
        [],
    ),
    (
        "label-collision-enriched-fields",
        alert(labels={"alertname": "CollisionEnrichedFields",
                      "enriched_fields": "qa-enriched-value"}),
        [],
    ),
    (
        "label-collision-description-format",
        alert(labels={"alertname": "CollisionDescriptionFormat",
                      "description_format": "qa-format-value"}),
        [],
    ),
    (
        # incident is an unsuppressed declared string field: the fork's
        # setattr loop writes the raw label value into the declared field
        # (the attribute exists and is None) and amrelay emits the same key
        # as a top-level extra, so both agree on "incident". raw_string_ok
        # for the incident field pins that the endpoint's pydantic
        # validation accepts this.
        "label-collision-incident",
        alert(labels={"alertname": "CollisionIncident",
                      "incident": "qa-incident-value"}),
        [],
    ),
]


def serialize_dto(dto):
    """Serialize one AlertDto with by_alias, all fields, JSON mode."""
    if hasattr(dto, "model_dump_json"):  # pydantic v2
        return json.loads(dto.model_dump_json(by_alias=True))
    return json.loads(dto.json(by_alias=True))  # pydantic v1


def jsonable(value):
    """Return a JSON-serializable rendering of a field default."""
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        return str(value)


def default_marker(default):
    """Render a static default as a JSON-able marker: null for None."""
    if default is None:
        return None
    return {"kind": type(default).__name__, "value": jsonable(default)}


# The raw string the raw_string_ok probe validates through every field's
# outer type (see the module docstring for the decision).
RAW_STRING_PROBE_VALUE = "qa"


def raw_string_ok_marker(field_type, default_is_none):
    """Render the raw_string_ok marker for one AlertDto field type.

    See the module docstring for the decision and the three states. The
    probe validates the raw string through the declared type only, on a
    one-field model, so the field's own and the model's validators (fork
    internals the relay cannot reproduce) never influence the marker.
    """
    import pydantic

    probe = pydantic.create_model("RawStringProbe", value=(field_type, ...))
    try:
        if hasattr(probe, "model_validate"):  # pydantic v2
            probe.model_validate({"value": RAW_STRING_PROBE_VALUE})
        else:  # pydantic v1
            probe.parse_obj({"value": RAW_STRING_PROBE_VALUE})
        return True
    except pydantic.ValidationError:
        return None if default_is_none else False


def field_entry(name, alias, default, raw_string_ok):
    """One dto_fields entry: name, optional alias, default marker, raw_string_ok."""
    entry = {"name": name}
    if alias and alias != name:
        entry["alias"] = alias
    entry["default"] = default
    entry["raw_string_ok"] = raw_string_ok
    return entry


def dto_fields_section(alert_dto_cls):
    """Describe every AlertDto model field for the Go reserved-set derivation.

    Each entry carries the attribute name, the alias when the model sets one,
    the default rendered as a JSON-able marker: null when the runtime
    attribute can be None (the fork's setattr loop overwrites it), and any
    non-null marker when it cannot - {"kind": "always-set", "value": null}
    for a field without a static default (required or default_factory) and
    {"kind": <type name>, "value": <json-able>} otherwise - and the
    raw_string_ok marker (see the module docstring).
    """
    model_fields = getattr(alert_dto_cls, "model_fields", None)
    entries = []
    if model_fields is not None:  # pydantic v2
        from pydantic_core import PydanticUndefined  # imported lazily, v2 only

        for name, info in model_fields.items():
            default = info.default
            if default is PydanticUndefined:
                default = {"kind": "always-set", "value": None}
                default_is_none = False
            else:
                default = default_marker(default)
                default_is_none = default is None
            entries.append(field_entry(
                name, info.alias, default,
                raw_string_ok_marker(info.annotation, default_is_none)))
        return entries
    # pydantic v1: the field dict is __fields__, aliases always materialize.
    for name, field in alert_dto_cls.__fields__.items():
        if field.required:
            default = {"kind": "always-set", "value": None}
            default_is_none = False
        else:
            default = default_marker(field.default)
            default_is_none = default is None
        entries.append(field_entry(
            name, field.alias, default,
            raw_string_ok_marker(field.outer_type_, default_is_none)))
    return entries


def main():
    from keep.api.models.alert import AlertDto
    from keep.providers.prometheus_provider.prometheus_provider import (
        PrometheusProvider,
    )

    cases = []
    skipped = []
    for name, webhook_alert, nondeterministic in CASES:
        try:
            # The formatter pops keys from the alert dict in place, so it
            # formats a deep copy and serializes the pristine input.
            dtos = PrometheusProvider._format_alert(
                {"alerts": [copy.deepcopy(webhook_alert)]}
            )
            if len(dtos) != 1:
                skipped.append({
                    "name": name,
                    "error": "formatter returned %d DTOs, want 1" % len(dtos),
                })
                continue
            case = {
                "name": name,
                "input": webhook_alert,
                "output": serialize_dto(dtos[0]),
            }
            if nondeterministic:
                case["nondeterministic"] = nondeterministic
            cases.append(case)
        except Exception as exc:  # noqa: BLE001 - pin any formatter failure
            skipped.append({"name": name, "error": "%s: %s" % (type(exc).__name__, exc)})

    document = {
        "fork_commit": fork_commit(),
        "dto_fields": dto_fields_section(AlertDto),
        "cases": cases,
        "skipped": skipped,
    }
    directory = os.path.dirname(OUTPUT_PATH)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(OUTPUT_PATH, "w", encoding="utf-8") as handle:
        json.dump(document, handle, indent=2, ensure_ascii=True)
        handle.write("\n")
    print("wrote %s: %d cases, %d skipped, fork_commit=%s" % (
        OUTPUT_PATH, len(cases), len(skipped), document["fork_commit"]))
    for entry in skipped:
        print("skipped %s: %s" % (entry["name"], entry["error"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
