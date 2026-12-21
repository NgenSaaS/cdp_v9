#!/usr/bin/env python3
"""Enforce the workspace dependency direction (E0-3, ADR-0001 narrow core).

Each crate may depend only on the internal crates listed for it. A new internal
edge needs a deliberate change here, reviewed like an architecture change.
"""
import json
import subprocess
import sys

ALLOWED = {
    "platform-core": set(),
    "pipeline-model": {"platform-core"},
    "transformation": {"platform-core", "pipeline-model"},
    "data-batch": {"platform-core", "transformation"},
    "connectors": {"platform-core", "data-batch"},
    "state": {"platform-core"},
    "lakehouse": {"platform-core", "data-batch"},
    "governance": {"platform-core", "pipeline-model", "transformation", "data-batch"},
    "planner": {"platform-core", "pipeline-model", "transformation", "connectors"},
    "executor-api": {"platform-core", "planner", "data-batch"},
    "executor-native": {"platform-core", "pipeline-model", "transformation", "data-batch",
                        "planner", "executor-api"},
    # Control plane (E9): registry, scheduler and queue on PostgreSQL.
    "control": {"platform-core", "pipeline-model", "connectors"},
    "kettle": {"platform-core", "pipeline-model"},
    # Optional analytical engine (ADR-0006): reuses the native row operators.
    "executor-datafusion": {"platform-core", "pipeline-model", "transformation", "data-batch",
                            "planner", "executor-native"},
    # Streaming engine (E11-5): compiles a pipeline to SQL for RisingWave.
    "executor-risingwave": {"platform-core", "pipeline-model", "connectors"},
    "control-plane": {"platform-core", "pipeline-model", "governance", "state"},
    "pipeline-cli": None,  # application: may use any crate
    # The vector writer (E29) reaches the platform only through its HTTP API: no platform crate.
    "vector-writer": set(),
}

meta = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--no-deps", "--format-version", "1"]))
members = {p["name"] for p in meta["packages"]}
errors = []
for package in meta["packages"]:
    name = package["name"]
    if name not in ALLOWED:
        errors.append(f"{name}: not listed in scripts/check-deps.py")
        continue
    allowed = ALLOWED[name]
    for dep in package["dependencies"]:
        if dep["name"] in members and dep.get("kind") in (None, "normal"):
            if allowed is not None and dep["name"] not in allowed:
                errors.append(f"{name} -> {dep['name']} is not an allowed dependency")
if errors:
    print("\n".join(errors))
    sys.exit(1)
print(f"dependency direction ok ({len(members)} crates)")
