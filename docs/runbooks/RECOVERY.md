# Recovery and rollback runbook

1. Stop the affected run through the control-plane adapter or runner process.
2. Inspect the durable sink transaction and last checkpoint; do not advance source progress unless the sink effect is durable.
3. Restore the last compatible checkpoint or lakehouse snapshot.
4. Replay CDC/stream events through the replay guard; duplicate positions are safely ignored.
5. Re-run the quality gate and preserve the resulting audit, lineage, and telemetry evidence.
6. For a deployment rollback, redeploy the prior compatible binary and use only artifacts with matching `platform/v1` contracts.
