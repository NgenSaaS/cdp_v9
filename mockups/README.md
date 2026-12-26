# Console mockups

Screenshots of the current console (`pipeline-cli serve`, address `/console`), taken in headless Chrome against a scratch database with seeded pipelines and runs. They are real renderings of the shipped UI, not designs for something not yet built. Data is sample data.

| File | View |
|---|---|
| 01-sign-in | Sign-in with a pasted API or OIDC access token |
| 02-sign-in-refused | A wrong token is refused with a message |
| 03-runs | Runs list (filter by pipeline, state badges) |
| 04-run-backfill-with-log | A backfill run: range, run log, diagnosis, timings, evidence |
| 05-run-failing-and-retrying | A run that failed its first attempt and is queued to retry, with the error |
| 06-run-succeeded-with-evidence | A normal run with its evidence |
| 07-pipelines | Registered pipelines |
| 08-pipeline-detail-backfill-and-plan | Run now, Backfill form, plan graph, runs, versions, document |
| 09-datasets | Catalog of datasets |
| 10-dataset-lineage | A dataset's upstream and downstream graph |
| 11 to 13 | Browser sign-in with the organisation account (OIDC): the button, the signed-in view, and a refused sign-in. Tested against a local mock identity provider only |
| 14-evidence-report | The evidence report that the run page embeds in a sandboxed frame (the frame itself does not paint in headless screenshots) |

Not in the console today: creating or editing a pipeline (register through the CLI or `POST /v1/pipelines`), user and role administration, and a dashboard of metrics (use `/metrics` with Prometheus).


**The full console, as built (32 pages):** see `console/index.html`. It supersedes the table above for the pages it covers; the earlier pictures stay for reference.
