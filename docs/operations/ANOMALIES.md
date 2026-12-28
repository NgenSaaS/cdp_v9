# Data-quality anomalies (E38-5)

Rules catch what you knew to check. Anomalies catch the rest: each dataset a pipeline writes is
compared with its own last runs, with nothing to set up.

| Kind | When it is reported |
| --- | --- |
| **Rows written** (`volume`) | The rows a run wrote are outside the median of the dataset's last 30 runs, plus or minus four robust deviations (1.4826 times the median absolute deviation, at least a tenth of the median). |
| **Nulls** (`nulls`) | A column's share of nulls rose above its median over the last runs plus four robust deviations, and by at least five percentage points. A fall is not reported. |
| **Late** (`late`) | The dataset has not been written for more than three times its usual gap between writes, and at least an hour. Checked by the scheduler about once a minute; reported once per last write. |

- **Five runs first.** Nothing is judged until a dataset has five earlier runs.
- **Where it is recorded.** Each run records the nulls it wrote in each column with the dataset's
  run in the catalog. An empty CSV field is an empty string, not a null.
- **Where you see it.** Anomalies are on the **Data quality** page (*Unusual runs*). Operators
  mark them **Seen**. They are also served by `GET /v1/quality/anomalies` (`open=true` for those
  not yet seen) and `POST /v1/quality/anomalies/{id}/ack` (audited `anomaly.ack`).
- **What an anomaly holds.** The value seen, the expected range, and the run that wrote the
  dataset.
- **Scope.** A client sees only its own anomalies.
