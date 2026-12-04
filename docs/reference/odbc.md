# ODBC connector: type maps and limitations

`connector: odbc` reaches any database with an ODBC driver. It is built for Oracle, Db2 and SAP HANA. The pilot's legacy sources use it.

## Build and drivers

The connector is in builds made with `--features odbc`, which links the unixODBC driver manager. The container image is built that way. A build without the feature rejects an ODBC pipeline with `PLAT-ODBC-003`.

The database vendor supplies the driver:

| Database | Driver | Connection string, for example |
|---|---|---|
| Oracle | Oracle Instant Client ODBC | `Driver={Oracle 19 ODBC driver};Dbq=//db:2484/ORCL;Uid=..;Pwd=..` (TCPS listener) |
| Db2 | IBM Data Server Driver for ODBC and CLI | `Driver={IBM DB2 ODBC DRIVER};Hostname=db;Port=50001;Database=SALES;Security=SSL;Uid=..;Pwd=..` |
| SAP HANA | SAP HANA client (`HDBODBC`) | `Driver={HDBODBC};ServerNode=hana:30015;encrypt=true;Uid=..;Pwd=..` |

Give the connection string as a `secret://` reference. Its `Pwd` or `Password` value is registered, so it never appears in logs or evidence.

## TLS

The driver handles TLS. For a remote host, the connector refuses a connection string that:

- turns TLS or certificate checks off: `sslmode=disable|allow|prefer`, `Encrypt=no|optional`, `TrustServerCertificate=yes` or `SSLVERIFY=0`;
- uses the Db2 driver without `Security=SSL`;
- uses the HANA driver without `encrypt=true`;
- uses the PostgreSQL driver without `sslmode=verify-full` or `verify-ca`.

Oracle sets TLS in the listener address or `tnsnames.ora` (TCPS), where the connector can't see it, so check it in the DSN. Like the other connectors, `CDP_ALLOW_INSECURE_TLS=1` lifts the check for development.

## Source

The settings are the same as for the other databases:

- `table` or `query`;
- `columns`;
- `batch_size`;
- `incremental: {column, after, lookback}`.

The connector also adds two settings:

- `column_types`: sets the platform type of a column. Use `text`, `int`, `float`, `bool`, `date`, `timestamp`, `timestamptz` (a UTC wall time), `binary` or `decimal(p,s)`.
- `max_text_bytes`: the largest text or binary value read (default 65,536 bytes). Long `CLOB` or `BLOB` values need a larger figure.

The incremental cursor is bound with the column's own SQL type, so the driver converts it whatever the session's date or number format. The lookback is subtracted before the query is sent, so no database-specific date arithmetic is used.

### Type map

| ODBC type (as the driver reports it) | Platform type | Notes |
|---|---|---|
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | int64 | |
| `BIT` | boolean | psqlODBC needs `BoolsAsChar=0` |
| `REAL`, `FLOAT`, `DOUBLE` | float64 | Oracle `BINARY_DOUBLE` and `FLOAT(126)` |
| `DECIMAL`/`NUMERIC(p,s)`, p ≤ 38 | decimal(38,s) | Fetched as text, so exact |
| `NUMERIC(p,-n)` (Oracle) | decimal(38,0) | Whole numbers |
| `NUMBER` with no precision (Oracle), p > 38, Db2 `DECFLOAT` | text | Every digit kept; use `column_types` for a decimal |
| `DATE` | date32 | Oracle reports `DATE` as a timestamp, because it carries a time |
| `TIMESTAMP(n)` | timestamp (µs) | Oracle `DATE`, HANA `SECONDDATE`, Db2 `TIMESTAMP(12)` (truncated to µs) |
| `TIME` | text | |
| Character types, `CLOB`, `NCLOB`, XML, GUID | text | |
| `BINARY`, `VARBINARY`, `BLOB` | binary | |
| Time-zoned timestamps, intervals, vendor types | text | Use `column_types: {c: timestamptz}` when the value is UTC |

Some drivers report an unconstrained numeric with a fixed precision and scale, which can lose digits. psqlODBC has a setting for this, and HANA's floating `DECIMAL` may be reported with precision 34. Set `column_types` for these columns.

## Sink

`mode: append` (the default) or `mode: replace`. Rows are inserted with array-bound parameters in one transaction, and a failed load commits nothing.

The ODBC sink doesn't upsert (`PLAT-ODBC-002`). Load into a staging table and let the database run `MERGE`, or write through the `postgresql`, `mysql` or `sqlserver` connector.

## Errors

Driver messages for data exceptions (SQLSTATE class 22) and constraint violations (class 23) quote the offending value. The connector replaces them with the SQLSTATE and a value-free message.

## Tests

- **Unit tests:** the Oracle, Db2 and HANA type maps, connection-string parsing and the TLS policy are covered by unit tests in `connectors::odbc_io`.
- **Integration tests:** the transport is tested end to end through psqlODBC against the PostgreSQL service in `docker compose --profile it`, in `apps/pipeline-cli/tests/odbc.rs`.
- **Pending:** the vendor databases themselves are tested in the pilot's environment.
