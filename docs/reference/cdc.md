# Change data capture: PostgreSQL (E11-2), MySQL and SQL Server (E38-2)

A change-data-capture source reads the inserts, updates and deletes of one table since the last run and hands them to the sink as rows of the table's columns plus `_op` (`insert`, `update` or `delete`). Apply them with a keyed sink:

```yaml
sink:
  connector: postgresql
  config:
    url: secret://vault/warehouse/url
    table: public.orders
    keys: [id]
    deletes: { column: _op, value: delete }
```

All three sources share these rules:

- **Whole transactions, in commit order.** A run never ends inside a transaction. With `max_changes` (default 10,000) a run stops at the first commit at or past the limit; the next run goes on from there.
- **At least once.** The source's position is the run's checkpoint, saved only after the sink has committed. A crash in between delivers the same transactions again, which the keyed sink applies again with the same result.
- **A key change** is a delete of the old key and an insert of the new one.
- **No initial copy.** Copy the table once with the plain `postgresql`, `mysql` or `sqlserver` source, then follow it.
- `PLAT-CDC-001` settings or a server that is not set up, `-002` a value that does not fit its column, `-003` changes that cannot be followed (including a position the server no longer has), `-004` an unreadable stream.

## PostgreSQL: `postgresql_cdc`

Logical replication through a slot (`slot`, `publication`, `create`). The slot keeps WAL until a run acknowledges it. See the connector reference for the settings.

## MySQL: `mysql_cdc`

```yaml
source:
  connector: mysql_cdc
  config:
    url: secret://vault/shop/replica-url
    table: shop.orders
```

| Setting | Meaning |
| --- | --- |
| `url` | An account with `REPLICATION SLAVE` and `REPLICATION CLIENT` (and `SELECT` for the first copy). TLS as for the `mysql` source. |
| `table` | `database.table`. |
| `server_id` | The id the reader registers with, unique among the server's replicas. Default: derived from the table, between 1,000,000 and 2,000,000,000. Two pipelines on the same table need their own. |
| `max_changes`, `batch_size` | As above; changes per batch (default 8192). |

The reader reads the binary log like a replica, without waiting at its end, from `file:position` (the checkpoint). The first run records the end of the log and reads nothing.

The server must log row images with column names: `binlog_format=ROW` and `binlog_row_image=FULL` (the defaults) and `binlog_row_metadata=FULL`. Compressed transactions (`binlog_transaction_compression=ON`) and partial JSON updates (`binlog_row_value_options=PARTIAL_JSON`) are refused. Integer columns arrive as 64-bit integers, `FLOAT` and `DOUBLE` as numbers, everything else (decimals, dates, text, JSON) as text; cast in the pipeline for other types.

Nothing is held on the server, so the server's binary log retention (`binlog_expire_logs_seconds`) must be longer than the gap between runs. A checkpoint whose log file was purged stops the run with `PLAT-CDC-003`: copy the table again and clear the pipeline's checkpoint. If the column list changes, the run stops before the first transaction with the new list, and the next run reads on with it.

Tested against MySQL 8.4 in CI and MariaDB 10.11.

## SQL Server: `sqlserver_cdc`

```yaml
source:
  connector: sqlserver_cdc
  config:
    url: secret://vault/erp/url
    database: erp
    table: dbo.orders
```

| Setting | Meaning |
| --- | --- |
| `url` | Connection string, as for the `sqlserver` source. |
| `database` | The database, when the connection string names none. |
| `table` | `schema.table` (default schema `dbo`). |
| `capture_instance` | Default `<schema>_<table>`; letters, digits and `_`. |
| `create` | Default true: enable capture for the database (`sys.sp_cdc_enable_db`, needs `sysadmin`) and the table (`sys.sp_cdc_enable_table`, needs `db_owner`) when it is off. Set false when a DBA manages capture. |
| `max_changes`, `batch_size` | As above. |

The source reads SQL Server's own change tables, which SQL Server Agent fills a few seconds after each commit, from the log sequence number (LSN) after the checkpoint to the newest captured. The first run reads everything the capture still holds. The capture's cleanup job removes old changes (three days by default): a checkpoint older than what is left stops the run with `PLAT-CDC-003`. The captured column list is fixed when capture is enabled; to follow a new column, create a new capture instance and point `capture_instance` at it.

Integer and `bit` columns arrive as 64-bit integers, `real` and `float` as numbers, everything else as text.

## Not done

- No initial snapshot inside the CDC source.
- One table per pipeline.
- MySQL: GTID positions are not used (a file and position are), so a failover to another server needs a new copy.
- SQL Server: net changes (`supports_net_changes`) are not used; every change is delivered.
