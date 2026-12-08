# Mapepire protocol reference

nf-jdbc-bridge speaks the Mapepire protocol: newline-delimited JSON, one request per line on the bridge's standard input and one reply per line on its standard output. This page lists every request and field, including the fields and requests this fork adds to upstream Mapepire. The [README](../README.md) explains how to start the bridge and walks through a first query.

## Fields on every message

Every request carries these fields:

| Field | Type | Meaning |
|---|---|---|
| `id` | string | Chosen by the client and returned in the reply. The bridge runs requests on separate threads, so replies can arrive out of order; keep ids unique. |
| `type` | string | The request type, from the tables below. |

Every reply carries these fields:

| Field | Type | Meaning |
|---|---|---|
| `id` | string | The `id` of the request this reply answers. |
| `success` | boolean | `true` only if the request succeeded. Treat a missing value as a failure. |
| `execution_time` | number | Time spent on the request, in milliseconds. |

A failed reply also carries these fields:

| Field | Type | Meaning |
|---|---|---|
| `error` | string | A description of the error. |
| `sql_state` | string | The SQLSTATE, when the driver reported one. |
| `sql_rc` | number | The driver's SQL error code, when it reported one. |
| `cancelled` | boolean | Fork addition. `true` when a `cancel` request stopped the statement. |
| `timed_out` | boolean | Fork addition. `true` when the statement's `timeout` stopped it. pgjdbc reports both cases as SQLSTATE 57014 and jt400 as HY008, so these two fields tell them apart. |

## Connection requests

| Type | Input fields | Output fields |
|---|---|---|
| `connect` | See the next table. Connecting again closes the existing connection first. | `job`: the server job on IBM i, `null` elsewhere |
| `ping` | | `alive`: the bridge is responsive<br>`db_alive`: a database connection is open |
| `getversion` | | `version`, `build_date` |
| `dbinfo` | | Fork addition. What the driver's `DatabaseMetaData` says, each `null` when the driver cannot say: `product`, `product_version`, `driver`, `driver_version`, `user`, `schema` and `catalog` (where unqualified names resolve), `quote` (the identifier quote), `unquoted_case` (`upper`, `lower` or `mixed`), `schemas_in_tables`, `catalogs_in_tables`, `catalog_separator`, `transactions`, `read_only`, and the comma-separated lists `keywords`, `numeric_functions`, `string_functions` and `time_functions` |
| `exit` | | Replies, then exits at once without waiting for running requests. |

Every SQL, catalog and transaction request sent before a successful `connect` fails with `Not connected`.

`connect` takes these fields:

| Field | Default | Meaning |
|---|---|---|
| `url` | none | Fork addition. The JDBC URL. Required on every database except Db2 for i; without it, the bridge connects to IBM i as upstream does. Single mode only. |
| `driver` | none | Fork addition. A driver class to load, for an old driver that does not register itself. Single mode only. |
| `user`, `password` | none | Fork addition. The credentials for `url`. Single mode only. The bridge masks `password` in its trace. |
| `exact_numbers` | `false` | Fork addition. Sends DECIMAL and NUMERIC values as decimal strings that keep their scale (`"10.10"`), and integers outside ±(2^53−1) as strings. Other numbers stay JSON numbers. |
| `props` | none | Driver properties as one string, `name=value;name=value`. |
| `application` | none | The application name that the database sees. |
| `read_only` | `false` | Fork addition. Ask the driver to make the connection read-only with `setReadOnly(true)`. Best effort: the reply's `read_only` says whether the driver took it, because many drivers ignore it and some refuse it once connected. |
| `technique` | `tcp` | IBM i only. `cli` uses the native IBM i connection when the bridge runs on IBM i. |

In daemon mode the bridge refuses a `connect` that carries `url`, `driver`, `user` or `password`. It reads the URL from the `mapepire.jdbc.url` system property and the driver from `mapepire.jdbc.driver`, and it signs on with the credentials the client authenticated with.

## SQL requests

| Type | Input fields | Output fields |
|---|---|---|
| `sql` | `sql`, `rows`, `terse`, `timeout` | `metadata`, `data`, `is_done`, `has_results`, `update_count` |
| `prepare_sql` | `sql`, `terse` | `metadata`, with `metadata.parameters` describing each parameter marker |
| `prepare_sql_execute` | `sql`, `parameters`, `rows`, `terse`, `timeout` | `metadata`, `data`, `is_done`, `has_results`, `update_count`, `parameter_count`, `output_parms` |
| `execute` | `cont_id` (the id of a `prepare_sql` or `prepare_sql_execute`), `parameters`, `rows`, `timeout` | Same as `prepare_sql_execute` |
| `sqlmore` | `cont_id`, `rows` | `data`, `is_done` |
| `sqlclose` | `cont_id` | |
| `cancel` | `cont_id` (the id of a running `sql`, `prepare_sql_execute` or `execute`) | Fork addition. `running`: the target was in flight<br>`executing`: its statement had started |

The input fields mean:

| Field | Default | Meaning |
|---|---|---|
| `sql` | none | The SQL statement. |
| `parameters` | none | Values for the parameter markers, in order. An array of arrays runs the statement as a batch. Send decimals as strings, because a JSON number may already have lost precision. |
| `rows` | 1000 | The most rows to return in this reply. |
| `terse` | `false` | Return each row as an array instead of an object keyed by column name. The setting on the original request also applies to its `sqlmore` replies. |
| `timeout` | none | Fork addition. Whole seconds before the driver cancels the statement. |
| `cont_id` | none | The id of an earlier request. To page the latest run of a prepared statement, use the id of the `prepare_sql` or `prepare_sql_execute`, not the id of the `execute`. |

The output fields mean:

| Field | Meaning |
|---|---|
| `metadata.columns` | One entry per column: `name`, `label`, `type` (the driver's type name), `jdbc_type` (fork addition, the `java.sql.Types` code), `precision`, `scale`, `display_size`, `nullable`. |
| `data` | The rows. |
| `is_done` | `true` when there are no more rows to fetch. |
| `has_results` | `true` when the statement returned a result set. |
| `update_count` | Rows changed by an INSERT, UPDATE or DELETE, or `-1`. |
| `parameter_count` | The number of parameter markers in the statement. |
| `output_parms` | The values of OUT and INOUT parameters after a `CALL`. |

A `cancel` for a request that has already finished succeeds with `running: false`. The cancelled request itself fails with `cancelled: true`.

## Catalog requests

Fork addition. `catalog` reads the driver's `DatabaseMetaData` and replies in the shape of an `sql` reply, so `sqlmore` pages it.

| Field | Meaning |
|---|---|
| `kind` | `schemas`, `catalogs`, `tables`, `columns`, `primary_keys` or `foreign_keys`. The last two need `table`; `catalogs` takes no filter. |
| `catalog`, `schema`, `table`, `column` | Filters, with JDBC pattern rules (`%` and `_`) where JDBC allows them. |
| `types` | For `tables`, an array of table types such as `["TABLE","VIEW"]`. |
| `rows`, `terse` | As for `sql`. |

The rows follow the column order of the matching `DatabaseMetaData` method. Drivers differ in the case of the column names (pgjdbc says `table_schem` and jt400 says `TABLE_SCHEM`), so send `terse: true` and read the rows by position.

## Transaction requests

Fork addition. A connection starts with the driver's default, which for JDBC drivers is autocommit on. Every reply to these requests carries `autocommit`, the connection's current setting.

| Type | Input fields |
|---|---|
| `setautocommit` | `autocommit`: `true` or `false` |
| `commit` | |
| `rollback` | |

`commit` and `rollback` run as soon as they arrive, so wait for the reply to the last statement before you send them.

## IBM i requests

These upstream requests need jt400 on the classpath and a Db2 for i connection. On other databases they fail with "the '...' request is only supported on IBM i".

| Type | Input fields | Output fields |
|---|---|---|
| `cl` | `cmd`: a CL command, run in the SQL job | `data`: job log entries |
| `rccl` | `cmd`: a CL command, run in the remote command job | `data`: messages from the command |
| `dove` | `sql`, `run` | `vemetadata`, `vedata`: Visual Explain data |
| `getdbjob` | | `job`: the database job |
| `getrccljob` | | `job`: the remote command job, or an empty string |
| `getcldoc` | `path`: the command's IFS path, such as `/QSYS.LIB/CRTUSRPRF.CMD` | `html`, `uim`: the command's help |
| `getcmdxml` | `path` | `xml`: the command definition, as the QCDRCMDD API returns it in CMDD0200 format |

## Tracing

| Type | Input fields | Output fields |
|---|---|---|
| `setconfig` | `tracelevel`, `tracedest`, `jtopentracelevel`, `jtopentracedest` | The same four fields |
| `gettracedata` | | `tracedata` (HTML), `jtopentracedata` (text) |

Trace levels are `OFF`, `ON` (everything except the data stream), `ERRORS`, `DATASTREAM` (everything) and `INPUT_AND_ERRORS`. Trace destinations are `file` and `in_mem`.

## System properties

| Property | Meaning |
|---|---|
| `mapepire.jdbc.url` | Fork addition. The JDBC URL in daemon mode. |
| `mapepire.jdbc.driver` | Fork addition. The driver class in daemon mode. |
| `codeserver.jdbc.autoconnect` | When a request finds no open connection, reconnect with the settings of the last `connect` instead of failing with `Not connected`. |
| `codeserver.verbose` | Verbose output. |

Set them with `-D` on the `java` command, for example `java -Dcodeserver.verbose=true -cp ...`.

## Behavior on databases other than Db2 for i

- `job` is `null` in every reply.
- The bridge binds parameters with `setObject` and each parameter's `java.sql.Types` code, because a strict driver such as pgjdbc would send a string as `varchar`. A driver that cannot describe its parameters, such as MySQL Connector/J by default, gets each value in its JSON type instead (a number, a boolean or a string), and the `prepare_sql` reply leaves out `parameters`.
- The bridge refuses basic-query-only mode, because it enforces that mode with Db2 for i features.
- NaN and the infinities arrive as the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, on every database.
