# mapepire-jdbc: notes on the fork

This repository is a private fork of [Mapepire-IBMi/mapepire-server](https://github.com/Mapepire-IBMi/mapepire-server) that lets the server reach any database with a JDBC driver, not only Db2 for i. Normal Form will use it as the bridge for JDBC engines (see Phase 2 of `docs/ROADMAP.md` in the Normal Form repository). The work lives on the `jdbc-generic` branch. `main` is an unchanged mirror of upstream `main`, and the `upstream` remote points at the original repository with pushing disabled.

Every change is additive. A client that never sends the new fields gets exactly the replies it got before, and a server that is never given a JDBC URL connects to IBM i the way it always has.

## Running it against another database

Build with `mvn package` (Java 8 target). Then run the server in single mode with the jar-with-dependencies and the vendor's JDBC driver on the classpath. Use `-cp` rather than `-jar`, because `-jar` ignores the classpath:

```bash
java -cp target/mapepire-server-2.6.0-jar-with-dependencies.jar:postgresql-42.7.4.jar \
  com.github.ibm.mapepire.MapepireServer --single
```

jt400 is not needed off IBM i. The build marks it `provided` because IBM i supplies it, and the server now checks for it before touching any `com.ibm.as400` class. On IBM i nothing changes.

The client then names the database on `connect`:

```json
{"id":"c1","type":"connect","url":"jdbc:postgresql://127.0.0.1:54329/shop","user":"nf_reader","password":"...","exact_numbers":true}
```

The `driver` field names a driver class to load, and is only needed for an old driver that does not register itself through `java.sql.Driver` service loading. The existing `props` field still carries `name=value;name=value` driver properties.

A client can name the URL, driver, user and password only in single mode, where the client is the process that started the server. In daemon mode a remote client could otherwise point the server at any host and make it load any class, so the server reads the URL from the `mapepire.jdbc.url` system property and the driver from `mapepire.jdbc.driver`, signs on with the credentials the client authenticated with, and refuses a `connect` that carries any of these fields.

## What changed in the protocol

| Request or field | What it does |
| --- | --- |
| `connect`: `url`, `driver`, `user`, `password` | Connect through any JDBC driver instead of building `jdbc:as400:` (single mode only, as described above). |
| `connect`: `exact_numbers` (default `false`) | Send DECIMAL and NUMERIC values as plain decimal strings that keep their scale (`"10.10"`, never `10.1` or `"1E+1"`), and integers outside ±(2^53−1) as strings. Other numbers stay JSON numbers. It also applies to output parameters. |
| `jdbc_type` in column and parameter metadata | The `java.sql.Types` code, beside the driver's own `type` name, so one table can map every driver's columns to portable types. |
| `timeout` on `sql`, `prepare_sql_execute` and `execute` | Seconds before the statement is cancelled (`Statement.setQueryTimeout`). A failed reply then carries `timed_out: true`. |
| `cancel` with `cont_id` | Calls `Statement.cancel()` on the statement of the named `sql`, `prepare_sql_execute` or `execute` request. The cancelled request answers with `success: false` and `cancelled: true`. The `cancel` reply carries `running` (whether the target was in flight) and `executing` (whether its statement had started). |
| `catalog` with `kind` | Reads `DatabaseMetaData`: `schemas`, `tables` (with optional `types`), `columns`, `primary_keys` and `foreign_keys` (the last two need `table`). The reply has the shape of an `sql` reply and pages with `sqlmore`. |
| `commit`, `rollback`, `setautocommit` (with `autocommit`) | Transaction control. Every reply carries the connection's `autocommit` setting. |

Two further changes apply to every client because they remove failures rather than change results. First, NaN and the infinities are now sent as the strings `"NaN"`, `"Infinity"` and `"-Infinity"`; before, Gson refused them and the server exited with code 4. Second, the server masks the `password` member of every request line before it traces it, so a `connect` password never reaches the trace that `gettracedata` returns or a trace file.

On a database other than Db2 for i, the IBM i requests (`cl`, `rccl`, `dove`, `getdbjob`, `getrccljob`, `getcldoc` and `getcmdxml`) fail with "the '...' request is only supported on IBM i", and the `job` field in replies is `null`. Off IBM i, parameters are bound with `setObject` and the parameter's `java.sql.Types` code instead of `setString`, because a strict driver such as pgjdbc sends a string as `varchar`, and PostgreSQL has no `integer = varchar` operator. The IBM i path still uses `setString`.

## What works

`scripts/smoke_postgres.py` drives `--single` over real pipes against the PostgreSQL container from Normal Form's `compose.yaml`, sending one request at a time and waiting for its reply. It ran with only the server jar and pgjdbc 42.7.4 on the classpath, and with jt400 added as well; all 50 checks passed both ways. `scripts/smoke_postgres.out.txt` records the run without jt400, with passwords masked. The run covers these behaviors:

- connecting through pgjdbc, and clean failures for `getdbjob` and `cl`;
- `"10.10"` from a `numeric(10,2)`, `"9007199254740993"` from a `bigint`, `"1000"` from `1e3::numeric`, `"NaN"` from a `float8`, and `jdbc_type` on columns and parameters;
- a parameterized `prepare_sql_execute` that binds a decimal, a string, a null and an integer, paged with `sqlmore` over three pages, then re-executed with `execute` and closed with `sqlclose`;
- the old number behavior when `exact_numbers` is left out;
- a one-second `timeout` on `pg_sleep(5)`, a `cancel` of a running statement, a `cancel` sent before its statement started, and a cancel and a timeout on a prepared statement's executions, neither of which carries over to the next execution;
- every `catalog` kind against the seeded `shop` schema, including paging a column list;
- `setautocommit`, `rollback` and `commit` as `nf_writer` on a temporary table, which leaves the shared database unchanged;
- the password never appearing in the trace or in the server's standard error.

The build also passes with `-Dmaven.compiler.release=8`, so the code uses only Java 8 APIs.

## What does not work, or is untested

- **Nothing here has run on IBM i.** No IBM i was reachable from this session. The IBM i connection path is unchanged apart from guards, but `exact_numbers`, `jdbc_type`, `timeout`, `cancel`, `catalog` and the transaction requests have only run against PostgreSQL. jt400 may report timeouts and cancels with other SQLSTATEs, and commit and rollback on Db2 for i need journaled tables under commitment control.
- **Daemon mode with a JDBC URL is untested.** Only single mode was exercised.
- **Basic-query-only mode is refused on other engines.** It is enforced with Db2 for i features (a read-only probe and `QSYS2.PARSE_STATEMENT`), so the server refuses the connection rather than open it unprotected. This includes a client that passes `access=read only` in `props`.
- **The server does not enforce read-only on other engines.** Normal Form's engine profile has to do it, for example with an identity that may only read and `default_transaction_read_only` on PostgreSQL.
- **A cancel can be lost in a very short window.** The server sets a flag and then cancels the running statement. If the cancel lands after the statement is in place but before the driver marks it as executing, pgjdbc treats the statement as idle and ignores the cancel, so the statement runs to completion. Closing the gap needs a retry until the request finishes, or a driver hook.
- **Catalog column names differ in case by driver.** pgjdbc says `table_schem`, and the JDBC specification says `TABLE_SCHEM`. The specification fixes the column order, so a portable client should send `terse: true` and read catalog rows by position.
- **`prepare_sql_execute` drops the parameter metadata.** Its reply carries the result's metadata in place of the parameters (upstream behavior). Use `prepare_sql` to describe parameters.
- **A client should send decimal parameters as strings.** A JSON number is parsed by the client before the server sees it, so `10.10` may already be `10.1`.
- **Timeouts are whole seconds**, because `setQueryTimeout` takes seconds.
- **Requests share one JDBC connection and run on their own threads.** That is upstream design. `commit` and `rollback` therefore run as soon as they arrive, so a client must wait for the reply to the statement it wants committed. Normal Form should send one statement at a time per connection.
- **The protocol package and clients do not know the new messages.** `mapepire-protocol` (schemas and `PROTOCOL.md`) and `mapepire-js` are unchanged.

## What each remaining roadmap item needs

The Phase 2 fork list in Normal Form's roadmap has six items. The first three (a general JDBC connection, decimals and large integers as strings, and `java.sql.Types` codes) are done and tested on PostgreSQL. The other three work on PostgreSQL but need more before the conformance kit can rely on them:

- **Cancel and timeout** need a run on IBM i to learn how jt400 reports each one, a fallback to `QSYS2.CANCEL_SQL` where the driver's cancel is not enough, a fix for the lost-cancel window above, and probably millisecond budgets enforced by the adapter on top of whole-second timeouts.
- **Catalog** needs a decision on how the adapter should treat name case (positions, or names upper-cased by the server). It may also need more kinds, such as indexes (`getIndexInfo`), views and comments, and foreign keys for a whole schema, because `getImportedKeys` takes one table.
- **Transaction control** needs a run on IBM i with commitment control. It may also need isolation-level control, and a `read_only` connect option that calls `Connection.setReadOnly`, for the separate writer identity that the roadmap describes.

Beyond the fork, Phase 2 still needs these pieces. `mapepire-protocol` and `mapepire-js` need the new fields and messages. The Normal Form `mapepire` adapter needs to start the server as a child process with the right classpath, and engine profiles to hold the read-only check, the `explain` SQL and the dialect card. Finally, CI should run the PostgreSQL half: download pgjdbc, start the compose container and run the smoke test or the conformance kit.
