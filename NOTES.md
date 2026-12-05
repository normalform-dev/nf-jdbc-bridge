# nf-jdbc-bridge: notes on the fork

This repository is a private fork of [Mapepire-IBMi/mapepire-server](https://github.com/Mapepire-IBMi/mapepire-server) that lets the server reach any database with a JDBC driver, not only Db2 for i. Normal Form will use it as the bridge for JDBC engines (see Phase 2 of `docs/ROADMAP.md` in the Normal Form repository). The work lives on the `jdbc-generic` branch. `main` carries upstream's history plus this fork's commits, including two that adapt upstream's automation (described below), and the `upstream` remote points at the original repository with pushing disabled.

The changes are additive. A client that never sends the new fields gets the same values it got before, with two kinds of difference. Replies carry new fields (`jdbc_type` in metadata), and NaN and the infinities arrive as strings, where before the server exited. A server that is never given a JDBC URL connects to IBM i the way it always has.

## Running it against another database

Maven was not installed on the machine where this was written, so every build used the Maven 3.9.9 that an earlier Maven wrapper had cached under `~/.m2/wrapper/dists`. Any Maven 3 works:

```bash
mvn -B package -DskipTests -Dmaven.compiler.release=8
```

Then run the server in single mode with the jar-with-dependencies and the vendor's JDBC driver on the classpath. Use `-cp` rather than `-jar`, because `-jar` ignores the classpath:

```bash
java -cp target/mapepire-server-2.6.0-jar-with-dependencies.jar:postgresql-42.7.4.jar \
  com.github.ibm.mapepire.MapepireServer --single
```

jt400 is not needed off IBM i. The build marks it `provided` because IBM i supplies it, and the server now checks for it before touching any `com.ibm.as400` class. To reach an IBM i from another machine, put jt400 on the classpath as well.

The client then names the database on `connect`:

```json
{"id":"c1","type":"connect","url":"jdbc:postgresql://127.0.0.1:54329/shop","user":"nf_reader","password":"...","exact_numbers":true}
```

The `driver` field names a driver class to load, and is only needed for an old driver that does not register itself through `java.sql.Driver` service loading. The existing `props` field still carries `name=value;name=value` driver properties. For IBM i through the general path, the URL is `jdbc:as400:<host>`, and `props` of `prompt=false;query timeout mechanism=cancel` are worth sending: the first stops jt400 from opening a sign-on window, and the second makes `timeout` cancel the running statement instead of comparing the optimizer's estimate with the limit.

A client can name the URL, driver, user and password only in single mode, where the client is the process that started the server. In daemon mode a remote client could otherwise point the server at any host and make it load any class, so the server reads the URL from the `mapepire.jdbc.url` system property and the driver from `mapepire.jdbc.driver`, signs on with the credentials the client authenticated with, and refuses a `connect` that carries any of these fields.

## What changed in the protocol

| Request or field | What it does |
| --- | --- |
| `connect`: `url`, `driver`, `user`, `password` | Connect through any JDBC driver instead of building `jdbc:as400:` (single mode only, as described above). |
| `connect`: `exact_numbers` (default `false`) | Send DECIMAL and NUMERIC values as plain decimal strings that keep their scale (`"10.10"`, never `10.1` or `"1E+1"`), and integers outside ±(2^53−1) as strings. Other numbers stay JSON numbers. It also applies to output parameters. |
| `jdbc_type` in column and parameter metadata | The `java.sql.Types` code, beside the driver's own `type` name, so one table can map every driver's columns to portable types. |
| `timeout` on `sql`, `prepare_sql_execute` and `execute` | Seconds before the statement is cancelled (`Statement.setQueryTimeout`). A failed reply then carries `timed_out: true`. |
| `cancel` with `cont_id` | Calls `Statement.cancel()` on the statement of the named `sql`, `prepare_sql_execute` or `execute` request. The cancelled request answers with `success: false` and `cancelled: true`. The `cancel` reply carries `running` (whether the target was in flight) and `executing` (whether its statement had started). A `cancel` for a request that has finished is not an error; it answers `running: false`. |
| `catalog` with `kind` | Reads `DatabaseMetaData`: `schemas`, `tables` (with optional `types`), `columns`, `primary_keys` and `foreign_keys` (the last two need `table`). The reply has the shape of an `sql` reply and pages with `sqlmore`. |
| `commit`, `rollback`, `setautocommit` (with `autocommit`) | Transaction control. Every reply carries the connection's `autocommit` setting. |

Drivers report a timeout and a cancel the same way, which is why the reply says which one happened: pgjdbc uses SQLSTATE 57014 for both, and jt400 uses HY008.

Two further changes apply to every client because they remove failures rather than change results. First, NaN and the infinities are now sent as the strings `"NaN"`, `"Infinity"` and `"-Infinity"`; before, Gson refused them and the server exited with code 4. Second, the server masks the `password` member of every request line before it traces it, so a `connect` password never reaches the trace that `gettracedata` returns or a trace file. A password written inside `url` or `props` is not masked, so clients should always pass it in `password`.

On a database other than Db2 for i, the IBM i requests (`cl`, `rccl`, `dove`, `getdbjob`, `getrccljob`, `getcldoc` and `getcmdxml`) fail with "the '...' request is only supported on IBM i", and the `job` field in replies is `null`. Off IBM i, parameters are bound with `setObject` and the parameter's `java.sql.Types` code instead of `setString`, because a strict driver such as pgjdbc sends a string as `varchar`, and PostgreSQL has no `integer = varchar` operator. The IBM i path still uses `setString`.

## What works

Two scripts drive `--single` over real pipes, sending one request at a time and waiting for its reply, through the shared helper `scripts/mapepire_single.py`. Each script's recorded run, with credentials masked, sits beside it as a `.out.txt` file.

**PostgreSQL** (`scripts/smoke_postgres.py`) runs against the container from Normal Form's `compose.yaml`. With only the server jar and pgjdbc 42.7.4 on the classpath, all 59 checks passed; with jt400 added, the 50 checks that apply passed. Both runs passed three times in a row. The run covers:

- IBM i requests and a `connect` with no URL before any connection, without jt400, each answered with a reply rather than a crash;
- connecting through pgjdbc, and clean failures for `getdbjob` and `cl`;
- `"10.10"` from a `numeric(10,2)`, `"9007199254740993"` from a `bigint`, `"1000"` from `1e3::numeric`, `"NaN"` from a `float8`, and `jdbc_type` on columns and parameters;
- a parameterized `prepare_sql_execute` that binds a decimal, a string, a null and an integer, paged with `sqlmore` over three pages, then re-executed with `execute` and closed with `sqlclose`;
- date, timestamp, boolean, uuid and jsonb parameters;
- the old number behavior when `exact_numbers` is left out;
- a one-second `timeout`, a `cancel` of a running statement, a `cancel` sent right behind its statement, and a cancel and a timeout on a prepared statement's executions, neither of which carries over to the next execution;
- every `catalog` kind against the seeded `shop` schema, including paging a column list;
- `setautocommit`, `rollback` and `commit` as `nf_writer` on a temporary table, which leaves the shared database unchanged;
- the password never appearing in the trace or in the server's standard error.

**IBM i** (`scripts/smoke_ibmi.py`) runs from macOS against a real IBM i over the host servers, with jt400 21.0.7 on the classpath, and all 51 checks passed. It exercises both ways in. The general path names `jdbc:as400:<host>` on `connect`. The original path sends no URL and takes the host, user and password from the `mapepire.debug.*` system properties, as upstream does. Both paths pass `getdbjob`, `cl`, exact numbers, `jdbc_type`, and a parameterized query paged with `sqlmore`. The general path also passes a two-second `timeout` (stopped after 2.4 s), a `cancel` (stopped after 1.8 s, with a `ping` answered while the cancel was in progress), every `catalog` kind on `QSYS2.SYSTABLES`, and `rollback` and `commit` on a declared temporary table in QTEMP.

The build also passes with `-Dmaven.compiler.release=8`, so the code uses only Java 8 APIs. The repository has no unit tests (`src/test` does not exist upstream either).

## What does not work, or is untested

- **On IBM i, only single mode from another machine was tested.** The server has not run on the IBM i itself, so the native `jdbc:db2:*LOCAL` connection (`technique: cli`), Kerberos, daemon mode and basic-query-only mode are untested against this fork. On PostgreSQL, daemon mode is untested too.
- **Basic-query-only mode is refused on other engines.** It is enforced with Db2 for i features (a read-only probe and `QSYS2.PARSE_STATEMENT`), so the server refuses the connection rather than open it unprotected. This includes a client that passes `access=read only` in `props`.
- **The server does not enforce read-only on other engines.** Normal Form's engine profile has to do it, for example with an identity that may only read and `default_transaction_read_only` on PostgreSQL.
- **Some statements cannot be cancelled.** On IBM i a CL `DLYJOB` called through `QSYS2.QCMDEXC` ran to its end although jt400 delivered the cancel, and jt400's `cancel()` blocked until then. Because of that blocking, a `cancel` runs on its own thread like other requests.
- **A cancel is repeated until it takes.** pgjdbc ignores a cancel that lands after the statement is registered here but before the driver counts it as executing, so the server repeats the cancel with growing pauses until the statement stops, for up to 5 seconds. With pgjdbc each attempt opens a short connection to send the cancel.
- **Catalog column names differ in case by driver.** pgjdbc says `table_schem`, while jt400 and the JDBC specification say `TABLE_SCHEM`. The specification fixes the column order, so a portable client should send `terse: true` and read catalog rows by position.
- **`prepare_sql_execute` drops the parameter metadata.** Its reply carries the result's metadata in place of the parameters (upstream behavior). Use `prepare_sql` to describe parameters.
- **A client should send decimal parameters as strings.** A JSON number is parsed by the client before the server sees it, so `10.10` may already be `10.1`.
- **Timeouts are whole seconds**, because `setQueryTimeout` takes seconds.
- **Requests share one JDBC connection and run on their own threads.** That is upstream design. `commit` and `rollback` therefore run as soon as they arrive, so a client must wait for the reply to the statement it wants committed. Normal Form should send one statement at a time per connection.
- **The protocol package and clients do not know the new messages.** `mapepire-protocol` (schemas and `PROTOCOL.md`) and `mapepire-js` are unchanged.
- **Upstream automation is adapted to the fork.** The mirror carried upstream's GitHub Actions and about twenty upstream branches. The Dependabot configuration and the weekly CodeQL schedule are removed. The CodeQL workflow is also disabled in the repository settings (`gh workflow disable CodeQL`), because code scanning needs GitHub Advanced Security, which this private repository does not have. The build workflow still runs on every push and pull request, but its two steps that deploy to upstream's IBM i now run only in the upstream repository. The manual release workflow is unchanged and has not been run.

## What each remaining roadmap item needs

The Phase 2 fork list in Normal Form's roadmap has six items, and all six work on PostgreSQL through pgjdbc and on IBM i through jt400 from another machine. The first three need nothing more for the adapter to start: a general JDBC connection, decimals and large integers as strings, and `java.sql.Types` codes. The other three need more before the conformance kit can rely on them:

- **Cancel and timeout** need a fallback to `QSYS2.CANCEL_SQL` for work the driver's cancel cannot stop, and probably millisecond budgets enforced by the adapter on top of whole-second timeouts.
- **Catalog** needs a decision on how the adapter should treat name case (positions, or names upper-cased by the server). It may also need more kinds, such as indexes (`getIndexInfo`), views and comments, and foreign keys for a whole schema, because `getImportedKeys` takes one table.
- **Transaction control** works on a QTEMP temporary table, but writing to real tables on IBM i needs journaling and a commitment-control level, which the server does not set. It may also need isolation-level control, and a `read_only` connect option that calls `Connection.setReadOnly`, for the separate writer identity that the roadmap describes.

Beyond the fork, Phase 2 still needs these pieces. `mapepire-protocol` and `mapepire-js` need the new fields and messages. The Normal Form `mapepire` adapter needs to start the server as a child process with the right classpath, and engine profiles to hold the read-only check, the `explain` SQL and the dialect card. A run on the IBM i itself should cover the native connection and daemon mode. Finally, CI should run the PostgreSQL half: download pgjdbc, start the compose container and run the smoke test or the conformance kit.
