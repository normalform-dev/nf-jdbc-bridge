# nf-jdbc-bridge

nf-jdbc-bridge lets a program query any database that has a JDBC driver by exchanging JSON messages with a Java process over its standard input and output. It is a fork of the [Mapepire server](https://github.com/Mapepire-IBMi/mapepire-server), which was built for Db2 for i, and it speaks the same message protocol, the Mapepire protocol, with a few added fields and requests. [Normal Form](https://github.com/normalform-dev/nf), a tool that lets AI agents answer questions about SQL databases through scripts whose every database call it checks, uses it as its JDBC option: for a database without a native Node adapter, Normal Form starts the bridge as a child process and sends it SQL.

This page explains how the bridge works and walks through a first query against PostgreSQL. Every request and field is listed in [the protocol reference](docs/PROTOCOL.md).

## How it works

Your program starts the bridge with `--single`, writes one JSON request per line to its standard input, and reads one JSON reply per line from its standard output. The bridge turns each request into JDBC calls on the driver you put on its classpath:

```mermaid
sequenceDiagram
    participant App as Your program (Normal Form)
    participant Bridge as nf-jdbc-bridge (java --single)
    participant Driver as JDBC driver (pgjdbc for PostgreSQL, ...)
    participant DB as Database
    App->>Bridge: {"id":"c1","type":"connect","url":"jdbc:postgresql://..."}
    Bridge->>Driver: DriverManager.getConnection(url, user, password)
    Driver->>DB: sign on
    Bridge-->>App: {"id":"c1","success":true}
    App->>Bridge: {"id":"q1","type":"sql","sql":"SELECT ..."}
    Bridge->>Driver: execute
    Driver->>DB: query
    Bridge-->>App: {"id":"q1","data":[...],"is_done":true,"success":true}
```

Four terms come up throughout:

- **Request id.** Every request carries an `id` that you choose, and its reply carries the same `id`. The bridge runs requests on separate threads, so replies can arrive in a different order from the requests, and the id is how you match them.
- **Single mode.** The `--single` flag makes the bridge talk over standard input and output to the process that started it. One bridge process holds one database connection.
- **Continuation.** A query returns its first rows in its reply. You fetch the rest with an `sqlmore` request whose `cont_id` is the id of the original query.
- **Exact numbers.** With `exact_numbers` on, the bridge sends DECIMAL and NUMERIC values as strings that keep their scale (`"10.10"`), and large integers as strings, so no precision is lost in JSON.

## Quickstart: query PostgreSQL

At the end of this section you will have the bridge connected to a PostgreSQL database and returning rows. We'll build the bridge, download the PostgreSQL driver, start the bridge, and then type requests into it.

### What you need

- Java 8 or later (`java -version`).
- Maven 3 (`mvn -version`).
- git with read access to `github.com/normalform-dev/nf-jdbc-bridge`, which is private.
- A PostgreSQL database you can reach. The examples use database `shop` at `127.0.0.1:5432` with user `app`; change these to yours.

### Build the bridge

Clone the repository and build the server jar:

```bash
git clone https://github.com/normalform-dev/nf-jdbc-bridge.git
```

```bash
cd nf-jdbc-bridge && mvn -B package -DskipTests
```

Maven writes `target/mapepire-server-2.6.0-jar-with-dependencies.jar`. The jar keeps the upstream project's name.

### Download the driver

Copy the PostgreSQL JDBC driver into a `drivers` folder:

```bash
mvn dependency:copy -Dartifact=org.postgresql:postgresql:42.7.4 -DoutputDirectory=drivers -Dmdep.stripVersion=true
```

You now have `drivers/postgresql.jar`. Any copy of the driver jar works, including one downloaded from the vendor.

### Start the bridge

Start the bridge with the server jar and the driver on the classpath:

```bash
java -cp target/mapepire-server-2.6.0-jar-with-dependencies.jar:drivers/postgresql.jar com.github.ibm.mapepire.MapepireServer --single
```

The bridge prints a few `INFO` lines to standard error and waits for requests in this terminal. On Windows, separate the classpath entries with `;` instead of `:`. Use `-cp` with the main class rather than `-jar`, because `java -jar` ignores the classpath and the bridge would not find the driver.

### Connect

Every request must be one line of JSON. Paste this request into the terminal where the bridge is running, with your password, and press Enter. Send `connect` first, because every SQL request before it fails with `Not connected`:

```json
{"id":"c1","type":"connect","url":"jdbc:postgresql://127.0.0.1:5432/shop","user":"app","password":"<your-password>","exact_numbers":true}
```

The bridge replies:

```json
{"id":"c1","job":null,"success":true,"execution_time":205}
```

`job` names the server job on IBM i and is `null` on other databases. If the sign-on fails, the reply has `"success":false`, the driver's message in `error`, and its SQLSTATE in `sql_state`:

```json
{"id":"c1","error":"FATAL: password authentication failed for user \"app\"","success":false,"sql_state":"28P01","sql_rc":0,"execution_time":134}
```

### Run a query

Send a query with `terse` on, which returns each row as an array:

```json
{"id":"q1","type":"sql","sql":"SELECT 1 AS n, CAST(10.10 AS numeric(10,2)) AS price, DATE '2025-01-31' AS day","terse":true}
```

The reply holds the column metadata and the rows. Here it is with each column's metadata shortened to four fields:

```json
{"id":"q1","has_results":true,"update_count":-1,
 "metadata":{"column_count":3,"job":null,"columns":[
   {"name":"n","type":"int4","jdbc_type":4,"scale":0},
   {"name":"price","type":"numeric","jdbc_type":2,"scale":2},
   {"name":"day","type":"date","jdbc_type":91,"scale":0}]},
 "data":[[1,"10.10","2025-01-31"]],"is_done":true,"success":true,"execution_time":15}
```

`type` is the driver's own type name, and `jdbc_type` is the portable `java.sql.Types` code, so one mapping table covers every driver. The price arrives as the string `"10.10"` because `exact_numbers` is on.

### Bind parameters and page through rows

Send a statement with a parameter marker, and ask for two rows at a time:

```json
{"id":"q2","type":"prepare_sql_execute","sql":"SELECT x FROM generate_series(1, ?) AS t(x)","parameters":[5],"rows":2,"terse":true}
```

The reply carries `"data":[[1],[2]]` and `"is_done":false`. Fetch the rest with the query's id as `cont_id`:

```json
{"id":"m1","type":"sqlmore","cont_id":"q2","rows":10}
```

The bridge replies with `{"id":"m1","data":[[3],[4],[5]],"is_done":true,"success":true,"execution_time":0}`.

### Stop the bridge

Send `{"id":"bye","type":"exit"}`. The bridge exits at once without waiting for requests still running, so send `exit` only after the replies you need have arrived.

## Connect to other databases

The bridge works with any JDBC driver that registers itself with Java's driver service loader, which almost every current driver does. Put the driver jar on the classpath and put its URL in `connect`. Two drivers have been tested, pgjdbc for PostgreSQL and jt400 (the IBM Toolbox for Java) for Db2 for i, the database built into IBM i:

| Database | Driver jar | `url` in `connect` |
|---|---|---|
| PostgreSQL | pgjdbc 42.7.4 (`org.postgresql:postgresql`) | `jdbc:postgresql://<host>:<port>/<database>` |
| Db2 for i, from another machine | jt400 21.0.7 (`net.sf.jt400:jt400`) | `jdbc:as400:<host>` |

These `connect` fields control the connection:

- `driver` names a driver class to load. Only an old driver that does not register itself needs it.
- `props` passes driver properties as one string, `name=value;name=value`. A name cannot contain `;` or `=`, and a value cannot contain `;`.
- `application` sets the application name that the database sees.

For Db2 for i, send these properties:

```json
"props":"naming=sql;prompt=false;query timeout mechanism=cancel;date format=iso;time format=iso"
```

`prompt=false` stops jt400 from opening a sign-on window. `query timeout mechanism=cancel` makes a statement's `timeout` cancel it while it runs. Without the two ISO formats, jt400 returns dates and times in the job's own format, such as `01/31/25`.

## Use it from a program

A program that drives the bridge starts it as a child process, writes each request as one line to its standard input, and matches each line it reads from standard output to a request by `id`. It should also:

- **Send decimal parameters as strings**, such as `"10.10"`. A JSON number may already have lost its trailing zero before the bridge reads it.
- **Wait for a statement's reply before sending the next statement.** The bridge runs requests on separate threads over one connection, so `commit` runs as soon as it arrives, and some drivers, such as pgjdbc, run one statement at a time anyway.
- **Treat the bridge's exit as the failure of every request still waiting.** Read standard error for diagnostics, because the bridge writes nothing but replies to standard output.
- **Set a deadline of its own on each request.** `timeout` is in whole seconds, and a bridge that runs out of memory may stop replying, so the program should stop the process when its own deadline passes.
- **Read catalog rows by position.** Drivers disagree on the case of catalog column names, but JDBC fixes their order.

The [protocol reference](docs/PROTOCOL.md) also covers timeouts, `cancel`, `catalog` and transactions.

## Security

Only in single mode can a client name the URL, driver, user and password, because there the client is the process that started the bridge. In daemon mode, the upstream mode where remote clients connect over a WebSocket, the bridge reads the URL from the `mapepire.jdbc.url` system property and the driver from `mapepire.jdbc.driver`. It then refuses any `connect` that carries those fields.

**Always pass the password in the `password` field.** The bridge masks that field in its trace, but it does not mask a password written into `url` or `props`.

The bridge does not enforce read-only access on databases other than Db2 for i. Use a database user that can only read, or a setting such as PostgreSQL's `default_transaction_read_only`.

## Relationship to Mapepire

nf-jdbc-bridge is a fork of [Mapepire-IBMi/mapepire-server](https://github.com/Mapepire-IBMi/mapepire-server) and is licensed, like it, under the GNU GPL v3 (see [LICENSE](LICENSE)). Its jar, Maven artifact and Java package keep the upstream names, so fixes from upstream merge cleanly. The upstream IBM i features remain, including CL commands, daemon mode and the native IBM i connection; they need jt400 on the classpath and work only against Db2 for i.

[NOTES.md](NOTES.md) records what the fork changed, how it was tested and what remains untested. [DEVELOPMENT.md](DEVELOPMENT.md) covers local development against an IBM i.
