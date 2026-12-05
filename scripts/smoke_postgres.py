#!/usr/bin/env python3
"""Smoke test: drive `MapepireServer --single` over stdin and stdout against PostgreSQL through pgjdbc.

The script starts the server as a child process, sends one request at a time, and waits for the reply with the same
id before sending the next, because the server runs most requests on their own threads and could otherwise answer
out of order. It prints every request and reply, with the password masked, so the output can be kept as a record.

Usage:
    MAPEPIRE_CP=target/mapepire-server-<v>-jar-with-dependencies.jar:/path/postgresql.jar \
    PG_URL=jdbc:postgresql://127.0.0.1:54329/shop PG_USER=nf_reader PG_PASSWORD=... \
    PG_WRITER_PASSWORD=... python3 scripts/smoke_postgres.py

PG_WRITER_PASSWORD is the nf_writer password; without it the transaction checks are skipped.

The queries are self-contained (generate_series and literals), so they run as a read-only user and change nothing.
"""
import json
import os
import sys
import time

from mapepire_single import Server, check, col, failures

CP = os.environ["MAPEPIRE_CP"]
URL = os.environ.get("PG_URL", "jdbc:postgresql://127.0.0.1:54329/shop")
USER = os.environ.get("PG_USER", "nf_reader")
PASSWORD = os.environ["PG_PASSWORD"]


def stretch_checks(s, connect):
    """Cancel, timeout, catalog and transaction control."""
    r = s.send(dict(connect, id="c3", exact_numbers=True))
    check("reconnect for the cancel checks", r["success"])

    # A per-statement timeout, reported as timed_out rather than cancelled
    t0 = time.time()
    r = s.send({"id": "to1", "type": "sql", "sql": "select pg_sleep(5)", "timeout": 1})
    check("timeout stops a statement after 1s", r["success"] is False and r.get("timed_out") is True
          and r.get("sql_state") == "57014" and time.time() - t0 < 3)

    # Cancel a running statement
    t0 = time.time()
    s.send_nowait({"id": "slow1", "type": "sql", "sql": "select pg_sleep(5)"})
    time.sleep(0.5)
    r = s.send({"id": "k1", "type": "cancel", "cont_id": "slow1"})
    check("cancel reaches a running statement", r["success"] and r["running"] and r["executing"])
    r = s.wait("slow1")
    check("cancelled statement reports cancelled", r["success"] is False and r.get("cancelled") is True
          and r.get("sql_state") == "57014" and time.time() - t0 < 3)

    # A cancel sent right behind its statement, which may arrive before the statement starts
    t0 = time.time()
    s.send_nowait({"id": "slow2", "type": "sql", "sql": "select pg_sleep(5)"})
    r = s.send({"id": "k2", "type": "cancel", "cont_id": "slow2"})
    check("early cancel accepted", r["success"] and r["running"])
    r = s.wait("slow2")
    check("early cancel still stops the statement", r["success"] is False and r.get("cancelled") is True
          and time.time() - t0 < 3)

    # Cancel and timeout on a prepared statement's executions; neither sticks to the next execution
    r = s.send({"id": "ps", "type": "prepare_sql", "sql": "select pg_sleep(?) as slept"})
    check("prepare a sleep", r["success"])
    s.send_nowait({"id": "e1", "type": "execute", "cont_id": "ps", "parameters": [5]})
    time.sleep(0.5)
    r = s.send({"id": "k3", "type": "cancel", "cont_id": "e1"})
    r = s.wait("e1")
    check("cancel an execute", r["success"] is False and r.get("cancelled") is True)
    r = s.send({"id": "e2", "type": "execute", "cont_id": "ps", "parameters": [0], "timeout": 1})
    check("the next execute runs", r["success"])
    r = s.send({"id": "e3", "type": "execute", "cont_id": "ps", "parameters": [3], "timeout": 1})
    check("execute with a timeout times out", r["success"] is False and r.get("timed_out") is True)
    r = s.send({"id": "e4", "type": "execute", "cont_id": "ps", "parameters": [1.5]})
    check("the timeout does not carry over to the next execute", r["success"])
    r = s.send({"id": "k4", "type": "cancel", "cont_id": "e4"})
    check("cancel after a request finished is harmless", r["success"] and r["running"] is False)
    s.send({"id": "psclose", "type": "sqlclose", "cont_id": "ps"})
    r = s.send({"id": "after", "type": "sql", "sql": "select 1 as one"})
    check("the connection still works after cancels", r["success"] and r["data"][0]["one"] == 1)

    # Catalog through DatabaseMetaData
    r = s.send({"id": "cat1", "type": "catalog", "kind": "schemas"})
    check("catalog schemas", r["success"] and "public" in [col(x, "TABLE_SCHEM") for x in r["data"]])
    r = s.send({"id": "cat2", "type": "catalog", "kind": "tables", "schema": "public", "types": ["TABLE"]})
    check("catalog tables", r["success"] and {"customers", "order_lines", "orders", "regions"} <= {col(x, "TABLE_NAME") for x in r["data"]})
    r = s.send({"id": "cat3", "type": "catalog", "kind": "columns", "schema": "public", "table": "orders", "rows": 2})
    cols = list(r["data"])
    check("catalog columns, first page", r["success"] and len(cols) == 2 and not r["is_done"])
    while not r["is_done"]:
        r = s.send({"id": "cat3m%d" % len(cols), "type": "sqlmore", "cont_id": "cat3", "rows": 2})
        cols += r["data"]
    check("catalog columns page with sqlmore", len(cols) > 2 and all(col(c, "TYPE_NAME") and col(c, "DATA_TYPE") for c in cols))
    r = s.send({"id": "cat4", "type": "catalog", "kind": "primary_keys", "schema": "public", "table": "orders"})
    check("catalog primary keys", r["success"] and len(r["data"]) >= 1)
    r = s.send({"id": "cat5", "type": "catalog", "kind": "foreign_keys", "schema": "public", "table": "order_lines"})
    check("catalog foreign keys", r["success"] and "orders" in [col(x, "PKTABLE_NAME") for x in r["data"]])
    r = s.send({"id": "cat6", "type": "catalog", "kind": "primary_keys"})
    check("catalog primary keys without a table is refused", r["success"] is False and "needs a 'table'" in r["error"])

    # Transaction control, as the writer, on a temporary table that disappears with the session
    writer = dict(connect, id="cw", user="nf_writer", password=os.environ.get("PG_WRITER_PASSWORD", ""))
    if not writer["password"]:
        print("SKIP transaction checks: PG_WRITER_PASSWORD is not set")
        return
    r = s.send(writer)
    check("connect as the writer", r["success"])
    s.send({"id": "tt", "type": "sql", "sql": "create temporary table nf_smoke_tx (x int)"})
    r = s.send({"id": "ac0", "type": "setautocommit", "autocommit": False})
    check("autocommit off", r["success"] and r["autocommit"] is False)
    s.send({"id": "i1", "type": "sql", "sql": "insert into nf_smoke_tx values (1)"})
    r = s.send({"id": "rb", "type": "rollback"})
    check("rollback", r["success"])
    r = s.send({"id": "n1", "type": "sql", "sql": "select count(*) as n from nf_smoke_tx"})
    check("rolled-back row is gone", r["data"][0]["n"] == 0)
    s.send({"id": "i2", "type": "sql", "sql": "insert into nf_smoke_tx values (2)"})
    r = s.send({"id": "cm", "type": "commit"})
    check("commit", r["success"])
    s.send({"id": "rb2", "type": "rollback"})
    r = s.send({"id": "n2", "type": "sql", "sql": "select count(*) as n from nf_smoke_tx"})
    check("committed row survives a later rollback", r["data"][0]["n"] == 1)
    r = s.send({"id": "ac1", "type": "setautocommit", "autocommit": True})
    check("autocommit back on", r["success"] and r["autocommit"] is True)


def main():
    s = Server(CP, secrets=[PASSWORD, os.environ.get("PG_WRITER_PASSWORD")])

    # Before any connect the server treats the connection as IBM i. Without jt400 every IBM i request, and a connect
    # with no URL, must fail with a reply rather than a missing-class error that kills the server.
    if "jt400" not in CP:
        for t, extra in (("rccl", {"cmd": "X"}), ("getrccljob", {}), ("getcldoc", {"path": "X"}),
                         ("getcmdxml", {"cmd": "X"}), ("cl", {"cmd": "X"}), ("dove", {"sql": "values 1"}),
                         ("getdbjob", {})):
            r = s.send(dict({"id": "pre-" + t, "type": t}, **extra))
            # getdbjob answers with upstream's placeholder job name; the rest fail. Either way the server replies.
            check("before connect, without jt400: %s gets a reply" % t, r["success"] is False or t == "getdbjob")
        r = s.send({"id": "pre-connect", "type": "connect"})
        check("without jt400: connect with no URL fails with a reply",
              r["success"] is False and "jt400" in r.get("error", ""))
    connect = {"id": "c1", "type": "connect", "url": URL, "user": USER, "password": PASSWORD,
               "application": "nf-smoke", "exact_numbers": True}
    r = s.send(connect)
    check("connect through pgjdbc", r["success"] and r.get("job") is None)

    r = s.send({"id": "j1", "type": "getdbjob"})
    check("IBM i request getdbjob fails cleanly", r["success"] is False and "only supported on IBM i" in r["error"])

    r = s.send({"id": "cl1", "type": "cl", "cmd": "DSPLIBL"})
    check("IBM i request cl fails cleanly", r["success"] is False and "only supported on IBM i" in r["error"])

    # Exact numbers and type codes on a plain query
    r = s.send({"id": "q1", "type": "sql", "rows": 10, "sql":
                "select 10.10::numeric(10,2) as price, 9007199254740993::bigint as big, 42::bigint as small, "
                "'NaN'::float8 as not_a_number, 1.5::float8 as dbl, 1e3::numeric as thousand"})
    row = r["data"][0]
    cols = {c["name"]: c for c in r["metadata"]["columns"]}
    check("decimal keeps its scale as a string", row["price"] == "10.10")
    check("bigint above 2^53 is a string", row["big"] == "9007199254740993")
    check("small bigint stays a number", row["small"] == 42)
    check("NaN is sent as a string instead of crashing", row["not_a_number"] == "NaN")
    check("double stays a number", row["dbl"] == 1.5)
    check("numeric is plain, not exponent", row["thousand"] == "1000")
    check("columns carry java.sql.Types codes", cols["price"]["jdbc_type"] == 2 and cols["big"]["jdbc_type"] == -5)

    sql = ("select g as n, (?::numeric(10,2) * g) as amount, ?::text as label, "
           "coalesce(?::text, 'was null') as maybe from generate_series(1, ?) as g order by g")

    # prepare_sql alone describes the parameters (prepare_sql_execute replaces that metadata with the result's)
    r = s.send({"id": "d1", "type": "prepare_sql", "sql": sql})
    params = r["metadata"].get("parameters", [])
    check("parameters carry java.sql.Types codes", [p["jdbc_type"] for p in params] == [2, 12, 12, 4])
    s.send({"id": "d1close", "type": "sqlclose", "cont_id": "d1"})

    # A parameterized query with a decimal (sent as a string, so the client cannot round it), a string, a null
    # and an integer, paged with sqlmore
    r = s.send({"id": "p1", "type": "prepare_sql_execute", "rows": 2, "sql": sql,
                "parameters": ["10.10", "hello", None, 5]})
    pages = [r["data"]]
    check("prepare_sql_execute succeeds", r["success"] and not r["is_done"])
    n = 0
    while not r["is_done"]:
        n += 1
        r = s.send({"id": "m%d" % n, "type": "sqlmore", "cont_id": "p1", "rows": 2})
        check("sqlmore page %d succeeds" % n, r["success"])
        pages.append(r["data"])
    rows = [row for page in pages for row in page]
    check("paging returned 5 rows in 3 pages", len(rows) == 5 and len(pages) == 3)
    check("decimal parameter kept its scale", [x["amount"] for x in rows] == ["10.10", "20.20", "30.30", "40.40", "50.50"])
    check("string and null parameters bound", rows[0]["label"] == "hello" and rows[0]["maybe"] == "was null")

    r = s.send({"id": "x1", "type": "execute", "cont_id": "p1", "rows": 10, "parameters": [0.5, "again", "set", 2]})
    check("re-execute the prepared statement", r["success"] and [x["amount"] for x in r["data"]] == ["0.50", "1.00"]
          and r["data"][0]["maybe"] == "set")
    r = s.send({"id": "cl2", "type": "sqlclose", "cont_id": "p1"})
    check("sqlclose", r["success"])

    # Other parameter types, bound with setObject and the type PostgreSQL inferred for each placeholder
    r = s.send({"id": "ty1", "type": "prepare_sql_execute", "rows": 10,
                "sql": "select d::date as day from generate_series('2026-01-01'::date, '2026-01-05'::date, '1 day') as d "
                       "where d::date >= ? and d < ? and ? and ?::uuid is not null and (?::jsonb ->> 'k') = 'v' order by d",
                "parameters": ["2026-01-03", "2026-01-05 00:00:00", True, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "{\"k\": \"v\"}"]})
    check("date, timestamp, boolean, uuid and jsonb parameters bind",
          r["success"] and [x["day"] for x in r.get("data", [])] == ["2026-01-03", "2026-01-04"])

    # The old behavior is still the default: without exact_numbers a decimal is a JSON number
    old = dict(connect, id="c2")
    del old["exact_numbers"]
    r = s.send(old)
    check("reconnect without exact_numbers", r["success"])
    r = s.send({"id": "q2", "type": "sql", "sql": "select 10.10::numeric(10,2) as price, 9007199254740993::bigint as big"})
    check("default still sends numbers (10.10 parses as 10.1)", r["data"][0]["price"] == 10.1)

    stretch_checks(s, connect)

    r = s.send({"id": "t1", "type": "gettracedata"})
    check("trace holds the connect request with the password masked",
          r["success"] and "nf-smoke" in json.dumps(r) and PASSWORD not in json.dumps(r)
          and os.environ.get("PG_WRITER_PASSWORD", "\0") not in json.dumps(r))

    s.close()
    secrets = [l for l in s.stderr_lines if PASSWORD in l or (os.environ.get("PG_WRITER_PASSWORD") and os.environ["PG_WRITER_PASSWORD"] in l)]
    check("password never reaches the server log", not secrets)
    print("\n%d check(s) failed" % len(failures) if failures else "\nall checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
