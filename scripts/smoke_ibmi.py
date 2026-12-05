#!/usr/bin/env python3
"""Smoke test: drive `MapepireServer --single` against a real IBM i through jt400.

It runs two servers, one after the other:

1. The general JDBC path: `connect` names `jdbc:as400:<host>` with a user and password.
2. The original IBM i path: `connect` names no URL, and the server takes the host, user and password from the
   `mapepire.debug.*` system properties, as upstream always has. The properties go through a JDK @argfile with mode
   600, so the password never appears in the process list, and the file is deleted afterwards.

Usage:
    MAPEPIRE_CP=target/mapepire-server-<v>-jar-with-dependencies.jar:/path/jt400.jar \
    IBMI_HOST=... IBMI_USER=... IBMI_PASSWORD=... python3 scripts/smoke_ibmi.py

The host, user and password are masked in the output. Every statement reads catalog views or literals, runs a
harmless CL command (CHKOBJ), or writes to a temporary table in QTEMP, so nothing on the system changes.
"""
import os
import sys
import tempfile
import time

from mapepire_single import Server, check, col, failures

CP = os.environ["MAPEPIRE_CP"]
HOST = os.environ["IBMI_HOST"]
USER = os.environ["IBMI_USER"]
PASSWORD = os.environ["IBMI_PASSWORD"]
SECRETS = [PASSWORD, HOST, USER, USER.upper(), USER.lower()]

# Make the JDBC timeout cancel the running statement instead of being checked against the optimizer's estimate
PROPS = "naming=sql;prompt=false;query timeout mechanism=cancel"
DUMMY = "sysibm.sysdummy1"


def common_checks(s, tag):
    """Checks that both connection paths must pass."""
    r = s.send({"id": tag + "job", "type": "getdbjob"})
    check(tag + ": getdbjob returns the database job", r["success"] and r["job"].count("/") == 2)

    r = s.send({"id": tag + "cl", "type": "cl", "cmd": "CHKOBJ OBJ(QSYS/QCMD) OBJTYPE(*PGM)"})
    check(tag + ": cl runs a CL command", r["success"])

    r = s.send({"id": tag + "q1", "type": "sql", "sql":
                "select cast(10.10 as decimal(10,2)) as price, cast(9007199254740993 as bigint) as big, "
                "cast(42 as bigint) as small, cast(1.5 as double) as dbl, cast(1000 as numeric(9,0)) as thousand "
                "from " + DUMMY})
    row = {k.lower(): v for k, v in r["data"][0].items()}
    cols = {c["name"].lower(): c for c in r["metadata"]["columns"]}
    check(tag + ": decimal keeps its scale as a string", row["price"] == "10.10")
    check(tag + ": bigint above 2^53 is a string", row["big"] == "9007199254740993")
    check(tag + ": small bigint stays a number", row["small"] == 42)
    check(tag + ": double stays a number", row["dbl"] == 1.5)
    check(tag + ": numeric(9,0) is a plain string", row["thousand"] == "1000")
    check(tag + ": columns carry java.sql.Types codes",
          cols["price"]["jdbc_type"] == 3 and cols["big"]["jdbc_type"] == -5 and cols["thousand"]["jdbc_type"] == 2)

    sql = ("select x as n, cast(? as decimal(10,2)) * x as amount, cast(? as varchar(10)) as label, "
           "coalesce(cast(? as varchar(10)), 'was null') as maybe "
           "from (values (1), (2), (3), (4), (5)) as t(x) where x <= ? order by x")
    r = s.send({"id": tag + "d1", "type": "prepare_sql", "sql": sql})
    params = r["metadata"].get("parameters", [])
    check(tag + ": parameters carry java.sql.Types codes", r["success"] and [p["jdbc_type"] for p in params] == [3, 12, 12, 4])
    s.send({"id": tag + "d1close", "type": "sqlclose", "cont_id": tag + "d1"})

    r = s.send({"id": tag + "p1", "type": "prepare_sql_execute", "rows": 2, "sql": sql,
                "parameters": ["10.10", "hello", None, 5]})
    check(tag + ": prepare_sql_execute succeeds", r["success"] and not r["is_done"])
    pages = [r["data"]]
    n = 0
    while r["success"] and not r["is_done"]:
        n += 1
        r = s.send({"id": "%sm%d" % (tag, n), "type": "sqlmore", "cont_id": tag + "p1", "rows": 2})
        pages.append(r["data"])
    rows = [{k.lower(): v for k, v in x.items()} for page in pages for x in page]
    check(tag + ": paging returned 5 rows in 3 pages", len(rows) == 5 and len(pages) == 3)
    check(tag + ": decimal parameter kept its scale",
          [x["amount"] for x in rows] == ["10.10", "20.20", "30.30", "40.40", "50.50"])
    check(tag + ": string and null parameters bound", rows and rows[0]["label"] == "hello" and rows[0]["maybe"] == "was null")
    r = s.send({"id": tag + "x1", "type": "execute", "cont_id": tag + "p1", "rows": 10, "parameters": ["0.5", "again", "set", 2]})
    check(tag + ": re-execute the prepared statement", r["success"] and len(r["data"]) == 2)
    s.send({"id": tag + "p1close", "type": "sqlclose", "cont_id": tag + "p1"})


def general_path():
    s = Server(CP, secrets=SECRETS)
    connect = {"id": "g-c1", "type": "connect", "url": "jdbc:as400:" + HOST, "user": USER, "password": PASSWORD,
               "props": PROPS, "application": "nf-smoke", "exact_numbers": True}
    r = s.send(connect, timeout=60)
    check("general: connect through jdbc:as400", r["success"] and r["job"] and r["job"].count("/") == 2)
    if not r["success"]:
        s.close()
        return
    common_checks(s, "general")

    # Cancel and timeout. A bounded recursive query keeps one job busy until it is stopped. (A CL DLYJOB is no good
    # here: jt400 delivers the cancel, but the delay runs to the end before the statement returns.)
    slow = ("with r(n) as (select 1 from sysibm.sysdummy1 union all select n + 1 from r where n < 30000000) "
            "select count(*) as n from r")
    t0 = time.time()
    r = s.send({"id": "g-to1", "type": "sql", "sql": slow, "timeout": 2}, timeout=120)
    took = time.time() - t0
    print("   (timeout reply after %.1fs, sql_state %s)" % (took, r.get("sql_state")))
    check("general: timeout stops a statement", r["success"] is False and r.get("timed_out") is True and took < 8)

    t0 = time.time()
    s.send_nowait({"id": "g-slow1", "type": "sql", "sql": slow})
    time.sleep(1.5)
    s.send_nowait({"id": "g-k1", "type": "cancel", "cont_id": "g-slow1"})
    r = s.send({"id": "g-ping", "type": "ping"})
    check("general: requests are answered while a cancel is in progress", r["success"] or r.get("alive"))
    r = s.wait("g-k1", timeout=60)
    check("general: cancel reaches a running statement", r["success"] and r["running"] and r["executing"])
    r = s.wait("g-slow1", timeout=60)
    took = time.time() - t0
    print("   (cancelled reply after %.1fs, sql_state %s)" % (took, r.get("sql_state")))
    check("general: cancelled statement reports cancelled", r["success"] is False and r.get("cancelled") is True and took < 8)
    r = s.send({"id": "g-after", "type": "sql", "sql": "select 1 as one from " + DUMMY})
    check("general: the connection still works after cancels", r["success"])

    # Catalog through DatabaseMetaData
    r = s.send({"id": "g-cat1", "type": "catalog", "kind": "schemas", "schema": "QSYS2"})
    check("general: catalog schemas", r["success"] and "QSYS2" in [col(x, "TABLE_SCHEM") for x in r["data"]])
    r = s.send({"id": "g-cat2", "type": "catalog", "kind": "tables", "schema": "QSYS2", "table": "SYSTABLES"})
    check("general: catalog tables", r["success"] and "SYSTABLES" in [col(x, "TABLE_NAME") for x in r["data"]])
    r = s.send({"id": "g-cat3", "type": "catalog", "kind": "columns", "schema": "QSYS2", "table": "SYSTABLES", "rows": 5})
    cols = list(r["data"])
    check("general: catalog columns, first page", r["success"] and len(cols) == 5 and not r["is_done"])
    while r["success"] and not r["is_done"]:
        r = s.send({"id": "g-cat3m%d" % len(cols), "type": "sqlmore", "cont_id": "g-cat3", "rows": 50})
        cols += r["data"]
    check("general: catalog columns page with sqlmore", len(cols) > 5 and "TABLE_NAME" in [col(c, "COLUMN_NAME") for c in cols])
    r = s.send({"id": "g-cat4", "type": "catalog", "kind": "primary_keys", "schema": "QSYS2", "table": "SYSTABLES"})
    check("general: catalog primary keys answers", r["success"])
    r = s.send({"id": "g-cat5", "type": "catalog", "kind": "foreign_keys", "schema": "QSYS2", "table": "SYSTABLES"})
    check("general: catalog foreign keys answers", r["success"])

    # Transaction control on a declared temporary table in QTEMP, which disappears with the job
    r = s.send({"id": "g-tt", "type": "sql", "sql":
                "declare global temporary table session.nf_smoke_tx (x int) on commit preserve rows with replace"})
    check("general: declare a temporary table", r["success"])
    r = s.send({"id": "g-ac0", "type": "setautocommit", "autocommit": False})
    check("general: autocommit off", r["success"] and r["autocommit"] is False)
    s.send({"id": "g-i1", "type": "sql", "sql": "insert into session.nf_smoke_tx values (1)"})
    r = s.send({"id": "g-rb", "type": "rollback"})
    check("general: rollback", r["success"])
    r = s.send({"id": "g-n1", "type": "sql", "sql": "select count(*) as n from session.nf_smoke_tx"})
    check("general: rolled-back row is gone", r["success"] and list(r["data"][0].values())[0] == 0)
    s.send({"id": "g-i2", "type": "sql", "sql": "insert into session.nf_smoke_tx values (2)"})
    r = s.send({"id": "g-cm", "type": "commit"})
    check("general: commit", r["success"])
    s.send({"id": "g-rb2", "type": "rollback"})
    r = s.send({"id": "g-n2", "type": "sql", "sql": "select count(*) as n from session.nf_smoke_tx"})
    check("general: committed row survives a later rollback", r["success"] and list(r["data"][0].values())[0] == 1)
    r = s.send({"id": "g-ac1", "type": "setautocommit", "autocommit": True})
    check("general: autocommit back on", r["success"] and r["autocommit"] is True)

    # Without exact_numbers a decimal is still a JSON number
    r = s.send(dict(connect, id="g-c2", exact_numbers=False), timeout=60)
    r = s.send({"id": "g-q2", "type": "sql", "sql": "select cast(10.10 as decimal(10,2)) as price from " + DUMMY})
    check("general: default still sends numbers", r["success"] and list(r["data"][0].values())[0] == 10.1)

    r = s.send({"id": "g-t1", "type": "gettracedata"})
    check("general: password masked in the trace", r["success"] and PASSWORD not in r["tracedata"])
    s.close()
    check("general: password never reaches the server log", not [l for l in s.stderr_lines if PASSWORD in l])


def original_path():
    fd, argfile = tempfile.mkstemp(prefix="mapepire-", suffix=".args")
    try:
        os.chmod(argfile, 0o600)
        with os.fdopen(fd, "w") as f:
            for name, value in (("host", HOST), ("user", USER), ("pw", PASSWORD)):
                f.write('"-Dmapepire.debug.%s=%s"\n' % (name, value.replace("\\", "\\\\").replace('"', '\\"')))
        s = Server(CP, java_args=["@" + argfile], secrets=SECRETS)
        r = s.send({"id": "o-c1", "type": "connect", "technique": "tcp", "props": PROPS, "exact_numbers": True}, timeout=60)
    finally:
        os.remove(argfile)
    check("original: connect with no URL, as upstream", r["success"] and r["job"] and r["job"].count("/") == 2)
    if r["success"]:
        common_checks(s, "original")
    s.close()


def main():
    general_path()
    original_path()
    print("\n%d check(s) failed" % len(failures) if failures else "\nall checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
