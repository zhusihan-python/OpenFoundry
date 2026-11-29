"""PostgreSQL order snapshots using the same version-pinned consumer as WP2.3."""
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("order_fixture", HERE.parent / "data-integration-wp2-3/orders.py")
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


def sql(statement, user="postgres", *, records=None, denied=False, sslmode="verify-full"):
    passwords = {"postgres": "WP25_ADMIN_PASSWORD", "orders_reader": "WP25_READER_PASSWORD",
                 "other_reader": "WP25_OTHER_PASSWORD"}
    env = dict(os.environ, PGPASSWORD=os.environ[passwords[user]])
    cmd = ["docker", "exec", "-i", "-e", "PGPASSWORD", "-e", "PGSSLMODE=" + sslmode,
           "-e", "PGSSLROOTCERT=/fixture-tls/server.crt", os.environ["WP25_DB_CONTAINER"],
           "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "orders-db", "-U", user, "-d", "orders"]
    if records is not None:
        cmd.extend(["-v", "records=" + json.dumps(records)])
    result = subprocess.run(cmd, input=statement, capture_output=True, text=True, timeout=30, env=env)
    if sslmode == "disable":
        return result.returncode != 0 and "rejects connection" in result.stderr
    if denied:
        return result.returncode != 0 and "permission denied" in result.stderr
    result.check_returncode()
    return result.stdout.strip()


CONNECTOR = "postgresql"
TABLE_FIELD = "postgres_table"
SOURCE_TYPE = CONNECTOR
REGIONAL_TABLE = "regional_orders"
FAILURES = [
        ("disabled login", "ALTER ROLE orders_reader NOLOGIN", "source connection failed"),
        ("row limit", "ALTER ROLE orders_reader LOGIN; INSERT INTO sales.orders SELECT 'bulk-'||n,1,'bulk' FROM generate_series(1,10001) n", "row or byte limit"),
        ("oversized row", "TRUNCATE ONLY sales.orders; INSERT INTO sales.orders VALUES ('too-large',1,repeat('x',8388608))", "row or byte limit"),
        ("missing table", "DROP TABLE sales.order_history; DROP TABLE sales.orders", "unavailable or unreadable"),
    ]

def verified_tls():
    return sql("SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()", "orders_reader") == "t"


def replace_orders(records):
    sql("BEGIN; DELETE FROM ONLY sales.orders; INSERT INTO sales.orders SELECT * FROM json_populate_recordset(NULL::sales.orders, :'records'); COMMIT;", records=records)


# WP1.7, PostgreSQL alone: the registration JSON query reads the configured table itself. MySQL
# reuses main() with its own backend, which carries neither of the two acceptance functions below.
# The row statement the connector service sends for a registration query: the parent table alone,
# in primary-key order, with the byte bound and the row limit as bind parameters.
REGISTRATION_QUERY = ('SELECT CASE WHEN octet_length(row_to_json(src.*)::text) < $1 '
                      'THEN row_to_json(src.*)::text END FROM ONLY "sales"."orders" AS src '
                      'ORDER BY "src"."order_id" LIMIT $2')
REGISTRATION_MODE = "zero_copy"
NO_INLINE = {"error": "registration query has no readable inline data"}


def registration(p1, source_id, registration_id, body=None, token=None, arrow=None):
    """One registration query through the connector API: the JSON entry, or the Arrow route."""
    path = fixture.DC + f"/sources/{source_id}/registrations/{registration_id}/query" + ("/arrow" if arrow else "")
    return p1.http("connector", path, method="POST", token=token, payload=body, headers={"Accept":arrow} if arrow else None)


def register(api, source_id, selector, token):
    """Register a selector on a source the way bulk registration accepts any of them."""
    return api("POST", f"/sources/{source_id}/registrations/bulk", token, {"registrations":[
        {"selector":selector,"registration_mode":REGISTRATION_MODE}]}).body["created"][0]["id"]


def reader_rows():
    """The order rows the read-only role sees, parent table alone, as the connector returns them."""
    return [dict(order_id=order_id, amount_cents=int(cents), batch=batch) for order_id, cents, batch in
            (line.split("|") for line in sql("SELECT order_id||'|'||amount_cents||'|'||batch FROM ONLY sales.orders ORDER BY order_id",
                                             "orders_reader").splitlines())]


def log_statements(enable):
    """Log every statement with its role and bind parameters on the source, or stop doing so."""
    settings = ("ALTER SYSTEM SET log_statement = 'all'; ALTER SYSTEM SET log_line_prefix = '%m [%p] %u@%d ';"
                if enable else "ALTER SYSTEM RESET log_statement; ALTER SYSTEM RESET log_line_prefix;")
    sql(settings + "SELECT pg_reload_conf();")


def source_log():
    result = subprocess.run(["docker", "logs", os.environ["WP25_DB_CONTAINER"]], capture_output=True, text=True, timeout=30)
    return result.stdout + result.stderr


def logged_parameters(log):
    """The parameters each service-side registration query bound, in the order the source logged them."""
    lines = [line for line in log.splitlines() if "orders_reader@orders" in line]
    return [lines[i + 1].split("parameters: ")[1] for i in range(len(lines) - 1)
            if lines[i].endswith(REGISTRATION_QUERY) and "DETAIL:  parameters:" in lines[i + 1]]


def between(log, first, second):
    """The part of the source log between two marker statements."""
    return log.split("SELECT '" + first + "'")[1].split("SELECT '" + second + "'")[0]


def registration_json(state, report, check, api, p1, sql, source, owner, other, reader):
    """The answer is compared with the samples still in the source and with the read-only role either
    side of one source update. The source's own statement log shows the statement, the limit it bound,
    and who never reached it. The log excerpt is kept beside the report."""
    def marker(tag):
        sql("SELECT '"+tag+"'")
    last = {}
    def query(registration_id, body=None, token=None, arrow=None):
        """The owner's registration query on this source, unless the caller is named."""
        last["res"] = res = registration(p1, source, registration_id, body, token or owner, arrow)
        return res
    def checked(label, condition):
        # A failure carries the last response looked at, so the run directory shows what came back.
        check(label + ("" if condition else f" :: last response {last['res'].status} {last['res'].body}"), condition)
    samples, reg = fixture.SAMPLES[1], register(api, source, "sales.orders", owner)
    log_statements(True)
    for _ in range(100):
        sql("SELECT 'wp17-log-on'")
        if "SELECT 'wp17-log-on'" in (log := source_log()):
            break
        time.sleep(0.1)
    logged = len(log.splitlines())
    q1 = query(reg, {"limit":100})
    checked("registration json answers the sampled table",
          q1.status==200 and q1.body["rows"]==samples and all(type(r["amount_cents"]) is int for r in q1.body["rows"]))
    checked("registration json keeps its answer shape",
          q1.body["selector"]=="sales.orders" and q1.body["mode"]==REGISTRATION_MODE and q1.body["columns"]==["amount_cents","batch","order_id"] and
          q1.body["row_count"]==len(samples) and q1.body["source_signature"]=="sha256:"+hashlib.sha256(
              json.dumps(samples,separators=(",",":")).encode()).hexdigest() and
          q1.body["metadata"]=={"connection_type":CONNECTOR,"adapter":"go_postgres"})
    checked("registration json reads the parent table alone, as the read-only role does",
          q1.body["rows"]==reader_rows() and sql("SELECT count(*) FROM sales.orders", "orders_reader")==str(len(samples)+1))
    checked("registration json defaults to ten rows", query(reg).body["rows"]==samples)
    checked("registration json clamps its limit to one row",
          query(reg, {"limit":0}).body["rows"]==samples[:1] and query(reg, {"limit":1}).body["rows"]==samples[:1])
    checked("registration json never pads to a limit above the clamp", query(reg, {"limit":1000000}).body["rows"]==samples)
    checked("registration json matches the read-only role before the update", query(reg, {"limit":100}).body["rows"]==reader_rows())
    checked("one source update moves order 0023 to 9999 cents", sql(
        "UPDATE sales.orders SET amount_cents = 9999 WHERE order_id = '0023' RETURNING 'updated|'||order_id||'|'||amount_cents")=="updated|0023|9999")
    q2 = query(reg, {"limit":100})
    checked("the same request reads the update and matches the read-only role after it",
          q2.status==200 and q2.body["rows"]==reader_rows() and [r["amount_cents"] for r in q2.body["rows"]]==[1742,9999] and
          q2.body["source_signature"]!=q1.body["source_signature"])
    sql("UPDATE ONLY sales.orders SET amount_cents = 9321 WHERE order_id = '0023'")
    marker("wp17-ipc-before")
    ipc = query(reg, {"limit":100}, arrow="application/vnd.apache.arrow.stream")
    marker("wp17-ipc-after")
    checked("arrow ipc keeps reading inline rows only", ipc.status==501 and ipc.body==NO_INLINE)
    checked("arrow route with Accept: application/json is the json query",
          query(reg, {"limit":100}, arrow="application/json").body["rows"]==samples)
    for selector in ("sales.order_history", "public.orders", "SALES.ORDERS"):
        refused = query(register(api, source, selector, owner), {"limit":100})
        checked("registration json refuses selector "+selector, refused.status==501 and
              refused.body=={"error":"registration selector does not name the configured PostgreSQL table"})
    checked("registration json accepts the name discovery exposes",
          [s["selector"] for s in api("POST", f"/sources/{source}/registrations/discover").body["sources"]]==["orders"] and
          query(register(api, source, "orders", owner), {"limit":100}).body["rows"]==samples)
    marker("wp17-denied-before")
    for token, who in ((other,"another platform tenant"),(reader,"an organization member without the management grant")):
        checked("registration json denies "+who, query(reg, {"limit":100}, token).status in (403,404))
    marker("wp17-denied-after")
    log_statements(False)
    log = "\n".join(source_log().splitlines()[logged:]) + "\n"
    (state/"registration-query-source.log").write_text(log)
    ran = [line for line in log.splitlines() if "orders_reader@orders" in line]
    checked("registration json ran a read-only transaction, the locked table and the parameterized statement on the source",
          any("statement: begin isolation level repeatable read read only" in line for line in ran) and
          any('statement: LOCK TABLE ONLY "sales"."orders" IN ACCESS SHARE MODE' in line for line in ran) and
          any(line.endswith(REGISTRATION_QUERY) for line in ran))
    checked("the source logged each bound limit: 100 as asked, default 10, never below 1, never above 500", logged_parameters(log)==[
        "$1 = '8388608', $2 = '"+limit+"'" for limit in ("100","10","1","1","500","100","100","100","100")])
    checked("arrow ipc and denied callers never reached the source", all(
        "orders_reader@orders" not in between(log, before, after) for before, after in (
            ("wp17-ipc-before","wp17-ipc-after"),("wp17-denied-before","wp17-denied-after"))))
    report["registration_query"] = dict(registration=reg, mode=REGISTRATION_MODE, source_log="registration-query-source.log")


def registration_json_unreadable(api, p1, check, source, token, password):
    """The same query on a source whose database role cannot read its table: an upstream failure
    that names neither the role, the host nor the password."""
    unreadable = registration(p1, source, register(api, source, "sales.orders", token), {"limit":100}, token)
    check("registration json reports an unreadable source table without its role or host",
          unreadable.status==502 and set(unreadable.body)=={"error"} and
          not any(part in unreadable.body["error"] for part in ("other_reader","orders-db",password)))


def main(state, backend):
    sql = backend.sql
    connector = backend.CONNECTOR
    p1 = fixture.module("wp25_p1", HERE.parent / "business-platform-p1/smoke/smoke.py")
    p1.BASES.update(dataset=os.environ["WP23_DVS"], pipeline=os.environ["WP23_PBS"],
                    connector=os.environ["WP23_CONNECTOR"])
    p1.SECRET_BYTES = os.environ["JWT_SECRET"].encode()
    identities = p1.build_identities()
    owner, other = identities["user_a"].token, identities["user_b"].token
    reader = p1.mint_token(org=identities["org_a"], permissions=[])
    os.environ.update(WP34_PROJECT="wp25", WP34_EVIDENCE=str(state), WP34_DVS=p1.BASES["dataset"],
                      WP34_PBS=p1.BASES["pipeline"], WP34_TOKEN=owner)
    graph = fixture.module("wp25_graph", HERE.parent / "data-integration-wp3-4/harness34.py")
    revision = subprocess.check_output(["git", "-C", str(HERE), "rev-parse", "HEAD"], text=True).strip()
    raw = p1.create_dataset(owner, connector+"-orders", "json")["id"]
    out = p1.create_dataset(owner, connector+"-order-amounts", "json")["id"]
    report = dict(revision=revision, connector=connector, branch="main", organization=identities["org_a"],
                  table="sales.orders", input_dataset=raw, output_dataset=out, input_rid="ri.foundry.main.dataset."+raw,
                  output_rid="ri.foundry.main.dataset."+out, snapshots=[], checks=[])

    def check(label, condition):
        report["checks"].append({"name": label, "passed": bool(condition)})
        fixture.write_json(state / "orders-report.json", report)
        if not condition:
            raise AssertionError(label)
        print("PASS", label, flush=True)

    def api(method, path, token=owner, body=None):
        return p1.http("connector", fixture.DC + path, method=method, token=token, payload=body)

    def new_sync(token, role, password, dataset, table="orders"):
        source = api("POST", "/sources", token, {"connector_type": backend.SOURCE_TYPE, "name": "orders",
                     "config": {"sync": {backend.TABLE_FIELD: {"schema": "sales", "name": table}}}})
        check("created "+connector+" source for "+role, source.status in (200,201))
        source_id = source.body["id"]
        credential = api("POST", f"/sources/{source_id}/credentials", token,
                         {"kind": "password", "value": json.dumps({"username":role,"password":password})})
        check("bound source-scoped credential for "+role, credential.status in (200,201,204))
        sync = p1.create_sync(token, source_id, dataset)
        check("created batch sync for "+role, sync.status in (200,201))
        return source_id, sync.body["id"]

    check("fixture authenticates read role over verified TLS",
          backend.verified_tls())
    check("source rejects plaintext logins", sql("SELECT 1", "orders_reader", sslmode="disable"))
    check("read role cannot modify orders", sql("DELETE FROM sales.orders", "orders_reader", denied=True))
    check("other database role cannot read orders", sql("SELECT * FROM sales.orders", "other_reader", denied=True))
    src, sync = new_sync(owner, "orders_reader", os.environ["WP25_READER_PASSWORD"], raw)
    report.update(source_id=src, sync_id=sync)
    entries = api("GET","/catalog").body["connectors"]
    check(connector+" gallery advertises batch", any(c["type"]==connector and "batch_sync" in c["capabilities"] for c in entries))
    cap = api("GET",f"/sources/{src}/capabilities").body["capabilities"]
    check("source reports only native batch", cap["native_snapshot_sync"] and cap["modes"]==["batch"] and
          not any(cap[k] for k in ("supports_incremental","supports_cdc","supports_zero_copy","supports_discovery")))
    check("connection test reads the actual empty table", api("POST", f"/sources/{src}/test-connection").body["success"])

    for i, records in enumerate(fixture.SAMPLES,1):
        backend.replace_orders(list(reversed(records)))
        run = p1.run_sync(owner,sync)
        check(f"snapshot v{i} succeeded",run["status"]=="succeeded")
        txn = run["dataset_version_id"]
        version = graph.version_by_txn(raw,txn)
        values,file,data = p1.download_run_artifact(reader,raw,run)
        check(f"independent reader downloaded v{i} in primary-key order",values==records and all(type(r["amount_cents"]) is int for r in values))
        (state/f"downloaded-input-v{i}.ndjson").write_bytes(data)
        (state/f"orders-v{i}.ndjson").write_text("".join(json.dumps(r)+"\n" for r in records))
        report["snapshots"].append(dict(version=version,transaction=txn,sync_run=run["id"],file_id=file["id"],sha256=hashlib.sha256(data).hexdigest()))
    first,second = report["snapshots"]
    check("two distinct versions published",first["version"]<second["version"])
    # The registration JSON reader is PostgreSQL's alone: only its backend carries the acceptance.
    if (acceptance := getattr(backend, "registration_json", None)) is not None:
        acceptance(state, report, check, api, p1, sql, src, owner, other, reader)
    produced,file_id,response,expected=fixture.verify_pinned_output(state,p1,graph,reader,raw,out,first,check,report)
    foreign=p1.create_dataset(other,"other-orders","json")["id"]
    foreign_src,foreign_sync=new_sync(other,"other_reader",os.environ["WP25_OTHER_PASSWORD"],foreign)
    check("other source connection test denied the actual table",api("POST",f"/sources/{foreign_src}/test-connection",other).body["success"] is False)
    if (acceptance := getattr(backend, "registration_json_unreadable", None)) is not None:
        acceptance(api, p1, check, foreign_src, other, os.environ["WP25_OTHER_PASSWORD"])
    graph.TOKEN=other
    prior=graph.list_versions(foreign)
    denied=p1.run_sync(other,foreign_sync)
    check("foreign database role cannot publish",denied["status"]=="failed" and not denied.get("dataset_version_id") and graph.list_versions(foreign)==prior and not p1.list_files(other,foreign))
    graph.TOKEN=reader
    before=graph.list_versions(raw)
    for name, statement, expected_error in backend.FAILURES:
        sql(statement)
        run = p1.run_sync(owner, sync)
        check(name + " preserves published versions",
              run["status"] == "failed" and expected_error in run.get("error", "") and
              not run.get("dataset_version_id") and graph.list_versions(raw) == before)
        check(name + " preserves pinned output bytes",
              p1.download_file(reader, out, file_id).body == response.body)
    check("v2 readable after source failure",graph.scan_all(raw,second["version"])["rows"]==fixture.SAMPLES[1])
    check("pinned output readable after source failure",graph.scan_all(out,produced["version"])["rows"]==expected and p1.download_file(reader,out,file_id).body==response.body)
    for label,res in [("source",api("GET",f"/sources/{src}",other)),("sync",api("POST",f"/syncs/{sync}/run",other)),("download",p1.download_file(other,out,file_id))]:
        check("other platform tenant denied "+label,res.status in (403,404))
    regional = p1.create_dataset(owner, "partitioned-orders", "json")["id"]
    _, part_sync = new_sync(owner, "orders_reader", os.environ["WP25_READER_PASSWORD"], regional, backend.REGIONAL_TABLE)
    run = p1.run_sync(owner, part_sync)
    check("partitioned table with composite primary key published", run["status"] == "succeeded")
    _, _, data = p1.download_run_artifact(reader, regional, run)
    regional_rows = [json.loads(line, parse_float=Decimal) for line in data.splitlines()]
    check("read both partitions in key order with exact decimal, null and UTF-8",
          regional_rows == [
              {"region":"east", "order_id":"0007", "exact_total":Decimal("12345678901234567890.01230"), "memo":"订单 · café"},
              {"region":"west", "order_id":"0011", "exact_total":None, "memo":None},
          ])
    fixture.verify_browser(state,owner)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.modules[__name__])
