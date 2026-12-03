"""Exercise the proposed Lingxing manifest handoff against a private object store and real services."""
import hashlib
import importlib.util
import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("lingxing_fixture", HERE / "smoke.py")
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)
s3, products = fixture.s3, fixture.products
BUCKET = "product-handoff"


def batch_key(manifest):
    digest = hashlib.sha256()
    for field in ("tenant", "dataset", "transaction"):
        value = manifest[field].encode("utf-8")
        digest.update(len(value).to_bytes(4, "big"))
        digest.update(value)
    return digest.hexdigest()


def read_object(key, credentials, path):
    # curl receives ephemeral credentials on stdin. Only response bytes enter the file.
    config = (f'user = "{credentials["access_key_id"]}:{credentials["secret_access_key"]}"\n'
              f'header = "X-Amz-Security-Token: {credentials["session_token"]}"\n')
    result = subprocess.run(["curl", "-q", "--silent", "--show-error", "--config", "-",
                             "--max-time", "15", "--aws-sigv4", "aws:amz:us-east-1:s3",
                             "--output", str(path), "--write-out", "%{http_code}",
                             os.environ["WP23_STORE"] + "/" + BUCKET + "/" + key],
                            input=config, text=True, capture_output=True, check=True)
    return int(result.stdout), path.read_bytes()


def main(state):
    p = s3.module("manifest_p1", HERE.parent / "business-platform-p1/smoke/smoke.py")
    p.BASES.update(dataset=os.environ["WP23_DVS"], connector=os.environ["WP23_CONNECTOR"])
    p.SECRET_BYTES = os.environ["JWT_SECRET"].encode()
    ids = p.build_identities()
    owner, foreign = (ids["user_" + org].token for org in ("a", "b"))
    reader = p.mint_token(org=ids["org_a"], permissions=[])
    raw = p.create_dataset(owner, "received products", "json")["id"]
    target = p.create_dataset(owner, "published products", "json")["id"]
    other = p.create_dataset(foreign, "tenant B products", "json")["id"]
    assert s3.s3_request("PUT", BUCKET) in (200, 201)
    # Synthetic producer uses the published example tuple, independent of OpenFoundry IDs.
    folder = "tenant-A/dataset-1/txn-1/"
    key = folder + "manifest.json"
    rows = [dict(product, _as_of="2026-12-03T00:00:00Z") for product in fixture.FIRST[:2]]
    expected = fixture.FIRST[:2]
    manifest = dict(tenant="tenant-A", dataset="dataset-1", transaction="txn-1", status="COMMITTED",
                    object=folder+"rows.jsonl", rows=len(rows))
    def put(name, data):
        path = state / "fixture-upload"
        path.write_bytes(data)
        assert s3.s3_request("PUT", BUCKET+"/"+name, path) == 200

    def issue_export():
        data = products.ndjson(rows)
        manifest["sha256"] = fixture.sha(data)
        put(manifest["object"], data)
        put(key, json.dumps(manifest).encode())

    def grants(tenant):
        return s3.scoped_credentials(f"arn:aws:s3:::{BUCKET}/{tenant}/*", "s3:GetObject")

    grant_a, grant_b = grants("tenant-A"), grants("tenant-B")
    counters = dict(project=0, sync=0, publish=0)

    def receive(token, grant, tenant, destination):
        # Identity and source grant are paired by the caller's configured tenant mapping.
        status, encoded = read_object(key, grant, state/"received-manifest")
        if status == 403:
            return {"outcome": "manifest_read_denied", "store_status": status}
        assert status == 200
        m = json.loads(encoded)
        assert m["tenant"] == tenant and m["status"] == "COMMITTED"
        assert m["object"] == folder+"rows.jsonl"
        status, data = read_object(m["object"], grant, state/"received-object")
        assert status == 200 and fixture.sha(data) == m["sha256"]
        assert len(data.splitlines()) == m["rows"]
        batch = batch_key(m)
        base = f"/api/v1/datasets/{destination}/outputs"
        receipt_key = f"lingxing-product:{raw}:{batch}"
        previous = p.http("dataset", base+"/commits/"+receipt_key, token=token)
        assert previous.status in (200, 404)
        if previous.status == 200:
            original = previous.body["transaction"]["metadata"]["upstream_sha256"]
            if original != m["sha256"]:
                return dict(outcome="original_hash_conflict", batch=batch, original=original, received=m["sha256"])
        counters["project"] += 1
        projected = [products.project(json.loads(line, parse_float=Decimal)) for line in data.splitlines()]
        assert projected and len({row["id"] for row in projected}) == len(projected)
        payload = products.ndjson(projected)
        if previous.status == 404:
            path = "received/"+batch+".ndjson"
            put(path, payload)
            created = p.http("connector", s3.DC+"/sources", token=token, payload={
                "name":"received products","connector_type":"s3","config":{"bucket":BUCKET,"sync":{"object_key":path}}})
            assert created.status in (200,201)
            source = created.body["id"]
            grant = s3.scoped_credentials(f"arn:aws:s3:::{BUCKET}/{path}", "s3:GetObject")
            credential = p.http("connector", f"{s3.DC}/sources/{source}/credentials", token=token,
                                payload={"kind":"aws_keys","value":json.dumps(grant)})
            assert credential.status in (200,201,204)
            sync = p.create_sync(token, source, raw)
            assert sync.status in (200,201)
            counters["sync"] += 1
            run = p.run_sync(token, sync.body["id"])
            assert run["status"] == "succeeded"
            records, _, landed = p.download_run_artifact(reader, raw, run)
            assert records == projected and landed == payload
        body = products.commit_body(raw, batch, payload, schema=products.published_schema(projected))
        body["metadata"].update(upstream_sha256=m["sha256"], upstream_tenant=tenant,
                                upstream_dataset=m["dataset"], upstream_transaction=m["transaction"])
        counters["publish"] += 1
        result = p.http("dataset", base+":commit", token=token, payload=body)
        assert result.status in (200,201),result.status
        assert result.body["idempotency_key"] == receipt_key
        return dict(status=result.status, batch=batch, transaction=result.body["transaction"]["id"],
                    request_fingerprint=result.body["request_fingerprint"], sha256=fixture.sha(payload))

    def versions(token, ds):
        r = p.http("dataset", f"/api/v1/datasets/{ds}/versions", token=token)
        assert r.status == 200
        return [(v["version"], v["transaction_id"]) for v in r.body["data"]]

    def inventory():
        return {"received_A":versions(owner,raw), "products_A":versions(owner,target), "products_B":versions(foreign,other)}

    def download(transaction):
        r = p.http("dataset", f"/api/v1/datasets/{target}/files?branch=main&transaction_id={transaction}", token=reader)
        assert r.status == 200
        files = r.body["files"] if isinstance(r.body,dict) else r.body
        file, = files
        assert file["transaction_id"] == transaction
        r = p.download_file(reader, target, file["id"])
        assert r.status == 200 and [json.loads(line) for line in r.body.splitlines()] == expected
        return file["id"], r.body

    issue_export()
    initial = dict(manifest)
    first = receive(owner, grant_a, "tenant-A", target)
    assert first["batch"] == "29b70111fba9b2290ceb40aedba46d98eaf6226caf03eb90c169b9bac840d628"
    assert first["status"] == 201
    stable = inventory()
    assert len(stable["received_A"]) == 1 and stable["products_A"] == [(1,first["transaction"])] and not stable["products_B"]
    file, data = download(first["transaction"])
    assert fixture.sha(data) == first["sha256"]
    replay = receive(owner, grant_a, "tenant-A", target)
    assert replay == dict(first, status=200) and inventory() == stable
    before_refusals = dict(counters)
    rows[0]["_as_of"] = "2026-12-04T00:00:00Z"
    issue_export()
    assert products.ndjson([products.project(row) for row in rows]) == data
    conflict = receive(owner, grant_a, "tenant-A", target)
    assert conflict == dict(outcome="original_hash_conflict", batch=first["batch"],
                            original=initial["sha256"],received=manifest["sha256"])
    assert conflict["original"] != conflict["received"] and inventory() == stable
    denied = receive(foreign, grant_b, "tenant-B", other)
    assert denied == {"outcome":"manifest_read_denied","store_status":403}
    final = inventory()
    assert final == stable and counters == before_refusals and counters == dict(project=2,sync=1,publish=2)
    assert download(first["transaction"]) == (file,data)
    evidence = dict(revision=subprocess.check_output(["git","rev-parse","HEAD"],cwd=HERE,text=True).strip(),
                    scope="synthetic committed manifest; test receiver, local tenant grants; real RustFS, Connector and Dataset services",
                    manifest=initial,first=first,replay=replay,conflict=conflict,tenant_B=denied,
                    after_first=stable,after_refusals=final, receiver_calls=counters,
                    original_readback=dict(file=file,rows=expected,bytes=len(data),sha256=fixture.sha(data)))
    s3.write_json(state/"manifest-acceptance.json",evidence)
    print("PASS manifest publication, stable replay, original-byte conflict, tenant isolation and original readback")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
