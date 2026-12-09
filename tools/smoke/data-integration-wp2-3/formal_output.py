"""DI-03 T2: real services, locally issued developer, publisher and reader identities."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

here = Path(__file__).resolve().parent
sys.path.insert(0, str(here))
import orders


def main(state):
    p = orders.module("p1", here.parent / "business-platform-p1/smoke/smoke.py")
    p.BASES.update(dataset=os.environ["WP23_DVS"], pipeline=os.environ["WP23_PBS"])
    p.SECRET_BYTES = os.environ["JWT_SECRET"].encode()
    policy = json.loads(os.environ["OF_FORMAL_OUTPUT_POLICY"])
    out = policy["dataset"]
    ci = p.mint_token(org=policy["tenant"], sub=policy["subject"])
    dev = p.mint_token(org=policy["tenant"])
    reader = p.mint_token(org=policy["tenant"], permissions=[])
    os.environ.update(WP34_PROJECT="formal-output", WP34_EVIDENCE=str(state), WP34_DVS=p.BASES["dataset"],
                      WP34_PBS=p.BASES["pipeline"], WP34_TOKEN=dev)
    g = orders.module("graph", here.parent / "data-integration-wp3-4/harness34.py")
    revision = subprocess.check_output(["git", "-C", str(here), "rev-parse", "HEAD"], text=True).strip()
    context = {"definition": {"commit": revision, "path": "tools/smoke/data-integration-wp2-3/orders.py"}}
    def request(svc, path, token, body=None, statuses=(200,)):
        response = p.http(svc, path, token=token, payload=body)
        assert response.status in statuses, (path, response.status, response.body)
        return response.body
    request("dataset", "/v1/datasets", ci, {"id":out,"name":"formal-orders","format":"json"}, (200,201))
    raw = g.create_dataset("orders-input")
    dev_out = g.create_dataset("orders-dev-output")
    g.ensure_main_branch(raw)
    for i, rows in enumerate(orders.SAMPLES,1):
        content = b"".join(json.dumps(row).encode()+b"\n" for row in rows)
        txn = g.inline_commit(raw, f"formal-orders-{i}", {"orders.ndjson":content}, "order fixture")
        if i == 1:
            pin = {"version":g.version_by_txn(raw,txn),"transaction":txn}
    pid = g.create_pipeline("formal-orders", orders.order_amount_nodes(g,raw,out,pin))
    path = f"/api/v1/pipelines/{pid}/runs"
    def snapshot():
        return (request("pipeline",path,reader)["data"],g.list_versions(out),p.list_files(reader,out))
    before=snapshot()
    assert not any(before)
    for base in ("/api/v1","/api/v1/data-integration"):
        result=request("pipeline",f"{base}/pipelines/{pid}/runs",dev,{"context":context},(403,))
        assert result["error"]=="formal_output_publisher_required"
    request("dataset",f"/v1/datasets/{out}/outputs:commit",dev,{"branch":"main"},(403,))
    request("dataset",f"/v1/datasets/{out}/outputs:commit",dev,{"branch":"absent-branch"},(403,))
    request("dataset",f"/v1/datasets/{out}/branches/main/transactions",dev,{"type":"SNAPSHOT"},(403,))
    request("pipeline","/api/v1/builds",dev,{"pipeline_rid":pid,"build_branch":"main","output_dataset_rids":[out]},(403,))
    assert snapshot()==before
    built=request("pipeline",path,ci,{"context":context},(200,201,202))
    run=request("pipeline",path+"/"+built["id"],reader)
    assert run["status"]=="succeeded" and run["started_by"]==policy["subject"] and run["execution_context"]==context
    versions=g.list_versions(out)
    assert len(versions)==len(before[1])+1
    tx=versions[0]["transaction_id"]
    receipt=request("dataset",f"/v1/datasets/{out}/branches/main/transactions/{tx}",reader)
    assert receipt["metadata"]["transaction_rid"]=="pipeline-run:"+run["id"]+":output"
    files=[f for f in p.list_files(reader,out) if f["transaction_id"]==tx]
    assert len(files)==1
    response=p.download_file(reader,out,files[0]["id"])
    digest=hashlib.sha256(response.body).hexdigest()
    assert response.status==200 and digest=="70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054"
    after=snapshot()
    request("pipeline",path+"/"+run["id"]+"/retry",dev,{},(403,))
    assert snapshot()==after
    dev_pid=g.create_pipeline("dev-orders",orders.order_amount_nodes(g,raw,dev_out,pin))
    assert g.run_pipeline(dev_pid)["status"]=="succeeded"
    orders.write_json(state/"formal-output-report.json",dict(revision=revision,pipeline=pid,run=run["id"],
                      output_transaction=tx,file=files[0]["id"],sha256=digest,development_pipeline=dev_pid,
                      denied_run_version_file_deltas=[0,0,0],publisher_identity="local signed fixture"))
    print("PASS formal output authorization, committed readback and ordinary development build")


if __name__=="__main__":
    main(Path(sys.argv[1]))
