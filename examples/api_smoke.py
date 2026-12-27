"""End-to-end HTTP smoke client; credentials supplied by the operator."""
import argparse
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def request(url, path, token=None, body=None, method=None):
    headers = {"Authorization": "Bearer "+token} if token else {}
    raw = None
    if body is not None:
        raw = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    with urlopen(Request(url+path, data=raw, method=method, headers=headers), timeout=5) as response:
        return response.read()


def wait_status(url, path, token, status):
    deadline = time.monotonic()+15
    while time.monotonic()<deadline:
        result = json.loads(request(url,path,token))
        if result["status"] == status and not result["active"]:
            return result
        if result["status"] in {"failed","exhausted"}:
            raise RuntimeError("unexpected terminal status")
        time.sleep(.025)
    raise TimeoutError("run did not reach expected status")


def wait_ready(url):
    deadline=time.monotonic()+30
    while True:
        try:
            request(url,"/readyz")
            return
        except (OSError, HTTPError, URLError):
            # Container port publication can precede the listening socket;
            # a reset/refusal is transient only for this readiness probe.
            if time.monotonic()>=deadline:
                raise
            time.sleep(.25)


def smoke(url, entries):
    submit = next(e for e in entries if "submitter" in e["roles"])
    review = next(e for e in entries if "reviewer" in e["roles"] and e["tenant"]==submit["tenant"]
                  and e["subject"]!=submit["subject"])
    monitor = next(e for e in entries if "monitor" in e["roles"])
    wait_ready(url)
    token=submit["token"]
    path="/v1/runs/"+json.loads(request(url,"/v1/runs",token,{"operation":"credit","value":7}))["run_id"]
    wait_status(url,path,token,"waiting_approval")
    approval=json.loads(request(url,path+"/approval",review["token"]))
    body={k:approval[k] for k in ("approval_id","digest")}
    request(url,path+"/approval",review["token"],{**body,"approve":True})
    request(url,path+"/resume",token,method="POST")
    assert wait_status(url,path,token,"succeeded")["answer"]=="7"
    assert b"run_closed" in request(url,path+"/events",token)
    assert json.loads(request(url,path+"/telemetry",token))["metrics"]["counts"]["run.succeeded"]==1
    assert b"agent_admission_completed_total" in request(url,"/metrics/prometheus",monitor["token"])
    print("HTTP approval, resume, streaming, telemetry and metrics smoke passed")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url",default="http://127.0.0.1:8080")
    args=parser.parse_args()
    smoke(args.url,json.loads(os.environ["AGENT_RUNTIME_AUTH"]))
