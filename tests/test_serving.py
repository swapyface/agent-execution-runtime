import json
from pathlib import Path
import secrets
import sqlite3
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from agent_runtime.serving import Credentials, RuntimeService, RuntimeHTTPServer


def identities():
    return [{"token": secrets.token_urlsafe(32), "tenant": tenant, "subject": subject, "roles": roles}
            for tenant, subject, roles in [
                ("a","alice",["submitter","reviewer"]), ("a","bob",["reviewer"]),
                ("b","eve",["submitter","reviewer"]), ("a","ops",["monitor"])]]


class ServingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.entries = identities()
        self.database = Path(self.temp.name)/"service.db"
        self.start_server()
        self.addCleanup(self.stop_server)

    def start_server(self):
        self.service = RuntimeService(self.database, Credentials(self.entries), workers=1, queue=0)
        self.server = RuntimeHTTPServer(("127.0.0.1",0), self.service, stream_seconds=0.3)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def stop_server(self):
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()
        self.service.close()

    def request(self, path, actor=0, body=None, *, method=None, headers=None, raw=None):
        h = dict(headers or {})
        if actor is not None:
            h["Authorization"] = "Bearer "+self.entries[actor]["token"]
        if body is not None:
            raw = json.dumps(body).encode()
            h["Content-Type"] = "application/json"
        req = Request(self.url+path, data=raw, headers=h, method=method)
        try:
            with urlopen(req, timeout=8) as resp:
                return resp.status, resp.read()
        except HTTPError as exc:
            with exc:
                return exc.code, exc.read()

    def json_request(self,*args,**kwargs):
        status, raw = self.request(*args,**kwargs)
        return status,json.loads(raw)

    def create(self, op="double", key=None):
        code, data = self.json_request("/v1/runs",body={"operation":op,"value":21},
            headers={"Idempotency-Key":key} if key else None)
        self.assertEqual(code,202,data)
        return "/v1/runs/"+data["run_id"]

    def wait_status(self,path,status):
        deadline=time.monotonic()+7
        while time.monotonic()<deadline:
            code,data=self.json_request(path)
            self.assertEqual(code,200)
            if data["status"]==status and not data["active"]:
                return data
            time.sleep(.02)
        self.fail(f"not {status}: {data}")

    def test_health_auth_and_validation(self):
        self.assertEqual(self.json_request("/healthz",None),(200,{"status":"ok"}))
        self.assertEqual(self.json_request("/readyz",None)[0],200)
        self.assertEqual(self.json_request("/v1/runs",None,{"operation":"double","value":1})[0],401)
        self.assertEqual(self.json_request("/v1/runs",1,{"operation":"double","value":1})[0],403)
        for body in [{"operation":"unknown","value":1},{"operation":"double","value":True},
                     {"operation":"double","value":1001},{"operation":"double","value":1,"tenant":"b"}]:
            self.assertEqual(self.json_request("/v1/runs",body=body)[0],400)
        self.assertEqual(self.request("/v1/runs",raw=b'{"value":1,"value":2}',headers={"Content-Type":"application/json"})[0],400)
        self.assertEqual(self.request("/v1/runs",raw=b"x"*17000,headers={"Content-Type":"application/json"})[0],413)

    def test_end_to_end_idempotency_stream_telemetry(self):
        path=self.create(key="test-1")
        result=self.wait_status(path,"succeeded")
        self.assertEqual(result["answer"],"42")
        self.assertEqual(self.create(key="test-1"),path)
        self.assertEqual(self.json_request("/v1/runs",body={"operation":"double","value":22},
            headers={"Idempotency-Key":"test-1"})[0],409)
        self.assertEqual(self.json_request(path,2)[0],404)
        self.assertEqual(self.json_request(path+"/telemetry",2)[0],404)
        self.assertEqual(self.request(path+"/events",2)[0],404)
        code,raw=self.request(path+"/events")
        self.assertEqual(code,200)
        ids=[int(line[4:]) for line in raw.decode().splitlines() if line.startswith("id: ")]
        self.assertEqual(ids,list(range(result["event_count"])))
        self.assertNotIn(b'"detail"',raw)
        code,raw=self.request(path+"/events",headers={"Last-Event-ID":"0"})
        self.assertEqual(code,200)
        self.assertNotIn(b"id: 0\n",raw)
        self.assertEqual(self.request(path+"/events?after=999")[0],400)
        code,telemetry=self.json_request(path+"/telemetry")
        self.assertEqual(code,200)
        self.assertEqual(telemetry["metrics"]["counts"]["run.succeeded"],1)
        self.assertEqual(self.json_request("/metrics",0)[0],403)
        code,metrics=self.json_request("/metrics",3)
        self.assertEqual(code,200)
        self.assertEqual(metrics["admission"]["accepted"],1)
        self.assertEqual(self.request("/metrics/prometheus",0)[0],403)
        code, exposition = self.request("/metrics/prometheus",3)
        self.assertEqual(code,200)
        self.assertIn(b"agent_admission_accepted_total 1",exposition)
        self.assertIn(b"agent_admission_queue_wait_seconds_total",exposition)
        self.assertNotIn(self.entries[0]["token"].encode(),exposition)

    def test_approval_owner_reviewer_and_restart(self):
        path=self.create("credit",key="approve-1")
        self.wait_status(path,"waiting_approval")
        self.assertEqual(self.json_request(path+"/approval",2)[0],404)
        code,approval=self.json_request(path+"/approval",1)
        self.assertEqual(code,200)
        self.assertEqual(approval["arguments"],{"amount":21,"tenant":"a"})
        body={k:approval[k] for k in ("approval_id","digest")}
        body["approve"]=True
        self.assertEqual(self.json_request(path+"/approval",0,body)[0],404)
        self.assertEqual(self.json_request(path+"/approval",2,body)[0],404)
        self.assertEqual(self.json_request(path+"/approval",1,{**body,"digest":"wrong"})[0],409)
        self.assertEqual(self.json_request(path+"/approval",1,body)[0],200)
        self.assertEqual(self.json_request(path+"/approval",1,body)[0],409)
        self.stop_server()
        self.start_server()
        self.assertEqual(self.create("credit",key="approve-1"),path)
        self.assertEqual(self.request(path+"/resume",2,method="POST")[0],404)
        self.assertEqual(self.request(path+"/resume",0,method="POST")[0],202)
        self.assertEqual(self.wait_status(path,"succeeded")["answer"],"21")
        self.assertEqual(self.request(path+"/resume",0,method="POST")[0],202)
        with sqlite3.connect(self.database) as conn:
            self.assertEqual(conn.execute("SELECT tenant,amount FROM api_credits").fetchall(),[("a",21)])

    def test_denial_never_executes_credit(self):
        path=self.create("credit")
        self.wait_status(path,"waiting_approval")
        _,approval=self.json_request(path+"/approval",1)
        body={k:approval[k] for k in ("approval_id","digest")}
        body["approve"]=False
        self.assertEqual(self.json_request(path+"/approval",1,body)[0],200)
        self.assertEqual(self.request(path+"/resume",method="POST")[0],202)
        self.assertEqual(self.wait_status(path,"failed")["error_code"],"APPROVAL_DENIED")
        with sqlite3.connect(self.database) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM api_credits").fetchone()[0],0)

    def test_overload_no_orphan_checkpoint(self):
        gate=threading.Event()
        future=self.service._pool.submit(gate.wait,5)
        try:
            self.assertEqual(self.json_request("/v1/runs",body={"operation":"double","value":1})[0],503)
            with sqlite3.connect(self.database) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0],0)
        finally:
            gate.set()
            future.result(5)
        self.wait_status(self.create(),"succeeded")

    def test_live_stream_reconnect_and_duplicate_resume(self):
        # Reserve the sole execution slot with a gated runtime resume after durable create.
        original=next(iter(self.service._runtimes.values())).resume
        gate=threading.Event()
        rt=next(iter(self.service._runtimes.values()))
        def blocked(*args,**kwargs):
            gate.wait(5)
            return original(*args,**kwargs)
        rt.resume=blocked
        path=self.create()
        try:
            self.assertEqual(self.request(path+"/resume",method="POST")[0],202)
            code,raw=self.request(path+"/events")
            self.assertEqual(code,200)
            self.assertIn(b'"kind":"run_started"',raw)
            self.assertIn(b'"status":"running"',raw)
            self.assertNotIn(b"run_closed",raw)
        finally:
            gate.set()
        self.wait_status(path,"succeeded")
        code,raw=self.request(path+"/events?after=0")
        self.assertEqual(code,200)
        self.assertIn(b'"kind":"run_closed"',raw)
        self.assertNotIn(b"id: 0\n",raw)

    def test_server_exclusive_lock(self):
        with self.assertRaises(BlockingIOError):
            RuntimeService(self.database,Credentials(self.entries))

    def test_invalid_credentials(self):
        with self.assertRaises(ValueError):
            Credentials([{**self.entries[0],"token":"short"}])
        with self.assertRaises(ValueError):
            Credentials([self.entries[0],self.entries[0]])
