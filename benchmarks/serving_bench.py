"""Local HTTP completion latency and throughput, deterministic transactional work."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import platform
import secrets
import statistics
import tempfile
import threading
import time
from urllib.request import Request, urlopen
from agent_runtime.serving import Credentials, RuntimeService, RuntimeHTTPServer


def run(n, concurrency):
    with tempfile.TemporaryDirectory() as temp:
        token = secrets.token_urlsafe(32)
        credentials = Credentials([{"token":token,"tenant":"bench","subject":"client",
                                   "roles":["submitter","monitor"]}])
        service=RuntimeService(Path(temp)/"bench.sqlite",credentials,workers=4,queue=max(8,concurrency))
        server=RuntimeHTTPServer(("127.0.0.1",0),service,connections=max(16,concurrency+4))
        thread=threading.Thread(target=server.serve_forever)
        thread.start()
        base=f"http://127.0.0.1:{server.server_port}"
        def request(path,body=None):
            raw=json.dumps(body).encode() if body is not None else None
            with urlopen(Request(base+path,data=raw,headers={"Authorization":"Bearer "+token,
                         "Content-Type":"application/json"}),timeout=10) as resp:
                return json.loads(resp.read())
        def job(i):
            start=time.perf_counter()
            rid=request("/v1/runs",{"operation":"double","value":i%1001})["run_id"]
            submitted=time.perf_counter()
            polls=0
            deadline=submitted+15
            while time.perf_counter()<deadline:
                result=request("/v1/runs/"+rid)
                polls+=1
                if result["status"]=="succeeded" and not result["active"]:
                    assert result["answer"]==str(2*(i%1001))
                    return ((submitted-start)*1e3,(time.perf_counter()-start)*1e3,polls)
                if result["status"] in {"failed","exhausted"}:
                    raise RuntimeError("unexpected terminal outcome")
                time.sleep(.01)
            raise TimeoutError("run not completed")
        try:
            for i in range(3):
                job(i)
            start=time.perf_counter()
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                samples=list(pool.map(job,range(n)))
            elapsed=time.perf_counter()-start
            def stats(values):
                ordered=sorted(values)
                return {"p50_ms":statistics.median(ordered),
                        **{f"p{p}_ms":ordered[math.ceil(p*len(ordered)/100)-1] for p in (95,99)}}
            metrics=request("/metrics")
            assert metrics["admission"]["completed"]==n+3
            assert metrics["admission"]["failed"]==metrics["admission"]["rejected"]==0
            return {"concurrency":concurrency,"completed":n,"runs_per_second":n/elapsed,
                    "ack_latency":stats([s[0] for s in samples]),
                    "completion_latency":stats([s[1] for s in samples]),
                    "status_polls":sum(s[2] for s in samples),"peak_active":metrics["admission"]["peak_active"]}
        finally:
            server.shutdown()
            thread.join()
            server.server_close()
            service.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations",type=int,default=100)
    parser.add_argument("--clients",type=int,nargs="+",default=[1,4,8])
    args=parser.parse_args()
    if args.iterations<1 or any(not 1<=c<=32 for c in args.clients):
        parser.error("positive iterations and 1..32 clients required")
    print(json.dumps({"environment":{"python":platform.python_version(),"platform":platform.platform()},
                      "workload":{"iterations_per_case":args.iterations,"warmup_per_case":3,
                                  "workers":4,"poll_interval_ms":10,"loopback":True},
                      "cases":[run(args.iterations,c) for c in args.clients]},indent=2,allow_nan=False))
