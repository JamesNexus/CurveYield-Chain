#!/usr/bin/env python3
"""One-shot unsigned Nitro batch quote from retained snapshot; never signs or broadcasts."""
import base64, concurrent.futures, copy, hashlib, importlib.util, json, os, pathlib, subprocess, sys, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE=pathlib.Path(__file__).resolve().parent
SOURCE_RUN="49776013514"
SOURCE_CAMPAIGN="48403121014"
CHAIN=42161
READ_METHODS=frozenset({
    "eth_chainId","eth_syncing","net_version","eth_blockNumber","eth_getBalance","eth_getCode",
    "eth_getStorageAt","eth_getTransactionCount","eth_gasPrice","web3_clientVersion","web3_sha3",
    "eth_getTransactionReceipt","eth_getBlockTransactionCountByNumber","eth_getBlockTransactionCountByHash",
    "eth_getBlockByNumber","eth_getBlockByHash","eth_call","eth_estimateGas","eth_getTransactionByBlockHashAndIndex",
    "eth_getTransactionByBlockNumberAndIndex","eth_getTransactionByHash","eth_getLogs","eth_getBlockReceipts",
    "eth_getProof","eth_feeHistory","eth_maxPriorityFeePerGas","eth_createAccessList","eth_config",
    "eth_accounts","eth_protocolVersion","net_listening","net_peerCount","eth_getUncleByBlockHashAndIndex",
    "eth_getUncleByBlockNumberAndIndex","eth_getUncleCountByBlockHash","eth_getUncleCountByBlockNumber",
    "eth_coinbase","eth_mining","eth_hashrate"
})

def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod);return mod

def number(value):
    if isinstance(value,bool): raise ValueError("boolean not quantity")
    if isinstance(value,int): n=value
    elif isinstance(value,str): n=int(value,16 if value.startswith("0x") else 10)
    else: raise ValueError("not quantity")
    if n<0: raise ValueError("negative quantity")
    return n

def error(req,code=-32601,msg="Quote-only boundary: operation refused"):
    return {"jsonrpc":"2.0","id":req.get("id"),"error":{"code":code,"message":msg}}

def same(a,b):return isinstance(a,str) and a.lower()==b.lower()

class Evidence:
    def __init__(self,path,poster,inbox,nonce):
        self.path=path;self.poster=poster;self.inbox=inbox;self.nonce=nonce
        self.lock=threading.Lock();self.estimates=[];self.attempts=[];self.unsigned=None;self.blocked=0
    def save(self):
        tmp=self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"estimates":self.estimates,"estimateAttempts":self.attempts,"unsigned":self.unsigned,
                                   "blockedWriteRequests":self.blocked,"signedOrBroadcast":False},indent=2)+"\n")
        tmp.replace(self.path)
    def capture_estimate(self,req,res,simulation=False):
        if req.get("method")!="eth_estimateGas":return
        a=(req.get("params") or [{}])[0]
        matches=isinstance(a,dict) and same(a.get("from"),self.poster) and same(a.get("to"),self.inbox)
        err=res.get("error") or {}
        msg=str(err.get("message","")).lower()
        category=next((k for k,patterns in (
          ("insufficient_funds",("insufficient funds","balance")),
          ("reverted",("execution reverted","revert")),
          ("rate_limit",("rate limit","429","quota")),
          ("transport",("timeout","unavailable","503")),
        ) if any(p in msg for p in patterns)),"other_error" if err else "none")
        row={"matchedPosterAndInbox":matches,"balanceOnlySimulation":simulation,"success":"result" in res,"errorCode":err.get("code"),"category":category,"observedAt":time.time()}
        if isinstance(a,dict) and "maxFeePerGas" in a:
            try:row["estimatedAtMaxFeeWei"]=number(a["maxFeePerGas"])
            except (TypeError,ValueError):pass
        with self.lock:
            self.attempts.append(row);self.attempts=self.attempts[-60:]
            if matches and "result" in res:
                try:g=number(res["result"])
                except (TypeError,ValueError):g=0
                if g:self.estimates.append({"gas":g,"balanceOnlySimulation":simulation,"observedAt":time.time()});self.estimates=self.estimates[-30:]
            self.save()
    def reject_sign(self,req):
        # Record only public address identity and numerical quote fields; ALWAYS reject.
        if req.get("method")=="eth_signTransaction":
            a=(req.get("params") or [{}])[0]
            if isinstance(a,dict) and same(a.get("from"),self.poster) and same(a.get("to"),self.inbox):
                try:
                    nonce=number(a["nonce"]);gas=number(a["gas"])
                    if nonce==self.nonce and gas>0 and ("chainId" not in a or number(a["chainId"])==CHAIN):
                        v={"nonce":nonce,"gasLimit":gas,"observedAt":time.time()}
                        for k in ("maxFeePerGas","maxPriorityFeePerGas","gasPrice","maxFeePerBlobGas"):
                            if k in a and a[k] is not None:v[k]=number(a[k])
                        with self.lock:self.unsigned=v;self.save()
                except (KeyError,TypeError,ValueError):pass
        return error(req,-32000,"Quote-only signer: signing is disabled")
    def blocked_request(self):
        with self.lock:self.blocked+=1;self.save()

def route_request(r,router,upstream,ev):
    if r.get("method") not in READ_METHODS:
        ev.blocked_request();return error(r)
    try:
        if r["method"]=="eth_getBlockReceipts":result=router.block_receipts(r)
        elif r["method"]=="eth_getLogs" and r.get("params") and isinstance(r["params"][0],dict) and "blockHash" in r["params"][0]:
            result=router.hash_logs(r)
        else:
            parts=[p.future.result(timeout=24) for p in router.submit(upstream.split_logs(r))]
            if len(parts)==1:result=parts[0]
            else:result=next((p for p in parts if "error" in p),None) or {"jsonrpc":"2.0","id":r.get("id"),"result":[l for p in parts for l in p["result"]]}
        ev.capture_estimate(r,result)
        # Only a failed, ordinary estimate for our exact public poster/inbox may
        # be retried with hypothetical funding. This modifies no chain state,
        # does not change contract code/storage or sender authority, and the
        # signer/write boundaries still refuse every submission.
        params=r.get("params") or []
        if r["method"]=="eth_estimateGas" and "error" in result and len(params)==2 and params[1]=="latest":
            a=params[0]
            if isinstance(a,dict) and same(a.get("from"),ev.poster) and same(a.get("to"),ev.inbox) and number(a.get("value",0))==0:
                simulation={**r,"params":[*params,{ev.poster:{"balance":hex(10**18)}}]}
                parts=router.submit([simulation])
                simulated=parts[0].future.result(timeout=24)
                ev.capture_estimate(r,simulated,simulation=True)
                if "result" in simulated:return simulated
        return result
    except (ValueError,KeyError,TypeError,concurrent.futures.TimeoutError):return error(r,-32002,"Read-only parent RPC failed")

def handler_for(process,route):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            if self.path!=route:self.send_error(404);return
            try:
                n=int(self.headers["Content-Length"])
                if n<1 or n>2_000_000:raise ValueError("invalid length")
                body=json.loads(self.rfile.read(n));batch=isinstance(body,list);items=body if batch else [body]
                if not items or not all(isinstance(r,dict) and isinstance(r.get("method"),str) for r in items):raise ValueError("invalid request")
                out=[process(r) for r in items];result=out if batch else out[0]
            except (ValueError,TypeError,KeyError):result=error({},-32600,"Invalid request")
            data=json.dumps(result,separators=(",",":")).encode()
            self.send_response(200);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(data)));self.end_headers()
            try:self.wfile.write(data)
            except (BrokenPipeError,ConnectionResetError):pass
    return Handler

def server(port,handler):
    s=ThreadingHTTPServer(("127.0.0.1",port),handler);threading.Thread(target=s.serve_forever,daemon=True).start();return s

def main():
    # No production credentials may be loaded into this process.
    for key in ("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY","MAINNET_TUNNEL_TOKEN"):
        if os.environ.get(key):raise SystemExit("Unexpected production credential; refusing quote")
    m=load("quote_handoff",HERE/"mainnet-handoff-v3.py")
    upstream=load("quote_upstream",HERE/"mainnet-parent-rpc-v1.py")
    # Use only the immutable input snapshot on this separate runner. No production origin or journal starts.
    m.h.NODE="cy-mainnet-quote-only"
    m.h.DB=m.T/"quote-only-db";m.h.SNAP=m.T/"quote-only-snapshot"
    (m.STATE/"job-start").write_text(str(time.time()))
    # No remote evidence branch writes; workflow artifacts are the sole durable output.
    m.record=lambda name,obj,scope=None: (m.E/(name+".json")).write_text(json.dumps(obj,indent=2)+"\n")
    m.persist_diagnostics=lambda state:None
    proof=m.E/"quote-summary.json"
    summary={"scope":"unsigned estimate only; immutable snapshot; no signer or transaction submission",
             "chainId":7333,"parentChainId":CHAIN,"sourceRun":SOURCE_RUN,"sourceCampaign":SOURCE_CAMPAIGN}
    def save():proof.write_text(json.dumps(summary,indent=2)+"\n")
    save()
    parent=None;signer=None
    try:
        # Bind source to accepted release, immutable config, snapshot layout and hash.
        run=m.bootstrap_api(f"repos/{m.REPO}/actions/runs/{SOURCE_RUN}")
        assert run["status"]=="completed" and run["head_branch"]==os.environ["GITHUB_REF_NAME"]
        srcsha=run["head_sha"]
        assert m.compatible_snapshot_source(srcsha),"incompatible source configuration"
        item=m.bootstrap_api("-X","GET",f"repos/{m.REPO}/contents/handoff-evidence/mainnet-release-{SOURCE_RUN}.json","-f","ref=handoff-evidence-"+SOURCE_CAMPAIGN)
        env=json.loads(base64.b64decode(item["content"]));rel=env["data"];manifest=rel["snapshot"]
        assert env["repository"]==m.REPO and str(env["run"])==SOURCE_RUN and str(env["campaign"])==SOURCE_CAMPAIGN
        assert str(rel["run"])==SOURCE_RUN and rel["configSha"]==srcsha and rel["chainId"]==7333
        assert manifest["run"]==SOURCE_RUN and str(manifest["campaign"])==SOURCE_CAMPAIGN and manifest["configSha"]==srcsha and manifest["chainId"]==7333 and manifest["parentChainId"]==CHAIN
        summary.update(sourceSha=srcsha,targetBlock=manifest["block"],publishedCheckpoint=rel["block"],publishedBatch=rel["batch"],snapshotSha256=manifest["sha256"]);save()
        m.h.SNAP.mkdir(exist_ok=False)
        subprocess.run(["gh","run","download",SOURCE_RUN,"--name","mainnet-cycle-snapshot-"+SOURCE_RUN,"--dir",str(m.h.SNAP),"--repo",m.REPO],check=True,timeout=120)
        archive=m.h.SNAP/"snapshot.tar.gz"
        assert json.loads((m.h.SNAP/"manifest.json").read_text())==manifest
        assert archive.stat().st_size==manifest["bytes"] and m.h.file_digest(archive)==manifest["sha256"]
        m.h.inspect_archive(archive,manifest["layout"])
        m.install_cycle_snapshot(manifest,False)
        (m.STATE/"genesis.json").write_text(json.dumps(manifest["genesis"]))
        # Start read-only parent boundary before any node process; reject-only signer.
        ev=Evidence(m.E/"quote-numeric-events.json",m.poster,m.h.SEQUENCER_INBOX,0)
        router=upstream.Router()
        parent=server(4000,handler_for(lambda r:route_request(r,router,upstream,ev),upstream.ROUTE))
        m.verify_parent()
        count=m.h.batch_count()
        nonce=m.h.num(m.RPC,"eth_getTransactionCount",[m.poster,"latest"])
        pending=m.h.num(m.RPC,"eth_getTransactionCount",[m.poster,"pending"])
        assert count==rel["batch"]+1,"parent published checkpoint has changed; do not quote stale snapshot"
        assert nonce==pending,"poster has pending transaction; quote scope ambiguous"
        ev.nonce=nonce;ev.save()
        summary.update(parentBatchCount=count,posterNonce=nonce,posterPendingNonce=pending,posterBalanceWei=m.h.num(m.RPC,"eth_getBalance",[m.poster,"latest"]))
        save()
        signer=server(4001,handler_for(ev.reject_sign,"/"))
        cfg=copy.deepcopy(m.BASE)
        cfg["http"]["port"]=8450
        cfg["chain"]["info-files"]=["/etc/curveyield/chain-info.json"]
        cfg["persistent"]["chain"]="/var/lib/curveyield/chain"
        cfg["persistent"]["global-config"]="/var/lib/curveyield/global"
        cfg["node"]["sequencer"]=True;cfg["node"]["delayed-sequencer"]["enable"]=False
        cfg["node"]["staker"]["enable"]=False
        cfg["execution"]["sequencer"]["enable"]=True;cfg["execution"]["forwarding-target"]=""
        cfg["log-level"]="DEBUG"
        bp=cfg["node"]["batch-poster"];bp.update({"enable":True,"max-delay":"0s","wait-for-max-delay":False,"max-empty-batch-delay":"1s"})
        bp.pop("parent-chain-wallet",None)
        cfg["node"]["staker"].pop("parent-chain-wallet",None)
        bp["data-poster"]["external-signer"]={"url":"http://127.0.0.1:4001","address":m.poster,"method":"eth_signTransaction"}
        bp["data-poster"]["use-db-storage"]=False
        bp["data-poster"]["min-tip-cap-gwei"]=0
        bp["data-poster"]["max-tip-cap-gwei"]=0.0001
        # All node networking is local; no tunnel is started, parent requests are allowlisted reads.
        path=m.STATE/"quote-only.json";path.write_text(json.dumps(cfg));path.chmod(0o444)
        chain=m.STATE/"chain-info.json";chain.write_text(json.dumps(m.info));chain.chmod(0o444)
        binary=m.STATE/"nitro-genesis-fixed";expected=m.c["infrastructure"]["hosting"]["productionRuntime"]["validatorGenesisFix"]["artifact"]
        with binary.open("rb") as f:assert hashlib.file_digest(f,"sha256").hexdigest()==expected["binarySha256"]
        if subprocess.run(["docker","image","inspect",m.NITRO_IMAGE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:m.pull_image(m.NITRO_IMAGE)
        subprocess.run(["docker","run","-d","--name",m.h.NODE,"--network","host",
            "--mount",f"type=bind,source={binary},target=/usr/local/bin/nitro,readonly",
            "--mount",f"type=bind,source={m.h.DB},target=/var/lib/curveyield",
            "--mount",f"type=bind,source={path},target=/etc/curveyield/nitro.json,readonly",
            "--mount",f"type=bind,source={chain},target=/etc/curveyield/chain-info.json,readonly",
            "--entrypoint","/usr/local/bin/nitro",m.NITRO_IMAGE,"--conf.file=/etc/curveyield/nitro.json",
            "--validation.wasm.allowed-wasm-module-roots","/home/user/nitro-legacy/machines,/home/user/target/machines"],check=True,timeout=30,stdout=subprocess.DEVNULL)
        m.mainnet_wait("Verify quote snapshot block and roots",lambda:m.snapshot_matches({"block":manifest["block"]}),timeout=60)
        # Local snapshot is disposable: no clean stop required, no publication or release is created.
        deadline=time.monotonic()+120
        while time.monotonic()<deadline and ev.unsigned is None:
            if not m.h.running():raise RuntimeError("quote-only Nitro exited")
            time.sleep(2)
        with ev.lock:estimates=list(ev.estimates);unsigned=copy.deepcopy(ev.unsigned)
        summary.update(estimateAttempts=list(ev.attempts),unsignedFeeEnvelope=unsigned,localHead=m.h.num(m.CHILD,"eth_blockNumber"))
        save()
        assert summary["localHead"]==manifest["block"]["number"],"disposable node head differs from retained quote target"
        assert estimates,"no successful native estimateGas response for authorized poster/inbox"
        assert m.h.batch_count()==count and m.h.num(m.RPC,"eth_getTransactionCount",[m.poster,"latest"])==nonce and m.h.num(m.RPC,"eth_getTransactionCount",[m.poster,"pending"])==nonce,"parent state changed during quote"
        summary["posterBalanceAfterWei"]=m.h.num(m.RPC,"eth_getBalance",[m.poster,"latest"])
        assert summary["posterBalanceAfterWei"]==summary["posterBalanceWei"],"poster balance changed during quote"
        gas=estimates[-1]["gas"];summary.update(gasEstimate=gas,balanceOnlySimulation=estimates[-1]["balanceOnlySimulation"],hypotheticalPosterBalanceWei=10**18 if estimates[-1]["balanceOnlySimulation"] else None);save()
        price=m.h.num(m.RPC,"eth_gasPrice")
        summary.update(gasEstimate=gas,observedGasPriceWei=price,estimatedFeeWei=gas*price, unsignedFeeEnvelope=unsigned,
            observedAt=time.time(),parentStateUnchanged=True,status="QUOTE_ESTIMATED",quoteNotReceipt=True)
        if unsigned is not None and "maxFeePerGas" in unsigned:summary["maxEnvelopeCostWei"]=unsigned["gasLimit"]*unsigned["maxFeePerGas"]
        save()
    except BaseException as e:
        summary.update(status="NOT_QUOTED",errorType=type(e).__name__,reason=str(e) if isinstance(e,AssertionError) and str(e) else "bounded quote path failed; see sanitized stage records")
        save();raise SystemExit(1)
    finally:
        # Keep only fixed-category counts, never the raw debug stream.
        try:
            log_result=subprocess.run(["docker","logs","--tail","800",m.h.NODE],capture_output=True,text=True,timeout=10)
            logs=(log_result.stdout+log_result.stderr).lower()
            patterns={"batch_nil":"batchposter: batch nil","batch_behind_or_lock":"not posting batches right now",
                      "batch_post_error":"error posting batch","gas_estimation_failed":"gas estimation",
                      "insufficient_funds":"insufficient funds","nonce_error":"nonce too high",
                      "accumulator_missing":"accumulator not found","parent_rpc_failure":"parent rpc",
                      "syncing":"syncing","batch_correctness":"checking the correctness of batch",
                      "signing_rejected":"quote-only signer","delay_buffer":"delay buffer",
                      "batch_size":"building batch","message_count":"message count",
                      "sequence_number":"sequence number"}
            summary["nitroDiagnosticCounts"]={k:logs.count(v) for k,v in patterns.items()}
            save()
        except (OSError,subprocess.SubprocessError):pass
        subprocess.run(["docker","rm","-f",m.h.NODE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=15,check=False)
        if signer:signer.shutdown()
        if parent:parent.shutdown()

def self_test():
    import tempfile, types
    from concurrent.futures import Future
    poster="0x"+"11"*20;inbox="0x"+"22"*20
    with tempfile.TemporaryDirectory() as d:
        ev=Evidence(pathlib.Path(d)/"quote.json",poster,inbox,7)
        calls=[]
        class Router:
            def submit(self,requests):
                calls.extend(requests);f=Future();f.set_result({"jsonrpc":"2.0","id":requests[0].get("id"),"result":"0x5208"});return [types.SimpleNamespace(future=f)]
        router=Router();up=types.SimpleNamespace(split_logs=lambda r:[r])
        for method in ("eth_sendRawTransaction","eth_sendTransaction","eth_sign","personal_sign","unknown"):
            result=route_request({"id":1,"method":method},router,up,ev);assert "error" in result
        assert not calls and ev.blocked==5
        req={"id":2,"method":"eth_estimateGas","params":[{"from":poster,"to":inbox,"data":"synthetic fixture not stored"}]}
        assert route_request(req,router,up,ev)["result"]=="0x5208" and ev.estimates[-1]["gas"]==21000
        req["params"][0]["to"]="0x"+"33"*20;route_request(req,router,up,ev);assert len(ev.estimates)==1
        fixture={"id":3,"method":"eth_signTransaction","params":[{"from":poster,"to":inbox,"nonce":"0x7","gas":"0x6000","maxFeePerGas":"0x20","chainId":"0xa4b1","data":"synthetic fixture not stored"}]}
        assert "error" in ev.reject_sign(fixture) and ev.unsigned["gasLimit"]==24576
        fixture["params"][0]["nonce"]="0x8";assert "error" in ev.reject_sign(fixture) and ev.unsigned["nonce"]==7
        raw=ev.path.read_text();assert "synthetic fixture" not in raw and "signedOrBroadcast" in raw
        class RevertingRouter:
            def __init__(self):self.requests=[]
            def submit(self,requests):
                self.requests.extend(requests);f=Future()
                q=requests[0]
                f.set_result({"jsonrpc":"2.0","id":q.get("id"),**({"result":"0x6000"} if len(q.get("params",[]))==3 else {"error":{"code":3,"message":"insufficient funds"}})})
                return [types.SimpleNamespace(future=f)]
        rr=RevertingRouter()
        measured={"id":4,"method":"eth_estimateGas","params":[{"from":poster,"to":inbox,"value":"0x0","data":"synthetic fixture not stored"},"latest"]}
        assert route_request(measured,rr,up,ev)["result"]=="0x6000"
        assert rr.requests[1]["params"][:2]==rr.requests[0]["params"]
        assert rr.requests[1]["params"][2]=={poster:{"balance":hex(10**18)}}
        assert ev.estimates[-1]["balanceOnlySimulation"] and ev.estimates[-1]["gas"]==24576
        before=len(rr.requests)
        measured["params"][0]["to"]="0x"+"33"*20
        assert "error" in route_request(measured,rr,up,ev)
        assert len(rr.requests)==before+1
        assert "synthetic fixture" not in ev.path.read_text()
        print("17 boundary and balance-only checks passed; no write or signing requests forwarded, original estimate preserved, simulation restricted to matching sender and recipient.")

if __name__=="__main__":
    if sys.argv[1:]==["--self-test"]:self_test()
    else:main()

