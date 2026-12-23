#!/usr/bin/env python3
"""Rolling mainnet deployment using the proven two-node handoff.

Uses the existing testnet handoff transport/checkpoint/receipt helpers.
No testnet credentials, test transaction driver, or disposable parent.
Actual execution is explicitly dispatched after deployment; never on push.
"""
import atexit, base64, copy, datetime, hashlib, importlib.util, json, os, pathlib, re, shutil, signal, socket, subprocess, sys, threading, time
import urllib.request
from eth_account import Account
from eth_abi import decode, encode
from eth_utils import keccak, to_checksum_address

HERE=pathlib.Path(__file__).resolve().parent
def load_module(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
h=load_module("handoff_shared",HERE/"testnet-handoff-v11.py")
journal_module=load_module("mainnet_journal",HERE/"mainnet-journal-v1.py")
prepare=load_module("prepare_mainnet",HERE.parent/"bridge/prepare-mainnet-v9.py")
T=h.T
E=h.E
STAGE=h.STAGE
RUN=h.RUN
REPO=h.REPO
CAMPAIGN=h.CAMPAIGN
PREDECESSOR=h.PREDECESSOR
BACKUP_OBSERVER=(REPO=="JamesNexus/CurveYield-Chain" and os.environ.get("BACKUP_OBSERVER_MODE")=="1")
BACKUP_HA=(REPO=="JamesNexus/CurveYield-Chain" and os.environ.get("BACKUP_HA_CANDIDATE")=="1" and os.environ.get("GITHUB_REF_NAME")=="full-backup-ha-candidate-20261223")
assert STAGE in (1,2) and (REPO=="curveyield3/CurveYield-Chain" or ((BACKUP_OBSERVER or BACKUP_HA) and __name__!="__main__"))
if BACKUP_OBSERVER:
    assert PREDECESSOR=="0" and not any(os.environ.get(k) for k in ("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY","MAINNET_TUNNEL_TOKEN"))
if BACKUP_HA:
    assert PREDECESSOR=="0" and not BACKUP_OBSERVER and not any(os.environ.get(k) for k in ("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY"))
assert PREDECESSOR.isdecimal() and PREDECESSOR!=RUN
CONFIG=os.environ["MAINNET_CONFIG"]
DEPLOYMENT=os.environ["MAINNET_DEPLOYMENT"]
if not re.fullmatch(r"bridge/config-v[0-9]+\.json",CONFIG) or not re.fullmatch(r"node/mainnet-[a-zA-Z0-9_-]+\.json",DEPLOYMENT):
    raise SystemExit("Invalid repository configuration path")
c=json.loads(pathlib.Path(CONFIG).read_text())
m=c["mainnet"]; d=m["deploymentPreparation"]; roles=d["roles"]; p=d["rollupParameters"]
assert (m["parentChainId"],m["childChainId"])==(42161,7333)
poster=prepare.address(roles["batchPoster"])
validator=prepare.address(roles["privateValidator"])
assert poster!=validator
plan=json.loads(pathlib.Path(DEPLOYMENT).read_text())
info=plan["chainInfo"]
if len(info)!=1 or info[0]["chain-id"]!=7333 or info[0]["parent-chain-id"]!=42161 or not info[0]["parent-chain-is-arbitrum"]:
    raise SystemExit("Invalid receipt-derived chain info")
r=info[0]["rollup"]; dep=plan["receiptDerived"]
h.PARENT=h.LOCAL_PARENT="http://127.0.0.1:4000/parent/evm/42161"
h.CHILD="http://127.0.0.1:8450"
h.INBOX=prepare.address(r["inbox"]).lower()
h.SEQUENCER_INBOX=prepare.address(r["sequencer-inbox"]).lower()
h.POSTER=poster.lower()
h.NODE="cy-mainnet-handoff"
h.DB=T/"mainnet-db"
RPC=h.LOCAL_PARENT
CHILD=h.CHILD
STATE=T/"mainnet-runtime"
STATE.mkdir(mode=0o700,exist_ok=True)
BASE=json.loads((HERE/"mainnet-private-v2.json").read_text())
NITRO_IMAGE="offchainlabs/nitro-node:v3.12.4-960ca0a@sha256:bb490fc886460c57f8d10f0cd8df9fc2180ba790583f0c35d89302d954218017"

def addr(x): return prepare.address(x)
# Observe existing calls only. No additional blockchain RPC requests.
WATCHDOG_POLICY=json.loads((HERE/"watchdog-baseline-v1.json").read_text())
watchdog_policy=load_module("watchdog_policy",HERE/"mainnet-watchdog-v1.py")
HEARTBEAT={"stage":"startup","stage_since":time.time(),"group_since":time.time(),"progress_since":time.time(),"serving":False,"phase":"init","phase_started":time.time(),"stage_events":[]}
HEARTBEAT_LOCK=threading.Lock()
WATCHDOG_TRIP={}
original_rpc=h.rpc

def heartbeat_update(**values):
    with HEARTBEAT_LOCK: HEARTBEAT.update(values)

def heartbeat_stage(label):
    event=None
    with HEARTBEAT_LOCK:
        if HEARTBEAT["stage"]!=label:
            now=time.time()
            prior=HEARTBEAT["stage"]
            group_changed=watchdog_policy.group(prior)!=watchdog_policy.group(label)
            event={"from":prior,"to":label,"elapsed_seconds":round(now-HEARTBEAT["stage_since"],3),"epoch":now}
            events=(HEARTBEAT["stage_events"]+[event])[-256:]
            serving=HEARTBEAT["serving"] or label=="Active local node health"
            limit,source=watchdog_policy.budget(WATCHDOG_POLICY,HEARTBEAT["phase"],label,serving)
            HEARTBEAT.update(stage=label,stage_since=now,progress_since=now,serving=serving,
                stage_events=events,watchdog_seconds=limit,watchdog_basis=source,stage_deadline_seconds=None)
            if group_changed: HEARTBEAT["group_since"]=now
    if event is not None:
        print("Stage",event["to"],"previous seconds",event["elapsed_seconds"],"watchdog",limit,source,flush=True)
        E.mkdir(parents=True,exist_ok=True)
        with (E/"mainnet-stage-timings.jsonl").open("a") as stream:
            stream.write(json.dumps(event,separators=(",",":"))+"\n")

def is_parent_read(method):
    return method.startswith("eth_get") or method in (
        "eth_call","eth_estimateGas","eth_chainId","eth_blockNumber","eth_syncing",
        "eth_gasPrice","eth_feeHistory","eth_maxPriorityFeePerGas","eth_createAccessList",
        "eth_config","net_version","net_listening","net_peerCount","web3_clientVersion")

def rpc_attempt_started(observed):
    base=watchdog_policy.hard_stage_started(observed)
    if (observed.get("rpc_retry_phase")==observed.get("phase") and
        observed.get("rpc_retry_group")==watchdog_policy.group(observed["stage"]) and
        observed.get("rpc_retry_group_since")==observed.get("group_since")):
        return max(base,observed.get("rpc_retry_attempt_since",base))
    return base

def apply_workflow_retry_event(observed,event):
    active=observed.get("active_parent_rpc")
    if not isinstance(active,dict) or event.get("id")!=active.get("id"):return None
    n=event.get("failure_count");epoch=event.get("epoch");delay=event.get("delay_seconds")
    if type(n) is not int or not 0<n<15 or type(delay) is not int or delay!=n or not isinstance(epoch,(int,float)):return None
    if epoch<active.get("started",0) or n<=active.get("last_failure",0):return None
    if (active.get("phase"),active.get("group_since"),active.get("group"))!=(observed.get("phase"),observed.get("group_since"),watchdog_policy.group(observed["stage"])):return None
    return {"active_parent_rpc":{**active,"last_failure":n},"rpc_retry_phase":observed["phase"],
        "rpc_retry_group":active["group"],"rpc_retry_group_since":observed["group_since"],
        "rpc_retry_attempt_since":epoch+delay,"rpc_retry_method":active["method"],"rpc_retry_attempt":n+1,"rpc_retry_delay_seconds":delay}

def observe_router_retry():
    # Local log only; never query either blockchain for watchdog progress.
    path=E/"parent-rpc.log"
    with HEARTBEAT_LOCK: active=HEARTBEAT.get("active_parent_rpc")
    if not isinstance(active,dict):return
    try:
        with path.open("rb") as f:
            f.seek(max(0,path.stat().st_size-65536))
            lines=f.read().decode("utf-8",errors="replace").splitlines()
    except OSError:return
    for line in lines:
        if not line.startswith("RPC_WORKFLOW_RETRY "):continue
        try:event=json.loads(line[len("RPC_WORKFLOW_RETRY "):])
        except ValueError:continue
        if not isinstance(event,dict):continue
        with HEARTBEAT_LOCK:
            update=apply_workflow_retry_event(HEARTBEAT,event)
            if update is not None:HEARTBEAT.update(update)

def observed_rpc(url,method,params=()):
    failures=0
    while True:
        try:
            if url==RPC:
                with HEARTBEAT_LOCK:
                    counts=HEARTBEAT.setdefault("workflow_parent_rpc_counts",{})
                    stage=watchdog_policy.group(HEARTBEAT["stage"])
                    bucket=counts.setdefault(stage,{})
                    bucket[method]=bucket.get(method,0)+1
            if url==RPC and is_parent_read(method):
                import uuid
                request_id="cyworkflow-"+uuid.uuid4().hex
                with HEARTBEAT_LOCK:
                    HEARTBEAT["active_parent_rpc"]={"id":request_id,"started":time.time(),"last_failure":0,
                        "method":method,"phase":HEARTBEAT["phase"],"group":watchdog_policy.group(HEARTBEAT["stage"]),"group_since":HEARTBEAT["group_since"]}
                try:result=original_rpc(url,method,params,request_id=request_id)
                finally:
                    with HEARTBEAT_LOCK:
                        if (HEARTBEAT.get("active_parent_rpc") or {}).get("id")==request_id:HEARTBEAT.pop("active_parent_rpc",None)
            else:result=original_rpc(url,method,params)
            break
        except (OSError,RuntimeError,ValueError) as exc:
            if url in (CHILD,RPC):
                heartbeat_update(last_rpc_error={"side":"child" if url==CHILD else "parent",
                    "method":method,"type":type(exc).__name__,
                    "code":getattr(exc,"code",None),"epoch":time.time()})
            if url!=RPC or not is_parent_read(method) or not isinstance(exc,(OSError,ValueError,h.RpcError)):
                raise
            # The router only returns a semantic revert after corroboration;
            # that is a correctness result, not an availability fault.
            if isinstance(exc,h.RpcError) and (str(exc.code)=="3" or "execution reverted" in exc.message.lower()):
                raise
            # The router's exact-call gate must not be defeated by resubmission.
            if isinstance(exc,h.RpcError) and exc.code==-32099:
                raise
            failures+=1
            if failures>=15:
                raise h.RpcError(method,-32099,"Parent RPC consecutive failure limit reached (15)") from exc
            with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
            limit,basis=watchdog_policy.budget(WATCHDOG_POLICY,observed["phase"],observed["stage"],observed["serving"])
            # Real failed retry resets the attempt timer for the same step,
            # not total phase elapsed time or the consecutive failure count.
            # The deliberate sleep takes place before the new attempt starts.
            delay=float(failures)
            if elapsed()+delay>=350*60:
                raise StageWatchdogExpired("Parent retry would exceed absolute job deadline")
            with HEARTBEAT_LOCK:
                if (HEARTBEAT["phase"],HEARTBEAT["stage"],HEARTBEAT["group_since"])!=(observed["phase"],observed["stage"],observed["group_since"]):
                    raise h.RpcError(method,-32002,"Parent RPC stage changed before retry") from exc
                HEARTBEAT.update(rpc_retry_phase=observed["phase"],rpc_retry_group=watchdog_policy.group(observed["stage"]),
                    rpc_retry_group_since=observed["group_since"],rpc_retry_attempt_since=time.time()+delay,
                    rpc_retry_method=method,rpc_retry_attempt=failures+1,rpc_retry_delay_seconds=delay)
            time.sleep(delay)
    if url==CHILD:
        if method=="eth_blockNumber" and isinstance(result,str) and re.fullmatch(r"0x[0-9a-fA-F]+",result):
            heartbeat_update(child_height=int(result,16),child_height_epoch=time.time())
        elif method=="eth_syncing":
            status=result if isinstance(result,bool) else {
                k:(int(result[k],16) if isinstance(result[k],str) else result[k])
                for k in ("startingBlock","currentBlock","highestBlock","batchProcessed","batchSeen","blockNum",
                          "consensusMaxMessageCount","consensusSyncTargetMsgCount","executionSyncTarget",
                          "feedPendingMessageCount","lastL1BlockNum","maxMessageCount","messageOfLastBlock",
                          "messageOfProcessedBatch","msgCount")
                if isinstance(result,dict) and (type(result.get(k)) is int or
                   isinstance(result.get(k),str) and re.fullmatch(r"0x[0-9a-fA-F]+",result[k]))}
            heartbeat_update(child_syncing=status,child_syncing_epoch=time.time())
    return result

h.rpc=observed_rpc

def rpc(url,method,params=()): return h.rpc(url,method,params)
def call(to,sig,types=(),args=(),out="uint256"):
    data=prepare.data(sig,list(types),list(args))
    result=rpc(RPC,"eth_call",[{"to":to,"data":data},"latest"])
    return decode([out],bytes.fromhex(result[2:]))[0]
def same(a,b): return str(a).lower()==str(b).lower()
def job_epoch():
    jobs=json.loads(h.gh("api",f"repos/{REPO}/actions/runs/{RUN}/jobs"))
    matches=[j for j in jobs["jobs"] if j["name"]=="mainnet-startup" and j.get("started_at")]
    if len(matches)!=1: raise SystemExit("Cannot establish job start time")
    return datetime.datetime.fromisoformat(matches[0]["started_at"].replace("Z","+00:00")).timestamp()
def elapsed(): return time.time()-float((STATE/"job-start").read_text())
def evidence(name,scope):
    v=h.artifact(name+"-"+scope)
    if not v: return None
    rid,obj=v
    if obj["configSha"]!=os.environ["GITHUB_SHA"]: raise SystemExit("Handoff configuration revision changed")
    return rid,obj
def record(name,obj,scope=RUN):
    obj={"configSha":os.environ["GITHUB_SHA"],"chainId":7333,"run":RUN,"epoch":time.time(),**obj}
    if not BACKUP_OBSERVER: h.publish(name+"-"+scope,obj)
    (E/(name+".json")).write_text(json.dumps(obj,indent=2)+"\n")
    return obj
# Prepare at 5h15; allow synchronization until 5h30 and reserve
# the final 30 minutes for the clean snapshot and slot-B publication.
DISPATCH_MINUTE=315
HANDOFF_MINUTE=325
SNAPSHOT_MINUTE=330

# Mainnet waits are bounded independently of the shared testnet helpers.
# Never poll an unavailable local RPC at five-second intervals for six hours.
def port_ready(port):
    try:
        with socket.create_connection(("127.0.0.1",port),timeout=1): return True
    except OSError: return False

def diagnostic_state(label,save=True):
    state={"label":label,"epoch":time.time(),"parent_listener":port_ready(4000),
           "child_listener":port_ready(8450),"container":None}
    try:
        result=subprocess.run(["docker","inspect","--format","{{json .State}}",h.NODE],
                              capture_output=True,text=True,timeout=5)
        if result.returncode==0:
            info=json.loads(result.stdout)
            state["container"]={k:info.get(k) for k in ("Status","Running","OOMKilled","ExitCode","StartedAt","FinishedAt")}
    except (OSError,ValueError,subprocess.SubprocessError): pass
    # The parent router logs only provider aliases, method names and sanitized codes.
    # Retain the latest structured usage totals, without URLs, keys or request payloads.
    path=E/"parent-rpc.log"
    if path.exists():
        with path.open("rb") as f:
            f.seek(max(0,path.stat().st_size-65536))
            lines=f.read().decode("utf-8",errors="replace").splitlines()
        summaries=[line[10:] for line in lines if line.startswith("RPC_USAGE ")]
        if summaries:
            try: state["provider_usage"]=json.loads(summaries[-1])
            except ValueError: pass
        optimizations=[line[len("RPC_OPTIMIZATION "):] for line in lines if line.startswith("RPC_OPTIMIZATION ")]
        if optimizations:
            try: state["rpc_optimization"]=json.loads(optimizations[-1])
            except ValueError: pass
        limit_events=[]
        for line in lines:
            if not line.startswith("RPC_REPEAT_LIMIT "):continue
            try:
                item=json.loads(line[len("RPC_REPEAT_LIMIT "):])
                if isinstance(item,dict) and isinstance(item.get("method"),str) and item.get("consecutive_failures")==15:
                    limit_events.append({k:item.get(k) for k in ("method","consecutive_failures","epoch")})
            except ValueError:pass
        if limit_events:state["rpc_repeat_limit_events"]=limit_events[-32:]
    # Nitro may log credentials or calldata. Keep known diagnostic categories
    # and conservatively redacted message text in the run artifact only.
    try:
        p=subprocess.run(["docker","logs","--tail","200",h.NODE],capture_output=True,text=True,timeout=8)
        categories=("fatal","panic","error","crit","oom","out of memory","disk","no space","permission denied","connection refused","timeout","rate limit","sync","database","parent chain","parent-chain","rpc")
        events=[]
        for line in (p.stdout+"\n"+p.stderr).splitlines():
            line=re.sub(r"\x1b\[[0-9;]*m","",line)
            low=line.lower()
            found=[x for x in categories if x in low]
            if not found: continue
            # Capture fixed allowlisted reasons while the observer is still
            # alive; never persist the raw structured error or RPC parameters.
            reason_patterns={
                "provider_deadline":("parent rpc request deadline exceeded","parent rpc request failed","parent providers temporarily unavailable","public capability unavailable"),
                "timeout":("context deadline exceeded","i/o timeout","timed out"),
                "range_limit":("block range","blockrange","logsargvlimit","response size","too many results"),
                "archive_missing":("missing trie node","missing historical data","historical state"),
                "method_unsupported":("method not found","method not supported","method not available","-32601"),
                "rate_limit":("rate limit","too many requests","http 429"),
                "provider_access":("http 401","http 403","provider access unavailable"),
                "quota":("quota exhausted","quota exceeded","payment required"),
                "accumulator_mismatch":("accumulator mismatch","delayed mismatch"),
                "inbox_read_error":("error reading inbox",),
            }
            failure_labels=[key for key,patterns in reason_patterns.items() if any(term in low for term in patterns)]
            rpc_methods=[m for m in ("eth_getLogs","eth_call","eth_getBlockByNumber","eth_getBlockByHash","eth_getTransactionReceipt","eth_getTransactionByHash","eth_getBlockReceipts","eth_config") if m.lower() in low]
            # Machine-only attribution of the repeated assertion preparation.
            # Match known messages, never persist raw errors, transaction data or hashes.
            assertion_patterns={
                "assertion_submission_failed":("could not submit latest assertion",),
                "assertion_estimate_rejected":("gas estimation errored", "test execution of tx errored"),
                "awaiting_new_batches":("waiting for more batches", "batch not yet found"),
                "awaiting_assertion_finality":("assertion not yet finalized", "not yet visible at configured rpc head"),
                "execution_reverted":("execution reverted",),
                "mentions_stake_or_balance":("insufficient funds", "insufficient stake", "insufficient balance"),
                "mentions_allowance":("insufficient allowance", "allowance too low"),
            }
            assertion_labels=[key for key,patterns in assertion_patterns.items() if any(pattern in low for pattern in patterns)]
            # Do not store raw structured fields or lines containing sensitive markers.
            if re.search(r"secret|private.?key|token|password|authorization|credential|https?://|wss?://|calldata|raw.?transaction",line,re.I):
                events.append({"categories":found,"failure_labels":sorted(set(failure_labels+assertion_labels)),"rpc_methods":rpc_methods,"message":"Sensitive details omitted"})
                continue
            msg=re.split(r"\s+[A-Za-z_][A-Za-z0-9_.-]*=",line,maxsplit=1)[0]
            msg=re.sub(r"(?:0x)?[A-Fa-f0-9]{32,}|[A-Za-z0-9_+/=-]{32,}","[redacted]",msg)
            events.append({"categories":found,"failure_labels":sorted(set(failure_labels+assertion_labels)),"rpc_methods":rpc_methods,"message":msg[:240]})
        state["nitro_events"]=events[-40:]
    except (OSError,subprocess.SubprocessError): pass
    E.mkdir(parents=True,exist_ok=True)
    if save:
        (E/"mainnet-rpc-diagnostics.json").write_text(json.dumps(state,indent=2)+"\n")
    return state

def fail_wait(label,reason):
    state=diagnostic_state(label)
    state["reason"]=reason
    (E/"mainnet-rpc-diagnostics.json").write_text(json.dumps(state,indent=2)+"\n")
    print("Mainnet RPC recovery stopped:",label,reason,"listeners",state["parent_listener"],state["child_listener"],flush=True)
    persist_diagnostics(state)
    raise SystemExit(label+": "+reason)

def bounded_clean_stop():
    # Fail closed rather than waiting indefinitely or snapshotting an unclean DB.
    heartbeat_stage("Graceful Nitro shutdown")
    try:
        subprocess.run(["docker","stop","--signal","SIGINT","--timeout","68",h.NODE],check=True,timeout=75)
        status=json.loads(subprocess.check_output(["docker","inspect","--format","{{json .State}}",h.NODE],text=True,timeout=8))
        if status["Running"] or status["OOMKilled"] or status["ExitCode"]!=0:
            fail_wait("Graceful Nitro shutdown","Nitro did not shut down cleanly; snapshot refused")
        subprocess.run(["docker","rm",h.NODE],check=True,timeout=8)
    except (subprocess.TimeoutExpired,subprocess.CalledProcessError,OSError,ValueError,KeyError):
        fail_wait("Graceful Nitro shutdown","Bounded shutdown failed; snapshot refused")

h.clean_stop=bounded_clean_stop

def persist_diagnostics(state):
    # Never publish raw or redacted free-form Nitro messages to the public repo.
    # Only machine-derived categories, state fields and provider usage survive
    # the artifact retention period on the existing immutable evidence branch.
    marker=STATE/"rpc-diagnostics-published"
    if marker.exists(): return
    summary={**state,"nitro_events":[{"categories":x["categories"],"failure_labels":x.get("failure_labels",[]),"rpc_methods":x.get("rpc_methods",[])} for x in state.get("nitro_events",[])]}
    try:
        record("mainnet-rpc-diagnostics-summary",summary)
        marker.write_text("1\n")
    except (OSError,RuntimeError,ValueError,subprocess.SubprocessError,SystemExit):
        print("Durable diagnostic record unavailable; retaining workflow artifact",flush=True)

def publish_heartbeat():
    # Reuse the existing immutable evidence transport in an isolated process.
    # A slow GitHub API cannot block node startup, journal or handoff operations.
    item=json.load(sys.stdin)
    h.publish(item["name"],item["data"])

def heartbeat_loop(phase,stop):
    while not stop.is_set():
        started=time.monotonic()
        try:
            with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
            data=diagnostic_state(observed["stage"],save=False)
            # Only sanitized structured state is published. No raw log text,
            # config, provider URL, request parameters, or signer credentials.
            data["nitro_events"]=[{"categories":x["categories"],"failure_labels":x.get("failure_labels",[]),"rpc_methods":x.get("rpc_methods",[])} for x in data.get("nitro_events",[])]
            data.update(observed,phase=phase,run=RUN,chainId=7333,
                        configSha=os.environ["GITHUB_SHA"])
            data["elapsed_seconds"]=elapsed() if (STATE/"job-start").exists() else None
            # Immutable per-run records do not replace canonical evidence.
            name=f"mainnet-heartbeat-{RUN}-{phase}-{time.time_ns()}"
            path=E/"mainnet-heartbeat-latest.json"
            tmp=path.with_suffix(".tmp")
            tmp.write_text(json.dumps(data,indent=2)+"\n")
            tmp.replace(path)
            env={k:v for k,v in os.environ.items() if k not in (
                "NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY","MAINNET_TUNNEL_TOKEN",
                "BLOCKPI_ARBITRUM_ONE_RPC","DRPC_ARBITRUM","BLOCKPI_RPC_ARBITRUM","BLOCKPI_RPC_ARBITRUM2")}
            result=subprocess.run([sys.executable,str(__file__),"heartbeat-publish"],
                input=json.dumps({"name":name,"data":data}),text=True,
                stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,env=env,timeout=30)
            print("Durable heartbeat",phase,observed["stage"],
                  "child_height",observed.get("child_height"),"published",result.returncode==0,flush=True)
        except Exception as exc:
            print("Heartbeat unavailable:",type(exc).__name__,flush=True)
        stop.wait(max(0,60-(time.monotonic()-started)))

WATCHDOG_PROFILE_BRANCH="mainnet-watchdog-profile-v1"
WATCHDOG_PROFILE_PATH="node/watchdog-latest-success.json"

def watchdog_api(*args):
    return json.loads(subprocess.check_output(["gh","api",*args],text=True,
        stderr=subprocess.PIPE,timeout=10))

def refresh_watchdog_policy():
    global WATCHDOG_POLICY
    try:
        item=watchdog_api("-X","GET",f"repos/{REPO}/contents/{WATCHDOG_PROFILE_PATH}","-f","ref="+WATCHDOG_PROFILE_BRANCH)
        profile=json.loads(base64.b64decode(item["content"]))
        if profile.get("repository")!=REPO: raise ValueError("profile repository mismatch")
        WATCHDOG_POLICY=watchdog_policy.calibrated(WATCHDOG_POLICY,profile)
        print("Watchdog baseline verified live run",profile["run"],flush=True)
    except Exception as error:
        print("Watchdog retained proven baseline",type(error).__name__,flush=True)

def save_live_watchdog_profile(profile):
    # A tiny pointer, not a database, and never credential or transaction data.
    path=E/"mainnet-live-watchdog-profile.json"
    path.write_text(json.dumps(profile,indent=2)+"\n")
    try:
        ref=f"repos/{REPO}/git/ref/heads/{WATCHDOG_PROFILE_BRANCH}"
        try: watchdog_api(ref)
        except subprocess.CalledProcessError as exc:
            if "404" not in (exc.stderr or ""): raise
            watchdog_api("-X","POST",f"repos/{REPO}/git/refs","-f","ref=refs/heads/"+WATCHDOG_PROFILE_BRANCH,"-f","sha="+os.environ["GITHUB_SHA"])
        endpoint=f"repos/{REPO}/contents/{WATCHDOG_PROFILE_PATH}"
        args=["-X","PUT",endpoint,"-f","branch="+WATCHDOG_PROFILE_BRANCH,"-f","message=Record verified live watchdog profile "+RUN,
              "-f","content="+base64.b64encode((json.dumps(profile,sort_keys=True)+"\n").encode()).decode()]
        try:
            prior=watchdog_api("-X","GET",endpoint,"-f","ref="+WATCHDOG_PROFILE_BRANCH)
            args+=["-f","sha="+prior["sha"]]
        except subprocess.CalledProcessError as exc:
            if "404" not in (exc.stderr or ""): raise
        watchdog_api(*args)
        print("Persisted verified live timing profile",RUN,flush=True)
    except Exception as error:
        print("Timing profile retained in workflow evidence",type(error).__name__,flush=True)

def verify_public_origin():
    try:
        with urllib.request.urlopen("https://rpc.curveyield.org/health",timeout=4) as response:
            data=json.load(response)
        if not isinstance(data,dict) or data.get("status")!="ready":
            return False,"health_not_ready"
        if not data.get("writeReady",True):
            return False,"write_not_ready"
        if int(data["chainId"],16)!=7333:
            return False,"chain_id_mismatch"
        return True,"ready"
    except urllib.error.HTTPError as error:
        return False,"http_"+str(error.code)
    except (OSError,TimeoutError):
        return False,"transport_or_timeout"
    except (ValueError,KeyError,TypeError):
        return False,"invalid_health_response"

def record_live_watchdog_profile():
    init_path=E/f"mainnet-phase-init-success-{RUN}.json"
    if not init_path.exists(): return
    init=json.loads(init_path.read_text())
    with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
    activate_events=observed["stage_events"]+[{"from":observed["stage"],"elapsed_seconds":time.time()-observed["stage_since"]}]
    init_events=init["stage_events"]+[{"from":init["stage"],"elapsed_seconds":init["current_stage_elapsed_seconds"]}]
    profile={"repository":REPO,"chainId":7333,"run":RUN,"configSha":os.environ["GITHUB_SHA"],"publicVerified":True,
             "events":init_events+activate_events,"phase_seconds":{"init":init["phase_duration_seconds"],"activate":time.time()-observed["phase_started"]}}
    save_live_watchdog_profile(profile)

class StageWatchdogExpired(BaseException):
    pass

def stage_watchdog(stop):
    while not stop.wait(0.1):
        observe_router_retry()
        with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
        phase,label=observed["phase"],observed["stage"]
        limit,basis=watchdog_policy.budget(WATCHDOG_POLICY,phase,label,observed["serving"])
        stamp=rpc_attempt_started(observed)
        step_limit=observed.get("stage_deadline_seconds")
        if isinstance(step_limit,(int,float)): limit=min(limit,step_limit)
        age=time.time()-stamp
        if age>limit:
            WATCHDOG_TRIP.update(stage=label,elapsed_seconds=round(age,3),limit_seconds=limit,basis=basis)
            os.kill(os.getpid(),signal.SIGUSR1)
            return

def phase_receipt(phase,outcome,reason):
    with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
    try: state=diagnostic_state(observed["stage"],save=False)
    except BaseException as exc: state={"epoch":time.time(),"diagnostic_error":type(exc).__name__}
    state["nitro_events"]=[{"categories":x["categories"],"failure_labels":x.get("failure_labels",[]),"rpc_methods":x.get("rpc_methods",[])} for x in state.get("nitro_events",[])]
    data={**state,**observed,"phase":phase,"outcome":outcome,"reason":reason,
          "watchdog_trip":dict(WATCHDOG_TRIP),"restart_disposition":watchdog_policy.termination_disposition(phase,observed["stage"],observed["serving"]),
          "configSha":os.environ["GITHUB_SHA"],"run":RUN,"chainId":7333,"phase_duration_seconds":time.time()-observed["phase_started"],"current_stage_elapsed_seconds":time.time()-observed["stage_since"]}
    E.mkdir(parents=True,exist_ok=True)
    name=f"mainnet-phase-{phase}-{outcome}-{RUN}"
    (E/(name+".json")).write_text(json.dumps(data,indent=2)+"\n")
    # Publish an immutable sanitized receipt with a bounded child process;
    # the workflow artifact is the fallback if GitHub publication is unavailable.
    try:
        p=subprocess.run([sys.executable,str(__file__),"heartbeat-publish"],input=json.dumps({"name":name,"data":data}),
                         text=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=20)
        print("Durable phase receipt",phase,outcome,"published",p.returncode==0,flush=True)
    except Exception as exc:
        print("Durable phase receipt artifact fallback",type(exc).__name__,flush=True)

def run_with_heartbeat(phase,action):
    refresh_watchdog_policy()
    heartbeat_update(phase=phase,phase_started=time.time())
    heartbeat_stage(phase)
    stop=threading.Event()
    thread=threading.Thread(target=heartbeat_loop,args=(phase,stop),daemon=True)
    watchdog=threading.Thread(target=stage_watchdog,args=(stop,),daemon=True)
    previous=signal.getsignal(signal.SIGUSR1)
    def trip(signum,frame): raise StageWatchdogExpired("Measured stage watchdog expired")
    signal.signal(signal.SIGUSR1,trip)
    thread.start();watchdog.start()
    try:
        result=action()
    except BaseException as exc:
        stop.set()
        reason=type(exc).__name__
        if isinstance(exc,StageWatchdogExpired) or isinstance(exc,SystemExit) and any(x in str(exc).lower() for x in ("deadline","timeout","listener unavailable","bounded recovery")):
            reason="watchdog_or_bounded_timeout"
        phase_receipt(phase,"failure",reason)
        if isinstance(exc,StageWatchdogExpired):
            raise SystemExit("Measured stage watchdog expired; evidence preserved")
        raise
    else:
        stop.set()
        phase_receipt(phase,"success","phase completed")
        return result
    finally:
        stop.set()
        watchdog.join(timeout=1.5)
        signal.signal(signal.SIGUSR1,previous)

def mainnet_wait(label,check,tick=lambda:None,pause=5,ports=(4000,8450),progress=False,timeout=20*60):
    heartbeat_stage(label)
    start=time.monotonic()
    job_deadline=start+max(1,350*60-elapsed())
    with HEARTBEAT_LOCK: observed=dict(HEARTBEAT)
    stage_limit,basis=watchdog_policy.budget(WATCHDOG_POLICY,observed["phase"],label,observed["serving"])
    effective=min(timeout,stage_limit,max(0,job_deadline-start))
    heartbeat_update(stage_deadline_seconds=effective)
    print("Hard step deadline",label,effective,basis,flush=True)
    deadline=start+effective
    local_failed_since=None
    failures=0
    last_report=0
    last_progress_check=0
    last_head=None
    def observe_progress(now):
        nonlocal last_progress_check,last_head
        if not progress or now-last_progress_check<60 or not port_ready(8450):
            return
        last_progress_check=now
        try:
            head=h.num(CHILD,"eth_blockNumber")
        except (OSError,ValueError,RuntimeError):
            return
        if last_head is None or head>last_head:
            last_head=head
            heartbeat_update(progress_since=time.time())
            print(label+": local child progress",head,flush=True)
    while time.monotonic()<deadline:
        tick()
        try:
            # Probe sockets instead of making repeated upstream calls while
            # a local listener is unavailable.
            if local_failed_since is not None and any(not port_ready(p) for p in ports):
                raise ConnectionRefusedError("Local RPC listener unavailable")
            local_failed_since=None
            value=check()
            if time.monotonic()>deadline: fail_wait(label,"measured hard step deadline exceeded")
            if value is not None:
                heartbeat_update(progress_since=time.time())
                return value
            failures=0
        except SystemExit:
            state=diagnostic_state(label)
            state["reason"]="Process or chain identity check failed"
            (E/"mainnet-rpc-diagnostics.json").write_text(json.dumps(state,indent=2)+"\n")
            persist_diagnostics(state)
            raise
        except (OSError,KeyError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
            if isinstance(e,h.RpcError) and e.code==-32099:
                fail_wait(label,"Required Arbitrum RPC exhausted 15 consecutive failures")
            now=time.monotonic()
            failures+=1
            missing=any(not port_ready(p) for p in ports)
            if missing:
                if local_failed_since is None: local_failed_since=now
                if now-local_failed_since>=60: fail_wait(label,"local RPC listener unavailable for 60 seconds")
            else:
                local_failed_since=None
            # A reachable but throttled upstream is not a dead local process.
            if now-last_report>=30:
                print(label+": retry",type(e).__name__,"attempt",failures,
                      "rpc_code",getattr(e,"code",None),flush=True)
                last_report=now
        now=time.monotonic()
        with HEARTBEAT_LOCK: current=dict(HEARTBEAT)
        retry_start=rpc_attempt_started(current)
        initial=watchdog_policy.hard_stage_started(current)
        if current.get("stage")==label and retry_start>initial:
            deadline=min(job_deadline,max(deadline,now+max(0,retry_start-time.time()+min(stage_limit,timeout))))
        observe_progress(now)
        if now-last_report>=60:
            print(label+": pending",flush=True)
            last_report=now
        delay=min(60,max(10,pause)*2**min(failures,3)) if failures else max(10,pause)
        time.sleep(min(delay,max(0,deadline-time.monotonic())))
    fail_wait(label,"bounded recovery deadline reached")

def pull_image(image):
    # The image is pinned by digest. Reuse the exact local image if available;
    # avoid another remote pull merely to start the same pinned runtime.
    if subprocess.run(["docker","image","inspect",image],stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL,check=False,timeout=30).returncode==0:
        print("Pinned image already available locally",flush=True)
        return
    for attempt in range(1,6):
        try:
            subprocess.run(["docker","pull",image],check=True,timeout=180,capture_output=True,text=True)
            return
        except (subprocess.CalledProcessError,subprocess.TimeoutExpired) as error:
            detail=str(getattr(error,"stderr","") or "").lower()
            limited=any(marker in detail for marker in ("429","too many requests","toomanyrequests","rate limit"))
            bad_auth=any(marker in detail for marker in ("incorrect username or password","authentication required","unauthorized"))
            if bad_auth and not limited:
                print("Pinned image registry authentication rejected; no retries until credentials are repaired",flush=True)
                raise
            if attempt==5:
                print("Pinned image pull exhausted bounded attempts",flush=True)
                raise
            delay=min(480,60*2**(attempt-1)) if limited else min(120,15*2**(attempt-1))
            if limited:
                header=re.search(r"retry[- ]after\s*[:=]\s*(\d+)",detail)
                if header:
                    requested=int(header.group(1))
                    if requested>900:
                        print("Registry retry-after exceeds bounded handoff wait; stopping",flush=True)
                        raise
                    delay=max(delay,requested)
            print(f"Pinned image pull retry {attempt}/4; {'registry cooldown' if limited else 'transient backoff'} {delay}s",flush=True)
            if limited: heartbeat_update(rate_limit_cooldown_until=time.time()+delay,rate_limit_reason="registry_rate_limit")
            time.sleep(delay)
            if limited: heartbeat_update(rate_limit_cooldown_until=0)

def start_parent():
    # One parent router for Nitro and the existing handoff helpers.
    with (E/"parent-rpc.log").open("a") as log:
        proc=subprocess.Popen([sys.executable,str(HERE/"mainnet-parent-rpc-v1.py")],
                              stdout=log,stderr=log,start_new_session=True)
    (STATE/"parent-rpc.pid").write_text(str(proc.pid))
    def ready():
        if proc.poll() is not None: raise SystemExit("Mainnet parent router exited")
        return True if h.num(RPC,"eth_chainId")==42161 else None
    mainnet_wait("Arbitrum One parent routing",ready,pause=5,ports=(4000,))

def verify_parent():
    heartbeat_stage("Verify parent chain and deployment")
    h.chaincheck(RPC,42161)
    receipt=mainnet_wait("Actual historical factory receipt",
                   lambda:rpc(RPC,"eth_getTransactionReceipt",[dep["transactionHash"]]),pause=5,ports=(4000,))
    heartbeat_stage("Verify receipt-derived deployment and operational roles")
    tmp=STATE/"receipt.json"; tmp.write_text(json.dumps(receipt))
    actual=prepare.read_receipt(tmp,addr(p["factory"]),addr(dep["nativeToken"]),addr(roles["deploymentSender"]))
    if actual!=dep: raise SystemExit("Live factory receipt does not match deployment manifest")
    for a,b in ((r["rollup"],actual["rollup"]),(r["inbox"],actual["inbox"]),(r["bridge"],actual["bridge"]),(r["sequencer-inbox"],actual["sequencerInbox"]),(r["validator-wallet-creator"],actual["validatorWalletCreator"]),(r["stake-token"],actual["nativeToken"])):
        if not same(a,b): raise SystemExit("Chain info differs from live receipt")
    if int(r["deployed-at"])!=actual["deployedAt"]: raise SystemExit("Incorrect deployment block")
    rollup=addr(r["rollup"])
    checks=[
        call(rollup,"chainId()")==7333,
        same(call(rollup,"stakeToken()",out="address"),actual["nativeToken"]),
        same(call(rollup,"owner()",out="address"),actual["upgradeExecutor"]),
        call(rollup,"baseStake()")==int(p["baseStake"]),
        call(rollup,"validatorAfkBlocks()")==0,
        not call(rollup,"validatorWhitelistDisabled()",out="bool"),
        call(rollup,"isValidator(address)",["address"],[validator],"bool"),
        call(h.SEQUENCER_INBOX,"isBatchPoster(address)",["address"],[poster],"bool"),
    ]
    if not all(checks): raise SystemExit("Mainnet deployed roles or rollup parameters mismatch")
    for signer in (poster,validator):
        if h.num(RPC,"eth_getBalance",[signer,"latest"])<=0: raise SystemExit("Operational signer has no parent ETH")
    # Do not require an unused full stake balance on the successor after staking.
    # Native BoLD handles stake creation and existing on-chain stake recovery.

def runtime(active=False, flush=False, reuse_signers=False, publication_only=False, coordinated_backup=False):
    if (BACKUP_OBSERVER or BACKUP_HA) and (active or flush or reuse_signers or publication_only):
        raise SystemExit("Backup cannot operate parent-chain signers or publication")
    if coordinated_backup and not BACKUP_HA:
        raise SystemExit("Coordinated backup is restricted to designated candidate import")
    heartbeat_stage("Start publication runtime" if flush else "Start active Nitro" if active else "Start coordinated backup Nitro" if coordinated_backup else "Start observer Nitro")
    cfg=copy.deepcopy(BASE)
    # Nitro is local-only behind the journal; tunnel continues to use 8449.
    cfg["http"]["port"]=8450
    saved=json.loads((STATE/"active.json").read_text()) if reuse_signers or (flush and (STATE/"active.json").exists()) else None
    cfg["chain"]["info-files"]=["/etc/curveyield/chain-info.json"]
    cfg["persistent"]["chain"]="/var/lib/curveyield/chain"
    cfg["persistent"]["global-config"]="/var/lib/curveyield/global"
    if BACKUP_OBSERVER and not active and os.environ.get("CURVEYIELD_SPARSE_PARENT_RANGE")=="1":
        # Pinned Nitro options; inclusive native range is 50,000 blocks.
        # Candidate only, no consensus/finality/read-mode change.
        inbox_reader=cfg["node"].setdefault("inbox-reader",{})
        inbox_reader["default-blocks-to-read"]=49999
        inbox_reader["max-blocks-to-read"]=49999
    cfg["node"]["sequencer"]=active
    cfg["node"]["delayed-sequencer"]["enable"]=active and not flush
    # Only slot B opens a publication window, after the public origin is closed.
    cfg["node"]["batch-poster"]["enable"]=active and flush
    cfg["node"]["batch-poster"]["data-poster"]["min-tip-cap-gwei"]=0
    cfg["node"]["batch-poster"]["data-poster"]["max-tip-cap-gwei"]=0.0001
    cfg["node"]["batch-poster"]["max-empty-batch-delay"]="1s" if flush else "0s"
    if flush:
        cfg["node"]["batch-poster"]["max-delay"]="0s"
        cfg["node"]["batch-poster"]["wait-for-max-delay"]=False
    cfg["node"]["staker"]["enable"]=active and not publication_only
    cfg["node"]["staker"]["use-smart-contract-wallet"]=False
    cfg["execution"]["sequencer"]["enable"]=active
    cfg["execution"]["forwarding-target"]="" if active else "null"
    if active:
        for env,expected,section in (("NODE_PRODUCTION_SIGNER",poster,"batch-poster"),("MAINNET_VALIDATOR_KEY",validator,"staker")):
            raw=(saved["node"][section]["parent-chain-wallet"]["private-key"] if saved is not None else os.environ.pop(env,"")).strip()
            if not raw: raise SystemExit("Missing active signing credential: "+env)
            try:
                actual=Account.from_key(raw).address
            except (TypeError,ValueError):
                raise SystemExit("Invalid active signing credential: "+env) from None
            if actual!=expected: raise SystemExit("Active signer address mismatch: "+env)
            cfg["node"][section]["parent-chain-wallet"]={"private-key":raw.removeprefix("0x")}
    if coordinated_backup:
        # Only the native elected backup may sequence. No parent signing
        # wallet is introduced or used by this mode.
        for section in ("batch-poster","staker"):
            cfg["node"][section].pop("parent-chain-wallet",None)
        roles=load_module("native_ha_roles",HERE/"native-ha-roles-v1.py")
        cfg=roles.candidate_role(cfg,"backup","https://backup-origin.curveyield.org",
             "https://mainnet-origin.curveyield.org",os.environ.get("SEQUENCER_LIST",""),"127.0.0.1:8460")
    path=STATE/("active.json" if active else "observer.json")
    if path.exists(): path.chmod(0o600)
    path.write_text(json.dumps(cfg)); path.chmod(0o444)
    chain=STATE/"chain-info.json"
    if chain.exists():
        if json.loads(chain.read_text())!=info: raise SystemExit("Existing chain info differs from verified manifest")
    else:
        chain.write_text(json.dumps(info)); chain.chmod(0o444)
    h.DB.mkdir(exist_ok=True); h.DB.chmod(0o777)
    # Both observer and active generations use the same verified patched binary.
    binary=STATE/"nitro-genesis-fixed"
    expected=c["infrastructure"]["hosting"]["productionRuntime"]["validatorGenesisFix"]["artifact"]
    if not expected or not binary.is_file():
        raise SystemExit("Missing patched Nitro binary")
    with binary.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=expected["binarySha256"]:
            raise SystemExit("Mismatched patched Nitro binary")
    # The observer pulls the pinned Nitro image once; later generations reuse it.
    if subprocess.run(["docker","image","inspect",NITRO_IMAGE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
        pull_image(NITRO_IMAGE)
    h.shell("docker","run","-d","--name",h.NODE,"--network","host",
            "--mount",f"type=bind,source={binary},target=/usr/local/bin/nitro,readonly",
            "--mount",f"type=bind,source={h.DB},target=/var/lib/curveyield",
            "--mount",f"type=bind,source={path},target=/etc/curveyield/nitro.json,readonly",
            "--mount",f"type=bind,source={chain},target=/etc/curveyield/chain-info.json,readonly",
            "--entrypoint","/usr/local/bin/nitro",NITRO_IMAGE,
            "--conf.file=/etc/curveyield/nitro.json",
            "--validation.wasm.allowed-wasm-module-roots","/home/user/nitro-legacy/machines,/home/user/target/machines")
def identity():
    if not h.running(): raise SystemExit("Mainnet Nitro exited")
    h.chaincheck(CHILD,7333)
    b=rpc(CHILD,"eth_getBlockByNumber",["0x0",False])
    if not b: return None
    g=json.loads((STATE/"genesis.json").read_text()) if (STATE/"genesis.json").exists() else None
    if g and (b["hash"]!=g["hash"] or b["stateRoot"]!=g["stateRoot"]):
        raise SystemExit("Mainnet genesis mismatch")
    return b
h.node_identity=identity
def synchronized():
    return identity() if rpc(CHILD,"eth_syncing") is False else None
def canonical():
    if not synchronized(): return None
    return h.published_head(1)
def match(check):
    if not synchronized(): return None
    b=h.block_ref(check["block"]["number"])
    if b is None: return None
    if b!=check["block"]: raise SystemExit("Canonical checkpoint mismatch")
    if h.batch_for(b["number"])!=check["batch"] or h.batch_count()<=check["batch"]: return None
    return True
def predecessor_complete():
    run=json.loads(h.gh("api",f"repos/{REPO}/actions/runs/{PREDECESSOR}"))
    if run["head_sha"]!=os.environ["GITHUB_SHA"]: raise SystemExit("Predecessor source revision differs")
    return run if run["status"]=="completed" else None
def pending_clear():
    for signer in (poster,validator):
        if h.num(RPC,"eth_getTransactionCount",[signer,"latest"])!=h.num(RPC,"eth_getTransactionCount",[signer,"pending"]): return None
    return True
def successor_runs(predecessor,stage):
    # Match the exact workflow inputs through the run title, plus the immutable
    # campaign revision and branch. Never count unrelated qualification jobs.
    title=f"CurveYield mainnet successor {CAMPAIGN}/{predecessor}/{stage}"
    runs=json.loads(h.gh("api","-X","GET",f"repos/{REPO}/actions/workflows/nitro-testnet-handoff.yml/runs",
        "-f","head_sha="+os.environ["GITHUB_SHA"],"-f","branch="+os.environ["GITHUB_REF_NAME"],
        "-f","event=workflow_dispatch","-f","per_page=100"))["workflow_runs"]
    return sorted((x for x in runs if x["display_title"]==title and x["head_sha"]==os.environ["GITHUB_SHA"]),
                  key=lambda x:x["id"])

def successor_run(rid,predecessor,stage):
    run=json.loads(h.gh("api",f"repos/{REPO}/actions/runs/{rid}"))
    title=f"CurveYield mainnet successor {CAMPAIGN}/{predecessor}/{stage}"
    if (str(run["id"])!=str(rid) or run["display_title"]!=title or
        run["head_sha"]!=os.environ["GITHUB_SHA"] or
        run["head_branch"]!=os.environ["GITHUB_REF_NAME"] or run["event"]!="workflow_dispatch"):
        raise SystemExit("Successor workflow identity mismatch")
    return run

def dispatch_path(predecessor,stage):
    return STATE/f"successor-dispatch-{predecessor}-{stage}.json"

def save_dispatch(path,value):
    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value))
    tmp.replace(path)

def tracked_successor(predecessor=RUN,stage=3-STAGE):
    path=dispatch_path(predecessor,stage)
    if not path.exists(): return None
    state=json.loads(path.read_text())
    if state["run_id"] is None:
        # Recover a lost dispatch response only from an unambiguous new run.
        # Empty/stale listings are never permission to issue another POST.
        runs=[x for x in successor_runs(predecessor,stage)
              if x["id"] not in state["previous_ids"]]
        if len(runs)!=1: return None
        state["run_id"]=str(runs[0]["id"])
        save_dispatch(path,state)
    return successor_run(state["run_id"],predecessor,stage)

# Shared durable budget for autonomous launches only. A compare-and-swap
# reservation precedes every POST, including recovery retries. Manual launches
# and explicitly authorized workflow replacement pushes do not use this path.
DISPATCH_BUDGET_BRANCH="mainnet-dispatch-budget-v1"
DISPATCH_BUDGET_PATH="handoff-evidence/automatic-dispatch-budget.json"
DISPATCH_BUDGET_LIMIT=6
DISPATCH_BUDGET_WINDOW=7200

def reserve_automatic_dispatch(predecessor,stage):
    cooldown=STATE/"automatic-dispatch-budget-next"
    now=time.time()
    if cooldown.exists() and now<float(cooldown.read_text()):
        return False
    endpoint=f"repos/{REPO}/contents/{DISPATCH_BUDGET_PATH}"
    item=json.loads(h.gh("api","-X","GET","-H","Cache-Control: no-cache",endpoint,
                         "-f","ref="+DISPATCH_BUDGET_BRANCH))
    budget=json.loads(base64.b64decode(item["content"]))
    if budget["schema"]!=1 or budget["chainId"]!=7333 or not isinstance(budget["reservations"],list):
        raise ValueError("Invalid automatic dispatch budget")
    now=time.time()
    reservations=budget["reservations"]
    if any(type(x["epoch"]) not in (int,float) or not 0<x["epoch"]<=now for x in reservations):
        raise ValueError("Invalid automatic dispatch budget timestamp")
    recent=[x for x in reservations if x["epoch"]>now-DISPATCH_BUDGET_WINDOW]
    if len(recent)>=DISPATCH_BUDGET_LIMIT:
        resume=sorted(x["epoch"] for x in recent)[-DISPATCH_BUDGET_LIMIT]+DISPATCH_BUDGET_WINDOW
        cooldown.write_text(str(resume))
        print("Automatic dispatch safety limit: six launches per rolling two hours; no dispatch",flush=True)
        return False
    recent.append({"epoch":now,"run":RUN,"predecessor":predecessor,"stage":stage})
    payload=base64.b64encode((json.dumps({**budget,"reservations":recent},sort_keys=True)+"\n").encode()).decode()
    # No retry or refund on an ambiguous reservation or dispatch response.
    # A stale file SHA cannot overwrite another runner's reservation.
    h.gh("api","-X","PUT",endpoint,"-f","branch="+DISPATCH_BUDGET_BRANCH,
         "-f","sha="+item["sha"],"-f","message=Reserve automatic mainnet successor dispatch",
         "-f","content="+payload)
    return True

def dispatch(predecessor=RUN,stage=3-STAGE):
    path=dispatch_path(predecessor,stage)
    state=json.loads(path.read_text()) if path.exists() else {"attempts":0,"run_id":None}
    if state["attempts"]:
        previous=tracked_successor(predecessor,stage)
        if not previous or previous["status"]!="completed" or previous["conclusion"]=="success":
            return
        if evidence("mainnet-activation-started",str(previous["id"])):
            raise SystemExit("Previous successor acquired active authority")
    if state["attempts"]>=2: return
    existing=successor_runs(predecessor,stage)
    live=[x for x in existing if x["status"]!="completed" and str(x["id"])!=RUN]
    if live:
        if len(live)==1:
            save_dispatch(path,{"attempts":max(1,state["attempts"]),"run_id":str(live[0]["id"]),"previous_ids":[]})
        return
    ref=os.environ["GITHUB_REF_NAME"]
    head=json.loads(h.gh("api",f"repos/{REPO}/git/ref/heads/{ref}"))
    if head["object"]["sha"]!=os.environ["GITHUB_SHA"]:
        raise SystemExit("Successor source revision changed; use controlled restart")
    # Persist intent before the non-idempotent POST. A lost response must
    # remain uncertain, never turn into another dispatch on a polling timer.
    previous_ids={x["id"] for x in existing}
    if state["attempts"]: previous_ids.add(previous["id"])
    state={"attempts":state["attempts"]+1,"run_id":None,"previous_ids":sorted(previous_ids)}
    if not reserve_automatic_dispatch(predecessor,stage): return
    save_dispatch(path,state)
    response=json.loads(h.gh("api","-X","POST","-H","X-GitHub-Api-Version: 2026-03-10",
        f"repos/{REPO}/actions/workflows/nitro-testnet-handoff.yml/dispatches",
        "-f","ref="+ref,"-f","inputs[profile]=mainnet-startup",
        "-f","inputs[campaign]="+CAMPAIGN,"-f","inputs[stage]="+str(stage),
        "-f","inputs[predecessor]="+predecessor,"-f","inputs[mainnet_config]="+CONFIG,
        "-f","inputs[mainnet_deployment]="+DEPLOYMENT))
    rid=response["workflow_run_id"]
    if not isinstance(rid,int) or rid<=0: raise ValueError("Invalid successor dispatch run ID")
    state["run_id"]=str(rid)
    save_dispatch(path,state)
    print(f"Dispatched successor {rid}; monitoring that exact run",flush=True)

def await_successor(cp):
    reported=set()
    while elapsed()<SNAPSHOT_MINUTE*60:
        mainnet_wait("Incumbent local node health",identity,ports=(8450,),timeout=max(1,min(90,SNAPSHOT_MINUTE*60-elapsed())))
        try:
            run=tracked_successor()
            if run:
                rid=str(run["id"])
                if run["status"]=="completed":
                    if rid not in reported:
                        print(f"Successor {rid} completed: {run['conclusion']}",flush=True)
                        reported.add(rid)
                    if run["conclusion"]!="success":
                        dispatch()
                else:
                    v=evidence("mainnet-synced",rid)
                    if v:
                        producer,sync=v
                        if producer!=rid or sync["predecessor"]!=RUN or sync["block"]!=cp["block"] or sync["batch"]!=cp["batch"]:
                            raise SystemExit("Replacement checkpoint mismatch")
                        if elapsed()>=HANDOFF_MINUTE*60:
                            return rid
            elif not dispatch_path(RUN,3-STAGE).exists():
                dispatch()
        except (OSError,KeyError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
            print("Successor monitoring retry: "+str(e)[:160],flush=True)
        time.sleep(10)
    print("Successor not ready by snapshot deadline; preserving local chain state",flush=True)
    return None

def prior_activation(predecessor,stage):
    # A retry must never recover an older snapshot after another successor
    # has acquired active authority, even if that run later failed.
    for x in successor_runs(predecessor,stage):
        rid=str(x["id"])
        if rid!=RUN and evidence("mainnet-activation-started",rid):
            return rid
    return None

def retry_successor():
    # Called by the existing workflow only on failure. While the incumbent
    # is active it owns replacement dispatch. After release the failed,
    # never-activated successor can request its own replacement.
    if PREDECESSOR=="0" or evidence("mainnet-activation-started",RUN):
        return
    release=evidence("mainnet-release",PREDECESSOR)
    if not release:
        return
    deadline=time.monotonic()+300
    while not predecessor_complete():
        if time.monotonic()>=deadline:
            raise SystemExit("Incumbent still running; released snapshot remains preserved")
        time.sleep(10)
    assigned=release[1].get("successor")
    if assigned and assigned!=RUN:
        current=successor_run(assigned,PREDECESSOR,STAGE)
        if current["status"]!="completed" or current["conclusion"]=="success":
            return
    if prior_activation(PREDECESSOR,STAGE):
        raise SystemExit("Another successor acquired active authority; recover that run instead")
    runs=successor_runs(PREDECESSOR,STAGE)
    if any(x["status"]!="completed" and str(x["id"])!=RUN for x in runs):
        return
    # Bound automatic retries of persistent post-release failures. The
    # incumbent's pre-release retry loop is separately deadline-bounded.
    cutoff=release[1]["epoch"]
    failures=[x for x in runs if x["status"]=="completed" and x["conclusion"]!="success"
              and datetime.datetime.fromisoformat(x["updated_at"].replace("Z","+00:00")).timestamp()>=cutoff]
    if len(failures)>=3:
        raise SystemExit("Three post-release successor failures; snapshot preserved for recovery")
    dispatch(PREDECESSOR,STAGE)
    print("Replacement dispatched for failed pre-activation successor",flush=True)

def capture_cycle_snapshot():
    heartbeat_stage("Capture canonical cycle snapshot")
    # Copy only the existing approved Nitro database roots, never signer
    # configuration, private keys or runner environment. A clean stop is required.
    head=h.block_ref(h.num(CHILD,"eth_blockNumber"))
    if not head: raise SystemExit("Cannot establish pre-stop child head")
    genesis=json.loads((STATE/"genesis.json").read_text())
    layout=h.discover_databases()
    h.clean_stop()
    h.SNAP.mkdir(exist_ok=False)
    archive=h.SNAP/"snapshot.tar.gz"
    dirs=[str(pathlib.PurePosixPath(layout["instance"])/name) for name in layout["dirs"]]
    h.shell("sudo","tar","--numeric-owner","-czf",str(archive),"-C",str(h.DB/"chain"),*dirs)
    h.shell("sudo","chown",f"{os.getuid()}:{os.getgid()}",str(archive))
    h.inspect_archive(archive,layout)
    manifest={"version":1,"campaign":CAMPAIGN,"run":RUN,"chainId":7333,"parentChainId":42161,
              "configSha":os.environ["GITHUB_SHA"],"genesis":genesis,"block":head,"layout":layout,
              "bytes":archive.stat().st_size,"sha256":h.file_digest(archive)}
    (h.SNAP/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    return manifest

def restore_cycle_snapshot(manifest, source_run=PREDECESSOR, source_campaign=CAMPAIGN, source_sha=None):
    heartbeat_stage("Restore verified cycle snapshot")
    if (manifest["version"]!=1 or manifest["run"]!=source_run or manifest["campaign"]!=source_campaign
        or manifest["chainId"]!=7333 or manifest["parentChainId"]!=42161
        or manifest["configSha"]!=(source_sha or os.environ["GITHUB_SHA"])
        or manifest["genesis"]!=json.loads((STATE/"genesis.json").read_text())):
        print("Snapshot identity differs; recover from parent and durable journal",flush=True)
        return
    name="mainnet-cycle-snapshot-"+source_run
    h.SNAP.mkdir(exist_ok=False)
    archive=h.SNAP/"snapshot.tar.gz"
    layout=manifest["layout"]
    try:
        h.gh("run","download",source_run,"--name",name,"--dir",str(h.SNAP),"--repo",REPO)
        if (json.loads((h.SNAP/"manifest.json").read_text())!=manifest
            or archive.stat().st_size!=manifest["bytes"] or h.file_digest(archive)!=manifest["sha256"]):
            raise ValueError("Predecessor snapshot integrity mismatch")
        h.inspect_archive(archive,layout)
    except (OSError,ValueError,KeyError,RuntimeError,subprocess.CalledProcessError,SystemExit):
        # The observer has not been stopped or modified. An unavailable or
        # invalid snapshot is never restored; parent+journal is independent.
        shutil.rmtree(h.SNAP)
        print("Snapshot unavailable or invalid; use parent and durable transaction journal",flush=True)
        return
    # The observer was needed only to prove the published checkpoint.
    # Replace that disposable local database with the verified stopped snapshot.
    install_cycle_snapshot(manifest,stop_observer=True)

def install_cycle_snapshot(manifest,stop_observer):
    archive=h.SNAP/"snapshot.tar.gz"
    layout=manifest["layout"]
    if stop_observer:
        h.clean_stop()
        h.shell("sudo","rm","-rf","--",str(h.DB))
    elif h.DB.exists():
        raise SystemExit("Bootstrap requires a fresh node database")
    h.DB.mkdir(); h.DB.chmod(0o777)
    root=h.DB/"chain"; root.mkdir(); root.chmod(0o777)
    dest=root/pathlib.PurePosixPath(layout["instance"])
    dest.mkdir(parents=True,exist_ok=True)
    h.shell("sudo","chown",f'{layout["uid"]}:{layout["gid"]}',str(dest))
    h.shell("sudo","chmod",layout["mode"],str(dest))
    h.shell("sudo","tar","--numeric-owner","--same-owner","-xzf",str(archive),"-C",str(root))
    marker="restored-snapshot.json" if stop_observer else "bootstrap-snapshot.json"
    (STATE/marker).write_text(json.dumps(manifest))
    # This copy is no longer needed locally; the immutable predecessor artifact remains.
    archive.unlink()
    (h.SNAP/"manifest.json").unlink()
    h.SNAP.rmdir()

def bootstrap_api(*args):
    return json.loads(subprocess.check_output(["gh","api",*args],text=True,
                                               stderr=subprocess.PIPE,timeout=30))

def compatible_snapshot_source(source_sha):
    # Exact chain configuration and binary provenance, not identical
    # orchestration source: RPC/diagnostic edits do not change the database.
    for path in (CONFIG,DEPLOYMENT,"node/mainnet-private-v2.json"):
        item=bootstrap_api("-X","GET",f"repos/{REPO}/contents/{path}","-f","ref="+source_sha)
        if base64.b64decode(item["content"])!=pathlib.Path(path).read_bytes():
            return False
    item=bootstrap_api("-X","GET",f"repos/{REPO}/contents/node/mainnet-handoff-v3.py","-f","ref="+source_sha)
    source=base64.b64decode(item["content"]).decode()
    image=re.search(r'^NITRO_IMAGE="([^"]+)"$',source,re.M)
    return bool(image and image.group(1)==NITRO_IMAGE)

# Explicit recovery may settle a previously unpublished clean snapshot in a
# separate run. This receipt reference is public, non-secret metadata only.
# It is not a replacement for the independent canonical match below.
EXPLICIT_PUBLICATION_RECEIPTS={"49776013514":"51250536727"}

def confirmed_snapshot_release(source_run, manifest, release):
    if release["block"] == manifest["block"]:
        return release
    publication_run=EXPLICIT_PUBLICATION_RECEIPTS.get(source_run)
    if not publication_run or release.get("snapshot")!=manifest:
        raise ValueError("Snapshot does not equal durable published release")
    run=bootstrap_api(f"repos/{REPO}/actions/runs/{publication_run}")
    if (str(run["id"])!=publication_run or run["status"]!="completed"
        or run["head_branch"]!=os.environ["GITHUB_REF_NAME"]):
        raise ValueError("Explicit publication producer not terminal on same branch")
    item=bootstrap_api("-X","GET",f"repos/{REPO}/contents/handoff-evidence/mainnet-forced-publication-{publication_run}.json",
                       "-f","ref=handoff-evidence-"+publication_run)
    envelope=json.loads(base64.b64decode(item["content"]))
    receipt=envelope["data"]
    published=receipt["published"]
    if (envelope["repository"]!=REPO or str(envelope["campaign"])!=publication_run
        or str(envelope["run"])!=publication_run or str(receipt["run"])!=publication_run
        or receipt["configSha"]!=run["head_sha"] or receipt["chainId"]!=7333
        or str(receipt["source"])!=source_run or receipt["target"]!=manifest["block"]
        or published["block"]!=manifest["block"] or published["observedLatest"]!=manifest["block"]["number"]
        or receipt["previousParentBatchCount"]!=release["batch"]+1
        or published["parentBatchCount"]<=receipt["previousParentBatchCount"]
        or published["batch"]>=published["parentBatchCount"]):
        raise ValueError("Explicit publication receipt does not bind snapshot")
    return {"block":published["block"],"batch":published["batch"]}

def bootstrap_latest_snapshot():
    # Both normal and explicit publication startup may bootstrap a verified
    # published snapshot. Explicit recovery still verifies its original
    # canonical release and restores its separately preserved unpublished data.
    genesis=(d.get("rpcOrigin",{}).get("earlyTransition") or {}).get("incumbentGenesis")
    if not genesis: return None
    heartbeat_stage("Discover latest compatible published snapshot")
    compatibility={}
    for page in range(1,11):
        try:
            listing=bootstrap_api("-X","GET",f"repos/{REPO}/actions/artifacts","-f","per_page=100","-f","page="+str(page))
            artifacts=listing["artifacts"]
        except (OSError,ValueError,KeyError,subprocess.SubprocessError):
            print("Snapshot discovery unavailable; use parent and durable journal",flush=True)
            return None
        candidates=sorted((a for a in artifacts if not a["expired"] and
            re.fullmatch(r"mainnet-cycle-snapshot-[0-9]+",a["name"]) and
            (a.get("workflow_run") or {}).get("head_branch")==os.environ["GITHUB_REF_NAME"]),
            key=lambda a:a["created_at"],reverse=True)
        for artifact in candidates:
            source=artifact["workflow_run"]
            source_run=str(source["id"])
            source_sha=source["head_sha"]
            if source_run==RUN or artifact["name"]!="mainnet-cycle-snapshot-"+source_run: continue
            try:
                run=bootstrap_api(f"repos/{REPO}/actions/runs/{source_run}")
                if (run["status"]!="completed" or run["conclusion"]!="success"
                    or run["head_sha"]!=source_sha or run["head_branch"]!=os.environ["GITHUB_REF_NAME"]):
                    continue
                if source_sha not in compatibility:
                    compatibility[source_sha]=compatible_snapshot_source(source_sha)
                if not compatibility[source_sha]: continue
                heartbeat_stage("Download compatible published snapshot")
                h.SNAP.mkdir(exist_ok=False)
                subprocess.run(["gh","run","download",source_run,"--name",artifact["name"],
                                "--dir",str(h.SNAP),"--repo",REPO],check=True,timeout=120,
                                stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
                manifest=json.loads((h.SNAP/"manifest.json").read_text())
                archive=h.SNAP/"snapshot.tar.gz"
                campaign=str(manifest["campaign"])
                if (manifest["version"]!=1 or manifest["run"]!=source_run
                    or not campaign.isdecimal() or manifest["chainId"]!=7333 or manifest["parentChainId"]!=42161
                    or manifest["configSha"]!=source_sha or manifest["genesis"]!=genesis
                    or archive.stat().st_size!=manifest["bytes"] or h.file_digest(archive)!=manifest["sha256"]):
                    raise ValueError("Snapshot manifest or archive differs")
                item=bootstrap_api("-X","GET",f"repos/{REPO}/contents/handoff-evidence/mainnet-release-{source_run}.json",
                                   "-f","ref=handoff-evidence-"+campaign)
                envelope=json.loads(base64.b64decode(item["content"]))
                release=envelope["data"]
                if (envelope["repository"]!=REPO or str(envelope["campaign"])!=campaign
                    or str(envelope["run"])!=source_run or release["run"]!=source_run
                    or release["configSha"]!=source_sha or release["chainId"]!=7333):
                    raise ValueError("Invalid durable release provenance")
                release=confirmed_snapshot_release(source_run,manifest,release)
                h.inspect_archive(archive,manifest["layout"])
            except (OSError,ValueError,KeyError,TypeError,RuntimeError,subprocess.SubprocessError,SystemExit) as exc:
                if h.SNAP.exists(): shutil.rmtree(h.SNAP)
                print("Snapshot candidate rejected",source_run,type(exc).__name__,flush=True)
                continue
            # Installation is deliberately outside the candidate fallback.
            # Never start Nitro on a partially extracted database.
            (STATE/"genesis.json").write_text(json.dumps(genesis))
            heartbeat_stage("Restore latest compatible published snapshot")
            install_cycle_snapshot(manifest,stop_observer=False)
            record("mainnet-bootstrap-snapshot",{"sourceRun":source_run,"sourceCampaign":campaign,
                    "sourceConfigSha":source_sha,"artifactId":artifact["id"],
                    "block":manifest["block"],"batch":release["batch"],"snapshotSha256":manifest["sha256"]})
            print("Restored compatible published snapshot",source_run,"block",manifest["block"]["number"],flush=True)
            return {"manifest":manifest,"release":release}
        if len(artifacts)<100: break
    print("No compatible published snapshot; use parent and durable journal",flush=True)
    return None

def snapshot_matches(manifest):
    if not identity(): return None
    b=h.block_ref(manifest["block"]["number"])
    if b is None: return None
    if b!=manifest["block"]: raise SystemExit("Unpublished child checkpoint differs from snapshot")
    return True

def init():
    (STATE/"job-start").write_text(str(job_epoch()))
    # Two alternating slots, with immutable evidence scoped to each run.
    # Only a fresh campaign may start without a predecessor.
    if PREDECESSOR=="0":
        if STAGE!=1 or CAMPAIGN!=RUN: raise SystemExit("Initial run must use slot 1 and its own campaign ID")
        runs=json.loads(h.gh("api",f"repos/{REPO}/actions/workflows/nitro-testnet-handoff.yml/runs?per_page=100"))["workflow_runs"]
        for rr in runs:
            if str(rr["id"])==RUN or rr["status"]=="completed": continue
            jobs=json.loads(h.gh("api",f"repos/{REPO}/actions/runs/{rr['id']}/jobs"))["jobs"]
            if any(x["name"]=="mainnet-startup" and x["status"]!="completed" for x in jobs):
                raise SystemExit("Another mainnet startup job is already active or queued")
    start_parent()
    verify_parent()
    bootstrap=bootstrap_latest_snapshot()
    runtime(False)
    g=mainnet_wait("Receipt-derived mainnet observer readiness",identity,timeout=60)
    ref={"hash":g["hash"],"stateRoot":g["stateRoot"]}
    if bootstrap:
        mainnet_wait("Verify restored snapshot block and roots",lambda:snapshot_matches(bootstrap["manifest"]),timeout=60)
        mainnet_wait("Verify restored published checkpoint against parent",lambda:match(bootstrap["release"]),progress=True)
    if PREDECESSOR=="0":
        transition=d.get("rpcOrigin",{}).get("earlyTransition")
        if transition:
            if ref!=transition["incumbentGenesis"]: raise SystemExit("Early transition genesis mismatch")
            last_report=0
            def recovered():
                nonlocal last_report
                x=canonical()
                if not x or x["parentBatchCount"]<transition["minimumParentBatchCount"]:
                    if time.monotonic()-last_report>=60:
                        last_report=time.monotonic()
                        print("Observer child head",h.num(CHILD,"eth_blockNumber"),
                              "syncing",rpc(CHILD,"eth_syncing"),"published",x,flush=True)
                        print((E/"parent-rpc.log").read_text()[-4000:],flush=True)
                        subprocess.run(["docker","logs","--tail","15",h.NODE],check=False)
                    return None
                if not pending_clear(): return None
                if transition.get("checkpoint") and not match(transition["checkpoint"]): return None
                return x
            recovered_head=mainnet_wait("Early transition published state and drained operational nonces",recovered,progress=True)
            record("mainnet-recovery",{"incumbent":transition["incumbentRunId"],"checkpoint":recovered_head})
    else:
        rid,first=mainnet_wait("Incumbent genesis evidence",lambda:evidence("mainnet-genesis",PREDECESSOR),ports=(),timeout=45*60)
        if rid!=PREDECESSOR or first["slot"]!=3-STAGE or any(first[k]!=v for k,v in ref.items()): raise SystemExit("Independent genesis or predecessor slot mismatch")
    record("mainnet-genesis",{**ref,"slot":STAGE,"predecessor":PREDECESSOR})
    (STATE/"genesis.json").write_text(json.dumps(ref))
    source_run=os.environ.get("MAINNET_PUBLISH_SNAPSHOT_RUN","")
    if source_run:
        # Explicit one-time publication. Normal restarts do not publish.
        if PREDECESSOR!="0" or not source_run.isdecimal() or source_run==RUN:
            raise SystemExit("Invalid explicit publication recovery source")
        old=json.loads(h.gh("api",f"repos/{REPO}/actions/runs/{source_run}"))
        if old["status"]!="completed" or old["head_branch"]!=os.environ["GITHUB_REF_NAME"]:
            raise SystemExit("Publication source is not a terminated mainnet run")
        # Successor evidence is stored under its original campaign, not under
        # each successor run ID. Derive the campaign only from the source run's
        # existing workflow title, then independently verify the envelope.
        source_title=old.get("display_title","")
        title_match=re.fullmatch(r"CurveYield mainnet successor ([0-9]+)/[0-9]+/[12]",source_title)
        source_campaign=title_match.group(1) if title_match else source_run
        item=json.loads(h.gh("api","-X","GET",f"repos/{REPO}/contents/handoff-evidence/mainnet-release-{source_run}.json","-f","ref=handoff-evidence-"+source_campaign))
        envelope=json.loads(base64.b64decode(item["content"]))
        rel=envelope["data"]
        if (envelope["repository"]!=REPO or str(envelope["run"])!=source_run or rel["run"]!=source_run
            or str(envelope["campaign"])!=source_campaign
            or rel["chainId"]!=7333 or rel["configSha"]!=old["head_sha"] or not rel.get("snapshot")
            or rel["snapshot"]["genesis"]!=ref):
            raise SystemExit("Explicit publication recovery evidence differs")
        mainnet_wait("Original canonical release and operational nonce drain",lambda:match(rel) if pending_clear() else None,progress=True)
        restore_cycle_snapshot(rel["snapshot"],source_run,str(envelope["campaign"]),old["head_sha"])
        if not (STATE/"restored-snapshot.json").is_file():
            raise SystemExit("Explicit publication requires the exact preserved snapshot")
        (STATE/"publish-recovered-snapshot.json").write_text(json.dumps({"source":source_run,"snapshot":rel["snapshot"],"parentBatchCount":h.batch_count()}))
        record("mainnet-publication-recovery",{"source":source_run,"snapshot":rel["snapshot"]})
    if PREDECESSOR!="0":
        rid,check=mainnet_wait("Incumbent published checkpoint",lambda:evidence("mainnet-checkpoint",PREDECESSOR),ports=(),timeout=45*60)
        if rid!=PREDECESSOR: raise SystemExit("Unexpected checkpoint producer")
        mainnet_wait("Independent canonical checkpoint recovery",lambda:match(check),progress=True)
        # Each attempt owns an immutable record; a failed attempt cannot
        # prevent a replacement from recording its own synchronization.
        record("mainnet-synced",{"predecessor":PREDECESSOR,"block":check["block"],"batch":check["batch"]})
        done=mainnet_wait("Incumbent job terminated",predecessor_complete,ports=(),timeout=45*60)
        release=evidence("mainnet-release",PREDECESSOR)
        # Journal-backed runs can recover from the parent plus signed intents
        # even when an unexpected timeout prevented snapshot/release publication.
        rel=release[1] if release else None
        if release and release[0]!=PREDECESSOR: raise SystemExit("Unexpected incumbent release")
        # An assigned successor may be replaced only before activation.
        # An unassigned deadline release is safe for a synchronized successor
        # on this exact campaign/revision and alternating slot.
        successor_run(RUN,PREDECESSOR,STAGE)
        if rel and rel["successor"] not in (None,RUN):
            assigned=successor_run(rel["successor"],PREDECESSOR,STAGE)
            if not assigned or assigned["status"]!="completed" or assigned["conclusion"]=="success":
                raise SystemExit("Assigned successor has not failed")
        if prior_activation(PREDECESSOR,STAGE):
            raise SystemExit("Another successor already acquired active authority")
        if rel: mainnet_wait("Final incumbent canonical head",lambda:match(rel),progress=True)
        mainnet_wait("Successor canonical state and no pending operational nonces",lambda:canonical() if pending_clear() else None,progress=True)
        if STAGE==2 and rel and rel.get("snapshot"):
            restore_cycle_snapshot(rel["snapshot"])
        elif STAGE==1 and rel and rel.get("snapshot"):
            raise SystemExit("Slot B release must be published before slot A promotion")
        # If no release or A snapshot exists, activation replays the durable
        # journal from independently verified parent state before opening RPC.
        record("mainnet-promotion-ready",{"predecessor":PREDECESSOR,"predecessorConclusion":done["conclusion"],"releaseRecorded":bool(rel),"checkpoint":check["block"]})
def start_origin(token):
    if not token: return None
    # Named tunnel must already be configured with Access and localhost-only RPC ingress.
    binary=T/"cloudflared-mainnet"
    with binary.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!="97bb3b02d23a5980fc9c15a1a270e692da1923f103f920d5b16d4931d5ab55e7":
            raise SystemExit("Cloudflared binary digest mismatch")
    env={"PATH":os.environ.get("PATH","/usr/bin:/bin"),"TUNNEL_TOKEN":token}
    proc=subprocess.Popen([str(binary),"tunnel","--no-autoupdate","run"],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    def stop():
        if proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired: proc.kill(); proc.wait()
    atexit.register(stop)
    return stop

def activate():
    tunnel_token=os.environ.pop("MAINNET_TUNNEL_TOKEN","").strip()
    if PREDECESSOR!="0" and not (E/"mainnet-promotion-ready.json").exists(): raise SystemExit("Successor has not established release and canonical state")
    restored=STATE/"restored-snapshot.json"
    if not restored.exists(): h.clean_stop()
    verify_parent()
    record("mainnet-activation-started",{"slot":STAGE,"predecessor":PREDECESSOR})
    publish=STATE/"publish-recovered-snapshot.json"
    # Verify the exact recovered receipts in a read-only observer before any
    # signing-capable publication runtime is started.
    runtime(not publish.exists())
    mainnet_wait("Publication observer readiness" if publish.exists() else "Active authorized Nitro and BoLD readiness",identity,timeout=60)
    if restored.exists():
        mainnet_wait("Restored unpublished child checkpoint",lambda:snapshot_matches(json.loads(restored.read_text())),timeout=60)
    journal=journal_module.Journal(CHILD,T)
    heartbeat_stage("Recover durable journal")
    try:
        journal.recover(lambda done,total: heartbeat_stage(f"Recover durable journal {done}/{total}"),seconds=68,verify_only=publish.exists())
    except (journal_module.JournalError, OSError, TimeoutError) as error:
        reason="68-second journal recovery deadline reached" if "deadline" in str(error).lower() or isinstance(error,TimeoutError) else "Journal reconciliation failed: "+type(error).__name__
        fail_wait("Recover durable journal",reason)
    if publish.exists():
        # Reuse the normal slot-B flush before reopening public RPC.
        request=json.loads(publish.read_text())
        if not snapshot_matches(request["snapshot"]):
            raise SystemExit("Recovered publication snapshot does not match")
        target=h.block_ref(h.num(CHILD,"eth_blockNumber"))
        if not target or target!=request["snapshot"]["block"]:
            raise SystemExit("Publication target differs from the exact recovered snapshot")
        prior=mainnet_wait("Confirm original parent checkpoint and drained nonce",lambda:canonical() if pending_clear() else None,timeout=60)
        if prior["block"]["number"]>=target["number"] or prior["parentBatchCount"]!=request["parentBatchCount"]:
            raise SystemExit("Publication target already settled or parent batch state changed")
        h.clean_stop()
        record("mainnet-forced-publication-started",{"source":request["source"],"target":target})
        runtime(True,flush=True,publication_only=True)
        mainnet_wait("Explicit publication restored target",lambda:snapshot_matches({"block":target}),timeout=60)
        def published():
            x=canonical()
            if not x or x["block"]["number"]!=x["observedLatest"] or x["block"]["number"]<target["number"]:
                return None
            if h.block_ref(target["number"])!=target:
                raise SystemExit("Published target differs from recovered snapshot")
            return x
        final=mainnet_wait("Explicit native batch publication",published,timeout=180)
        mainnet_wait("Publication operational pending nonce drain",pending_clear,ports=(4000,))
        record("mainnet-forced-publication",{"source":request["source"],"target":target,"published":final,"previousParentBatchCount":request["parentBatchCount"]})
        print("Explicit publication complete:",json.dumps(final),flush=True)
        h.clean_stop()
        runtime(True,reuse_signers=True)
        mainnet_wait("Resume serving exact published recovery",lambda:snapshot_matches({"block":target}),timeout=60)
    stop_journal=journal.start()
    atexit.register(stop_journal)
    record("mainnet-active-"+str(STAGE),{"batchPoster":poster,"validator":validator,"elapsedSeconds":elapsed(),"journalBranch":journal_module.BRANCH,"journalEntries":len(journal.entries)})
    heartbeat_stage("Start public RPC origin")
    stop_origin=start_origin(tunnel_token)
    del tunnel_token
    # Local chain integrity/authority remains mandatory. A public-route outage
    # must not tear down an otherwise healthy, journal-backed node.
    public_ready=None
    verified_profile=False
    next_public_probe=0
    while elapsed()<DISPATCH_MINUTE*60:
        mainnet_wait("Active local node health",identity,ports=(8450,),timeout=60)
        if time.monotonic()>=next_public_probe:
            ready,reason=verify_public_origin()
            if ready!=public_ready:
                record("mainnet-public-rpc-"+("ready" if ready else "unavailable")+"-"+str(time.time_ns()),
                       {"ready":ready,"localNodeHealthy":True,"reason":reason,"elapsedSeconds":elapsed()})
                public_ready=ready
            if ready and not verified_profile:
                record_live_watchdog_profile()
                verified_profile=True
            next_public_probe=time.monotonic()+30
        time.sleep(10)
    heartbeat_stage("Recover canonical checkpoint before handoff")
    dispatch_at=time.time()
    cp=None
    while elapsed()<SNAPSHOT_MINUTE*60:
        try:
            cp=canonical()
            if cp: break
        except (OSError,KeyError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
            print("Published checkpoint retry: "+str(e)[:160],flush=True)
        time.sleep(10)
    rid=None
    if cp:
        record("mainnet-checkpoint",{"block":cp["block"],"batch":cp["batch"],"dispatchEpoch":dispatch_at,"elapsedSeconds":elapsed()})
        rid=await_successor(cp)
    if stop_origin: stop_origin()
    atexit.unregister(stop_journal)
    stop_journal()
    # Persist a clean checkpoint before the artifact upload and any B publication.
    # This also retains unpublished state if the B batch poster cannot finish.
    snapshot=capture_cycle_snapshot()
    (STATE/"cycle-handoff.json").write_text(json.dumps({"successor":rid,"checkpoint":cp,"snapshot":snapshot,"dispatchEpoch":dispatch_at}))

def finish():
    # The workflow uploads the snapshot before entering this step. No publication
    # happens during A, or during the public serving interval of B.
    state=json.loads((STATE/"cycle-handoff.json").read_text())
    snapshot=state["snapshot"]
    cp=state["checkpoint"]
    if not cp:
        raise SystemExit("No canonical parent checkpoint before deadline; clean snapshot uploaded for recovery")
    if h.file_digest(h.SNAP/"snapshot.tar.gz")!=snapshot["sha256"]:
        raise SystemExit("Local cycle snapshot changed before release")
    if STAGE==1 or snapshot["block"]["number"]==cp["block"]["number"]:
        # No new blocks: skip the publication runtime entirely, even in slot B.
        f=cp
    else:
        # Native Nitro posts only if its message count exceeds the posted
        # message count; no empty transaction when no new blocks exist.
        # Shut the delayed sequencer off during this window and leave RPC closed
        # so incoming activity cannot move the target while publication drains.
        runtime(True,flush=True)
        mainnet_wait("Slot B restored publication target",lambda:snapshot_matches(snapshot),timeout=60)
        def final():
            x=canonical()
            return x if x and x["block"]["number"]==x["observedLatest"] else None
        f=mainnet_wait("Slot B published final head",final)
        h.clean_stop()
    mainnet_wait("Incumbent operational pending nonce drain",pending_clear,ports=(4000,))
    # Resolve an actual terminal failure during snapshot/publication before
    # releasing authority. After release only the failing successor retries.
    assigned=state["successor"]
    try:
        dispatch()
        candidate=tracked_successor()
        if candidate and candidate["status"]!="completed":
            assigned=str(candidate["id"])
    except (OSError,KeyError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
        print("Final successor status unavailable: "+str(e)[:160],flush=True)
    finally:
        record("mainnet-release",{"successor":assigned,"block":f["block"],"batch":f["batch"],
              **({"snapshot":snapshot} if STAGE==1 else {}),
              "elapsedSeconds":elapsed(),"dispatchToReleaseSeconds":time.time()-state["dispatchEpoch"]})

def cleanup():
    # Preserve the failure record if one already exists; capture final state
    # before deleting the container. Never dump private config or full inspect.
    path=E/"mainnet-rpc-diagnostics.json"
    state=json.loads(path.read_text()) if path.exists() else diagnostic_state("runner cleanup")
    persist_diagnostics(state)
    subprocess.run(["docker","rm","-f",h.NODE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    pid=STATE/"parent-rpc.pid"
    if pid.exists():
        try: os.kill(int(pid.read_text()),15)
        except ProcessLookupError: pass
        pid.unlink()
    (STATE/"active.json").unlink(missing_ok=True)

if __name__=="__main__":
    phase=sys.argv[1]
    if phase=="heartbeat-publish": publish_heartbeat()
    else:
        action={"init":init,"activate":activate,"finish":finish,"cleanup":cleanup,"retry-successor":retry_successor}[phase]
        if phase in ("init","activate","finish"): run_with_heartbeat(phase,action)
        else: action()
