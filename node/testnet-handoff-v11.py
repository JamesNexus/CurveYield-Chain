"""Finite two-generation live testnet handoff. No mainnet keys or transactions."""
import base64, hashlib, json, os, pathlib, shutil, subprocess, sys, tarfile, time, urllib.request, urllib.error
from eth_account import Account
from eth_utils import keccak, to_checksum_address
E = pathlib.Path("evidence")
E.mkdir(exist_ok=True)
T = pathlib.Path(os.environ["RUNNER_TEMP"])
RUN = os.environ["GITHUB_RUN_ID"]
REPO = os.environ["GITHUB_REPOSITORY"]
DRIVER_REPO = "curveyield3/Contract-Automation"
NODE_REPO = "curveyield3/CurveYield-Chain"
CAMPAIGN = os.environ.get("CAMPAIGN") or RUN
STAGE = int(os.environ.get("STAGE") or "1")
PREDECESSOR = os.environ.get("PREDECESSOR") or "0"
SENDER = os.environ.get("SENDER","") or ((E/"sender.txt").read_text().strip() if (E/"sender.txt").exists() else "")
BRANCH = "handoff-evidence-"+CAMPAIGN
assert CAMPAIGN.isdecimal() and (REPO in (DRIVER_REPO,NODE_REPO) or
    (REPO=="JamesNexus/CurveYield-Chain" and __name__!="__main__" and
     (os.environ.get("BACKUP_OBSERVER_MODE")=="1" or
      (os.environ.get("BACKUP_HA_CANDIDATE")=="1" and os.environ.get("GITHUB_REF_NAME")=="full-backup-ha-candidate-20261223"))))
TRANSPORT_KEY = T/"handoff-transport.pem"
PARENT = "https://arbitrum-sepolia.gateway.tenderly.co"
LOCAL_PARENT = "http://127.0.0.1:4008"
CHILD = "http://127.0.0.1:8449"
INBOX = "0x26066d29596c33aed28cf175f735b7d4df2a5afb"
SEQUENCER_INBOX = "0x805c8444873fcb16389c8e6306b14f36388f00ed"
GENESIS = "0x536a8c2d185c200629f6e1fa367daae8cc75992536c7d2bbe148e602d37c547c"
ROOT = "0x6cc4e553accc4903d45f8e5b6b724481229dcf54e16c538c9b44787dc0332138"
POSTER = "0xbf1fab164d8ae70e7f62580bb7dccd6dd25aa968"
NODE = "cy-live-handoff"
DB = T/"handoff-db"
SNAP = T/"handoff-snapshot"
DB_DIRS = ("arbitrumdata","l2chaindata","wasm","classic-msg")
FIELDS = ("hash","stateRoot","receiptsRoot","transactionsRoot")
DEPOSIT = 100_000_000_000_000
FUND = 300_000_000_000_000
def put(name, obj):
    (E/(name+".json")).write_text(json.dumps(obj,indent=2)+"\n")
    print(name, json.dumps(obj),flush=True)
    if name in ("wallet-address","deposit","tx-1","tx-2","handoff-result") and REPO==DRIVER_REPO:
        publish(name,obj)
    if name in ("ready","checkpoint","promotion","released","synced") and REPO==NODE_REPO:
        publish(name+"-"+str(STAGE),obj)
    return obj
def get(name): return json.loads((E/(name+".json")).read_text())
class RpcError(RuntimeError):
    def __init__(self, method, code, message):
        self.method,self.code,self.message=method,code,message
        super().__init__(f"{method} RPC error {code}: {message[:180]}")
_parent_next=0.0
def rpc(url, method, params=(), request_id=1):
    global _parent_next
    q=urllib.request.Request(url,data=json.dumps({"jsonrpc":"2.0","id":request_id,"method":method,"params":params}).encode(),headers={"Content-Type":"application/json"})
    for attempt in range(7):
        if url==PARENT:
            time.sleep(max(0,_parent_next-time.monotonic()))
            _parent_next=time.monotonic()+1.0
        try:
            with urllib.request.urlopen(q,timeout=25) as res: out=json.load(res)
            if "result" not in out:
                error=out.get("error",{})
                raise RpcError(method,error.get("code"),str(error.get("message","unknown")))
            return out["result"]
        except urllib.error.HTTPError as e:
            if url!=PARENT or e.code!=429 or attempt==6: raise
            try: retry_after=float(e.headers.get("Retry-After","0"))
            except ValueError: retry_after=0
            delay=max(retry_after,2**(attempt+1))
            print(f"Parent RPC {method}: HTTP 429; respecting retry delay {delay}s",flush=True)
            _parent_next=max(_parent_next,time.monotonic()+delay)
def num(url,method,params=()): return int(rpc(url,method,params),16)
def selector(sig): return keccak(text=sig)[:4].hex()
def gh(*args):
    return subprocess.check_output(["gh",*args],text=True,stderr=subprocess.PIPE)
def shell(*args): subprocess.run(args,check=True)
def public_json(url):
    q=urllib.request.Request(url,headers={"Accept":"application/json","User-Agent":"CurveYield-handoff","Cache-Control":"no-cache"})
    try:
        with urllib.request.urlopen(q,timeout=20) as res: return json.load(res)
    except urllib.error.HTTPError as e:
        if e.code==404: return None
        raise
def relay_read(repo,name):
    url=f"https://raw.githubusercontent.com/{repo}/{BRANCH}/handoff-evidence/{name}.json?t={int(time.time()//10)}"
    v=public_json(url)
    if v is None: return None
    assert v["campaign"]==CAMPAIGN and v["repository"]==repo and str(v["run"]).isdecimal()
    return str(v["run"]),v["data"]
def publish(name,obj):
    envelope={"campaign":CAMPAIGN,"repository":REPO,"run":RUN,"data":obj}
    ref=f"repos/{REPO}/git/ref/heads/{BRANCH}"
    try: gh("api",ref)
    except subprocess.CalledProcessError:
        try: gh("api","-X","POST",f"repos/{REPO}/git/refs","-f","ref=refs/heads/"+BRANCH,"-f","sha="+os.environ["GITHUB_SHA"])
        except subprocess.CalledProcessError: gh("api",ref)
    path=f"repos/{REPO}/contents/handoff-evidence/{name}.json"
    payload=base64.b64encode((json.dumps(envelope,sort_keys=True)+"\n").encode()).decode()
    for attempt in range(3):
        try:
            gh("api","-X","PUT",path,"-f","branch="+BRANCH,"-f","message=Record handoff "+name,"-f","content="+payload)
            return
        except subprocess.CalledProcessError:
            try:
                existing=json.loads(gh("api","-X","GET",path,"-f","ref="+BRANCH))
                if base64.b64decode(existing["content"])==base64.b64decode(payload): return
                prior=json.loads(base64.b64decode(existing["content"]))
                if name=="wallet-address" and prior["campaign"]==CAMPAIGN and prior["repository"]==REPO and prior["data"]==obj: return
                raise SystemExit("Immutable campaign evidence already exists: "+name)
            except subprocess.CalledProcessError:
                if attempt==2: raise
                time.sleep(3)
def artifact(name,run=None):
    producer=DRIVER_REPO if name in ("deposit","tx-1","tx-2","wallet-address") else NODE_REPO
    if producer!=REPO:
        value=relay_read(producer,name)
        if value and run and value[0]!=str(run): raise SystemExit("Unexpected producer run")
        return value
    path=f"repos/{REPO}/contents/handoff-evidence/{name}.json"
    try:
        item=json.loads(gh("api","-X","GET",path,"-f","ref="+BRANCH))
    except subprocess.CalledProcessError as e:
        if "HTTP 404" in (e.stderr or ""): return None
        raise RuntimeError("Campaign evidence read failed: "+(e.stderr or "").strip()[:180]) from None
    value=json.loads(base64.b64decode(item["content"]))
    assert value["campaign"]==CAMPAIGN and value["repository"]==producer
    rid=str(value["run"])
    assert rid.isdecimal() and (run is None or rid==str(run))
    return rid,value["data"]
def transport_public():
    if not TRANSPORT_KEY.exists():
        fd=os.open(TRANSPORT_KEY,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,"wb") as f:
            subprocess.run(["openssl","genpkey","-algorithm","RSA","-pkeyopt","rsa_keygen_bits:2048"],stdout=f,stderr=subprocess.DEVNULL,check=True)
    return subprocess.check_output(["openssl","pkey","-in",str(TRANSPORT_KEY),"-pubout"],text=True)
def encrypt_tx(raw,pem):
    key=T/"handoff-transport-public.pem"
    key.write_text(pem)
    enc=subprocess.check_output(["openssl","pkeyutl","-encrypt","-pubin","-inkey",str(key),"-pkeyopt","rsa_padding_mode:oaep","-pkeyopt","rsa_oaep_md:sha256"],input=raw)
    return base64.b64encode(enc).decode()
def decrypt_tx(ciphertext):
    raw=subprocess.check_output(["openssl","pkeyutl","-decrypt","-inkey",str(TRANSPORT_KEY),"-pkeyopt","rsa_padding_mode:oaep","-pkeyopt","rsa_oaep_md:sha256"],input=base64.b64decode(ciphertext,validate=True))
    return "0x"+raw.hex()
def wait(label, check, tick=lambda:None, pause=5):
    start=time.monotonic()
    while True:
        tick()
        try:
            value=check()
            if value is not None: return value
        except (OSError,KeyError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
            print(label+": "+str(e)[:160],flush=True)
        if int(time.monotonic()-start)%60<5: print(label+": pending",flush=True)
        time.sleep(pause)
def dispatch(stage, predecessor, sender):
    shell("gh","workflow","run","nitro-testnet-handoff.yml","--repo",REPO,"--ref",os.environ["GITHUB_REF_NAME"],"-f","profile=testnet-handoff-node","-f","campaign="+CAMPAIGN,"-f","stage="+str(stage),"-f","predecessor="+str(predecessor),"-f","sender="+sender)
def chaincheck(url, expected):
    assert num(url,"eth_chainId")==expected, "Incorrect chain identity"
def wallet():
    supplied=os.environ.get("CURVEYIELD_CHAIN_SIGNER","").strip()
    if not supplied: raise SystemExit("Missing Actions secret CURVEYIELD_CHAIN_SIGNER")
    try: return Account.from_key(supplied)
    except (ValueError, TypeError): raise SystemExit("CURVEYIELD_CHAIN_SIGNER is not a valid EVM private key") from None
def sign_and_send(url, account, tx):
    chaincheck(url,tx["chainId"])
    tx=dict(tx)
    if tx.get("to") is not None: tx["to"]=to_checksum_address(tx["to"])
    signed=account.sign_transaction(tx)
    raw="0x"+signed.raw_transaction.hex().removeprefix("0x")
    txhash="0x"+signed.hash.hex().removeprefix("0x")
    try: assert rpc(url,"eth_sendRawTransaction",[raw]).lower()==txhash.lower()
    except Exception:
        # Do not blindly rebroadcast a transaction after ambiguous submission.
        if not rpc(url,"eth_getTransactionByHash",[txhash]): raise
    return txhash
def wallet_init():
    acct=wallet()
    # Verify transaction serialization locally before announcing an address for funding.
    acct.sign_transaction({"chainId":421614,"nonce":0,"to":to_checksum_address(INBOX),"value":DEPOSIT,"data":"0x"+selector("depositEth()"),"gas":100000,"gasPrice":1})
    put("wallet-address",{"campaign":CAMPAIGN,"address":acct.address,"parentChainId":421614,"requiredParentBalanceWei":str(FUND),"depositWei":str(DEPOSIT)})
def fund():
    acct=wallet(); chaincheck(PARENT,421614)
    # A retry in the same campaign must never create a second deposit.
    existing=relay_read(DRIVER_REPO,"deposit")
    if existing:
        _,d=existing
        assert d["sender"].lower()==acct.address.lower() and int(d["valueWei"])==DEPOSIT
        r=rpc(PARENT,"eth_getTransactionReceipt",[d["tx"]])
        assert r and r["status"]=="0x1" and r["from"].lower()==acct.address.lower() and r["to"].lower()==INBOX.lower()
        (E/"deposit.json").write_text(json.dumps(d,indent=2)+"\n")
        print("Reusing verified campaign deposit "+d["tx"],flush=True)
        return
    reuse=os.environ.get("REUSE_DEPOSIT_TX","").strip()
    if reuse:
        assert len(reuse)==66 and reuse.startswith("0x")
        tx=rpc(PARENT,"eth_getTransactionByHash",[reuse])
        r=rpc(PARENT,"eth_getTransactionReceipt",[reuse])
        assert tx and r and r["status"]=="0x1" and r["from"].lower()==acct.address.lower() and r["to"].lower()==INBOX
        assert int(tx["value"],16)==DEPOSIT and tx["input"].lower()=="0x"+selector("depositEth()")
        safe=rpc(PARENT,"eth_getBlockByNumber",["safe",False])
        assert int(safe["number"],16)>=int(r["blockNumber"],16)
        put("deposit",{"tx":reuse,"receipt":r,"sender":acct.address,"valueWei":str(DEPOSIT),"reused":True})
        return
    def balance():
        b=num(PARENT,"eth_getBalance",[acct.address,"latest"])
        return b if b>=FUND else None
    b=balance()
    if b is None: raise SystemExit("Configured signer lacks the required 0.0003 Arbitrum Sepolia test ETH; no transaction submitted")
    gp=num(PARENT,"eth_gasPrice")*2
    data="0x"+selector("depositEth()")
    gas=num(PARENT,"eth_estimateGas",[{"from":acct.address,"to":INBOX,"value":hex(DEPOSIT),"data":data}])*2
    assert gas*gp+DEPOSIT<=b and gas<=2_000_000
    tx={"chainId":421614,"nonce":num(PARENT,"eth_getTransactionCount",[acct.address,"pending"]),"to":INBOX,"value":DEPOSIT,"data":data,"gas":gas,"gasPrice":gp}
    h=sign_and_send(PARENT,acct,tx)
    def confirmed():
        r=rpc(PARENT,"eth_getTransactionReceipt",[h])
        if r is None: return None
        if r["status"]!="0x1": raise SystemExit("Test ETH deposit reverted")
        safe=rpc(PARENT,"eth_getBlockByNumber",["safe",False])
        return r if int(safe["number"],16)>=int(r["blockNumber"],16) else None
    r=wait("Testnet parent deposit safety",confirmed,pause=10)
    put("deposit",{"tx":h,"receipt":r,"sender":acct.address,"valueWei":str(DEPOSIT)})
    # First node starts independently in CurveYield-Chain; its successor is dispatched there.
def running():
    return subprocess.check_output(["docker","inspect","--format","{{.State.Running}}",NODE],text=True).strip()=="true"
def start_node(active):
    DB.mkdir(exist_ok=True); DB.chmod(0o777)
    root=pathlib.Path.cwd()
    args=["docker","run","-d","--name",NODE,"--network","host","--memory","2g","--memory-swap","2g","--cpus","1","--mount",f"type=bind,source={DB},target=/var/lib/curveyield","cy-testnet-observer","--conf.file=/etc/curveyield/nitro.json","--parent-chain.connection.url="+LOCAL_PARENT,"--http.addr=127.0.0.1","--persistent.chain=/var/lib/curveyield/chain","--persistent.global-config=/var/lib/curveyield/global"]
    if active:
        cert=T/"nitro-client"
        mounts=["--mount",f"type=bind,source={root}/node/sequencer-v2.json,target=/etc/curveyield/sequencer.json,readonly","--mount",f"type=bind,source={cert}/nitro-client-cert.pem,target=/run/secrets/nitro-client-cert.pem,readonly","--mount",f"type=bind,source={cert}/nitro-client-key.pem,target=/run/secrets/nitro-client-key.pem,readonly"]
        pos=args.index("cy-testnet-observer")
        args[pos:pos]=mounts
        args[args.index("--conf.file=/etc/curveyield/nitro.json")]="--conf.file=/etc/curveyield/nitro.json,/etc/curveyield/sequencer.json"
        args+=["--node.batch-poster.enable=true","--execution.sequencer.max-block-speed=1s"]
    shell(*args)
def node_identity():
    if not running(): raise SystemExit("Nitro node exited")
    chaincheck(CHILD,7733)
    g=rpc(CHILD,"eth_getBlockByNumber",["0x0",False])
    if g["hash"].lower()!=GENESIS or g["stateRoot"].lower()!=ROOT: raise SystemExit("Unexpected child genesis")
    return g
def batch_for(block):
    data="0x"+selector("findBatchContainingBlock(uint64)")+format(block,"064x")
    return num(CHILD,"eth_call",[{"to":"0x00000000000000000000000000000000000000C8","data":data},"latest"])
def batch_count():
    return num(LOCAL_PARENT,"eth_call",[{"to":SEQUENCER_INBOX,"data":"0x"+selector("batchCount()")},"latest"])
def block_ref(number):
    b=rpc(CHILD,"eth_getBlockByNumber",[hex(number),False])
    if not b: return None
    return {"number":number,**{f:b[f] for f in FIELDS}}
def file_digest(path):
    with path.open("rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()
def snapshot_config():
    return {p:file_digest(pathlib.Path(p)) for p in ("node/Dockerfile","node/observer-v2.json")}
def published_head(minimum=1):
    node_identity()
    latest=num(CHILD,"eth_blockNumber")
    if latest<minimum: return None
    count=batch_count()
    def posted(n):
        try: return batch_for(n)<count
        except RpcError as e:
            # NodeInterface deliberately reverts for blocks without a published batch.
            # Do not mistake transport errors or unrelated RPC failures for that condition.
            if e.method=="eth_call" and e.code in (-32000,3) and "revert" in e.message.lower():
                return False
            raise
    if not posted(minimum): return None
    lo,hi=minimum,latest
    while lo<hi:
        mid=(lo+hi+1)//2
        if posted(mid): lo=mid
        else: hi=mid-1
    ref=block_ref(lo)
    if ref is None: return None
    return {"block":ref,"batch":batch_for(lo),"observedLatest":latest,"parentBatchCount":count}
def snapshot_head():
    node_identity()
    if rpc(CHILD,"eth_syncing") is not False: return None
    return published_head()
def clean_stop():
    shell("docker","stop","--signal","SIGINT","--time","-1",NODE)
    status=json.loads(subprocess.check_output(["docker","inspect","--format","{{json .State}}",NODE],text=True))
    if status["Running"] or status["OOMKilled"] or status["ExitCode"]!=0:
        raise SystemExit("Nitro did not shut down cleanly; refusing to snapshot")
    shell("docker","rm",NODE)
def discover_databases():
    # Nitro opens the databases under stack.InstanceDir(), not a fixed name.
    root=DB/"chain"
    matches=subprocess.check_output(["sudo","find",str(root),"-type","d","(","-name","l2chaindata","-o","-name","arbitrumdata","-o","-name","wasm","-o","-name","classic-msg",")","-prune","-print"],text=True).splitlines()
    groups={}
    for name in matches:
        path=pathlib.Path(name)
        rel=path.relative_to(root)
        if path.name not in DB_DIRS or ".." in rel.parts: raise SystemExit("Unexpected database path")
        groups.setdefault(path.parent,set()).add(path.name)
    candidates=[(parent,names) for parent,names in groups.items() if {"arbitrumdata","l2chaindata","wasm"}.issubset(names)]
    put("database-layout",{"root":"chain","directories":sorted(str(pathlib.Path(x).relative_to(root)) for x in matches)})
    if len(candidates)!=1: raise SystemExit("Expected one Nitro execution/consensus database instance; observed "+str(len(candidates)))
    parent,names=candidates[0]
    for name in ("arbitrumdata","l2chaindata","wasm"):
        shell("sudo","test","-f",str(parent/name/"CURRENT"))
    rel=parent.relative_to(root)
    stat=subprocess.check_output(["sudo","stat","-c","%u %g %a",str(parent)],text=True).split()
    return {"instance":str(rel),"dirs":sorted(names),"uid":int(stat[0]),"gid":int(stat[1]),"mode":stat[2]}
def inspect_archive(path, layout):
    instance=pathlib.PurePosixPath(layout["instance"])
    if instance.is_absolute() or ".." in instance.parts:
        raise SystemExit("Invalid snapshot instance path")
    if not set(layout["dirs"]).issubset(DB_DIRS) or not {"arbitrumdata","l2chaindata","wasm"}.issubset(layout["dirs"]):
        raise SystemExit("Invalid snapshot database roots")
    allowed={instance/name for name in layout["dirs"]}
    roots=set()
    with tarfile.open(path,"r:gz") as archive:
        for entry in archive:
            parts=pathlib.PurePosixPath(entry.name)
            if parts.is_absolute() or ".." in parts.parts or not (entry.isfile() or entry.isdir()):
                raise SystemExit("Unexpected snapshot member")
            found=[root for root in allowed if parts==root or root in parts.parents]
            if len(found)!=1: raise SystemExit("Unexpected snapshot member: "+entry.name)
            if parts==found[0] and entry.isdir(): roots.add(parts)
    if roots!=allowed: raise SystemExit("Incomplete Nitro snapshot")
def create_snapshot():
    if STAGE!=1: raise SystemExit("Snapshot source is the first read-only node")
    started=time.monotonic()
    check=wait("Read-only node at published head",snapshot_head)
    # Record the layout while the observer exists, then stop before copying.
    layout=discover_databases()
    logs=subprocess.run(["docker","logs","--tail","200",NODE],capture_output=True,text=True)
    import re
    (E/"snapshot-source.log").write_text(re.sub(r"0x[0-9a-fA-F]{160,}","[long-hex-redacted]",logs.stdout+logs.stderr))
    clean_stop()
    SNAP.mkdir(exist_ok=False)
    root=DB/"chain"
    dirs=[str(pathlib.PurePosixPath(layout["instance"])/name) for name in layout["dirs"]]
    archive=SNAP/"snapshot.tar.gz"
    shell("sudo","tar","--numeric-owner","-czf",str(archive),"-C",str(root),*dirs)
    shell("sudo","chown",f"{os.getuid()}:{os.getgid()}",str(archive))
    inspect_archive(archive,layout)
    manifest={"version":2,"campaign":CAMPAIGN,"run":RUN,"chainId":7733,"parentChainId":421614,"genesis":GENESIS,"genesisRoot":ROOT,"config":snapshot_config(),"layout":layout,"block":check["block"],"batch":check["batch"],"bytes":archive.stat().st_size,"sha256":file_digest(archive),"createdEpoch":time.time(),"captureSeconds":time.monotonic()-started}
    (SNAP/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    put("snapshot-created",manifest)
    start_node(True)
    wait("Incumbent active after consistent snapshot",node_identity)
def restore_snapshot():
    started=time.monotonic()
    artifact_name=f"handoff-{CAMPAIGN}-snapshot-1"
    def download():
        try:
            data=json.loads(gh("api",f"repos/{REPO}/actions/runs/{PREDECESSOR}/artifacts"))
        except subprocess.CalledProcessError: return None
        matches=[a for a in data["artifacts"] if a["name"]==artifact_name and not a["expired"]]
        if not matches: return None
        if len(matches)!=1: raise SystemExit("Ambiguous predecessor snapshot")
        if SNAP.exists(): shutil.rmtree(SNAP)
        SNAP.mkdir()
        gh("run","download",PREDECESSOR,"--name",artifact_name,"--dir",str(SNAP),"--repo",REPO)
        return True
    wait("Predecessor immutable snapshot artifact",download,pause=10)
    manifest=json.loads((SNAP/"manifest.json").read_text())
    archive=SNAP/"snapshot.tar.gz"
    assert manifest["version"]==2 and manifest["run"]==PREDECESSOR and manifest["campaign"]==CAMPAIGN
    assert manifest["chainId"]==7733 and manifest["parentChainId"]==421614 and manifest["genesis"]==GENESIS and manifest["genesisRoot"]==ROOT
    assert manifest["config"]==snapshot_config()
    assert archive.stat().st_size==manifest["bytes"] and file_digest(archive)==manifest["sha256"]
    layout=manifest["layout"]
    inspect_archive(archive,layout)
    DB.mkdir(exist_ok=True); DB.chmod(0o777)
    root=DB/"chain"
    root.mkdir(exist_ok=False); root.chmod(0o777)
    dest=root/pathlib.PurePosixPath(layout["instance"])
    dest.mkdir(parents=True,exist_ok=True)
    shell("sudo","chown",f'{layout["uid"]}:{layout["gid"]}',str(dest))
    shell("sudo","chmod",layout["mode"],str(dest))
    shell("sudo","tar","--numeric-owner","--same-owner","-xzf",str(archive),"-C",str(root))
    put("snapshot-restored",{"source":manifest,"restoreSeconds":time.monotonic()-started,"restoredEpoch":time.time()})
def verify_restored_snapshot():
    data=get("snapshot-restored")
    source=data["source"]
    b=block_ref(source["block"]["number"])
    if b is None: return None
    if b!=source["block"] or batch_for(b["number"])!=source["batch"]:
        raise SystemExit("Restored database checkpoint differs from predecessor snapshot")
    return True
def init_node():
    global SENDER
    chaincheck(LOCAL_PARENT,421614)
    if STAGE==1:
        dep=wait("Driver deposit evidence",lambda:artifact("deposit"),pause=10)[1]
        if SENDER: assert dep["sender"].lower()==SENDER.lower()
        SENDER=to_checksum_address(dep["sender"])
        (E/"sender.txt").write_text(SENDER+"\n")
        actual=rpc(LOCAL_PARENT,"eth_getTransactionReceipt",[dep["tx"]])
        assert actual["status"]=="0x1" and actual["to"].lower()==INBOX and actual["from"].lower()==SENDER.lower()
        parent_tx=rpc(LOCAL_PARENT,"eth_getTransactionByHash",[dep["tx"]])
        assert int(parent_tx["value"],16)==DEPOSIT
    if STAGE==2: restore_snapshot()
    start_node(False)
    wait("Correct live Nitro genesis",node_identity)
    if STAGE==2: wait("Restored snapshot matches source checkpoint",verify_restored_snapshot)
def ready():
    node_identity()
    if rpc(CHILD,"eth_syncing") is not False: return None
    bal=num(CHILD,"eth_getBalance",[SENDER,"latest"])
    if bal<=0: return None
    nonce=num(CHILD,"eth_getTransactionCount",[SENDER,"pending"])
    gas=num(CHILD,"eth_estimateGas",[{"from":SENDER,"to":SENDER,"value":"0x1"}])
    gp=num(CHILD,"eth_gasPrice")*2
    if bal<=gas*2*gp+1: raise SystemExit("Insufficient test-only child funds")
    head=num(CHILD,"eth_blockNumber")
    return {"run":RUN,"stage":STAGE,"sender":SENDER,"balanceWei":str(bal),"nonce":nonce,"gas":gas*2,"gasPrice":str(gp),"head":head,"parentBatchCount":batch_count(),"parentStartBlock":num(LOCAL_PARENT,"eth_blockNumber"),"readyMonotonic":time.monotonic(),"readyEpoch":time.time(),"chainId":7733}
def mark_ready():
    data=wait("Active node and funded child sender",ready)
    data["transportPublicKey"]=transport_public()
    put("ready",data)
def driver_tx(stage):
    rid,r=wait("Node readiness "+str(stage),lambda:artifact("ready-"+str(stage)),pause=10)
    acct=wallet()
    assert r["sender"].lower()==acct.address.lower() and r["chainId"]==7733 and r["stage"]==stage and r["run"]==rid
    tx={"chainId":7733,"nonce":r["nonce"],"to":acct.address,"value":1,"gas":r["gas"],"gasPrice":int(r["gasPrice"])}
    assert tx["gas"]<=500000 and tx["gas"]*tx["gasPrice"]+1<int(r["balanceWei"])
    signed=acct.sign_transaction(tx)
    put("tx-"+str(stage),{"stage":stage,"nodeRun":rid,"sender":acct.address,"nonce":tx["nonce"],"ciphertext":encrypt_tx(bytes(signed.raw_transaction),r["transportPublicKey"]),"hash":"0x"+signed.hash.hex().removeprefix("0x")})
def process():
    r=get("ready"); before=r["readyMonotonic"]; dispatched=False
    def tick():
        nonlocal dispatched
        if STAGE==1 and not dispatched and time.monotonic()-before>=300:
            dispatch(2,RUN,SENDER)
            dispatched=True
            put("dispatch",{"successorStage":2,"elapsedSeconds":time.monotonic()-before,"epoch":time.time()})
    req=wait("Driver signed test transaction",lambda:artifact("tx-"+str(STAGE)),tick,pause=10)[1]
    assert req["nodeRun"]==RUN and req["stage"]==STAGE and req["sender"].lower()==SENDER.lower() and req["nonce"]==r["nonce"]
    if rpc(CHILD,"eth_getTransactionReceipt",[req["hash"]]) is not None: raise SystemExit("Transaction already included before node submission")
    raw=decrypt_tx(req["ciphertext"])
    assert Account.recover_transaction(raw).lower()==SENDER.lower()
    assert "0x"+keccak(bytes.fromhex(raw[2:])).hex()==req["hash"].lower()
    h=rpc(CHILD,"eth_sendRawTransaction",[raw])
    assert h.lower()==req["hash"].lower()
    def included():
        node_identity()
        x=rpc(CHILD,"eth_getTransactionReceipt",[h])
        if x is not None and x["status"]!="0x1": raise SystemExit("Live test transaction reverted")
        return x
    receipt=wait("Live test transaction receipt",included,tick)
    block=int(receipt["blockNumber"],16)
    def published():
        node_identity()
        n=batch_for(block)
        if batch_count()<=n: return None
        return n
    batch=wait("Canonical parent batch containing test transaction",published,tick)
    ref=block_ref(block)
    def publication():
        topic="0x"+format(batch,"064x")
        end=num(LOCAL_PARENT,"eth_blockNumber")
        for lo in range(r["parentStartBlock"],end+1,1000):
            logs=rpc(LOCAL_PARENT,"eth_getLogs",[{"address":SEQUENCER_INBOX,"fromBlock":hex(lo),"toBlock":hex(min(lo+999,end)),"topics":[None,topic]}])
            for log in logs:
                tx=rpc(LOCAL_PARENT,"eth_getTransactionReceipt",[log["transactionHash"]])
                if tx and tx["status"]=="0x1" and tx["from"].lower()==POSTER and tx["to"].lower()==SEQUENCER_INBOX:
                    return {"transactionHash":tx["transactionHash"],"blockNumber":int(tx["blockNumber"],16),"batchIndex":batch}
    pub=wait("Parent batch posting receipt",publication,tick)
    if STAGE==1:
        while not dispatched: tick(); time.sleep(1)
    put("checkpoint",{"run":RUN,"stage":STAGE,"sender":SENDER,"nonce":req["nonce"],"receipt":receipt,"block":ref,"parentPublication":pub,"activeSeconds":time.monotonic()-before,"dispatchEpoch":get("dispatch")["epoch"] if STAGE==1 else None,"epoch":time.time()})
def match(check):
    node_identity()
    b=block_ref(check["block"]["number"])
    if not b: return None
    if b!=check["block"]: raise SystemExit("Canonical state mismatch")
    rr=rpc(CHILD,"eth_getTransactionReceipt",[check["receipt"]["transactionHash"]])
    if not rr: return None
    for f in ("transactionHash","blockHash","status","gasUsed"):
        if rr[f]!=check["receipt"][f]: raise SystemExit("Canonical receipt mismatch")
    if batch_for(b["number"])!=check["parentPublication"]["batchIndex"]: raise SystemExit("Canonical batch mismatch")
    return {"predecessor":check["run"],"block":b,"receipt":rr,"parentPublication":check["parentPublication"],"epoch":time.time(),"run":RUN}
def standby():
    check=wait("Predecessor published checkpoint",lambda:artifact("checkpoint-1",PREDECESSOR))[1]
    put("synced",wait("Independent canonical synchronization",lambda:match(check)))
def stop_a():
    check=get("checkpoint")
    rid,synced=wait("Successor independent synchronization",lambda:artifact("synced-2"),pause=10)
    print("Successor synchronization evidence received from run "+rid,flush=True)
    assert synced["predecessor"]==RUN and synced["block"]==check["block"]
    def final():
        if not match(check): return None
        return published_head(check["block"]["number"])
    final=wait("Incumbent published final head",final)
    final_ref=final["block"]
    put("published-head",final)
    print("Final published head confirmed "+str(final_ref["number"])+"; observed local head "+str(final["observedLatest"]),flush=True)
    shell("docker","stop","--time","30",NODE)
    assert not running()
    put("released",{"run":RUN,"successor":rid,"checkpoint":check,"finalHead":final_ref,"stopped":True,"epoch":time.time(),"elapsedSeconds":time.monotonic()-get("ready")["readyMonotonic"]})
def promote():
    rel=wait("Incumbent released active authority",lambda:artifact("released-1",PREDECESSOR),pause=10)[1]
    print("Incumbent release evidence received",flush=True)
    assert rel["run"]==PREDECESSOR and rel["successor"]==RUN and rel["stopped"]
    def terminated():
        r=json.loads(gh("api",f"repos/{REPO}/actions/runs/{PREDECESSOR}"))
        if r["status"]=="completed":
            if r["conclusion"]!="success": raise SystemExit("Incumbent did not complete its release successfully")
            return True
    wait("Incumbent workflow terminated",terminated)
    def final():
        b=block_ref(rel["finalHead"]["number"])
        if not b: return None
        if b!=rel["finalHead"]: raise SystemExit("Final incumbent state mismatch")
        return match(rel["checkpoint"])
    wait("Final canonical head recovered",final)
    shell("docker","stop","--time","30",NODE); shell("docker","rm",NODE)
    start_node(True)
    wait("Promoted Nitro genesis",node_identity)
    put("promotion",{"predecessor":PREDECESSOR,"run":RUN,"epoch":time.time(),"dispatchToPromotionSeconds":time.time()-rel["checkpoint"]["dispatchEpoch"],"releaseToPromotionSeconds":time.time()-rel["epoch"],"finalHead":rel["finalHead"]})
def driver_verify():
    a=wait("First live checkpoint",lambda:artifact("checkpoint-1"))[1]
    b=wait("Second live checkpoint",lambda:artifact("checkpoint-2"))[1]
    rel=wait("First node release",lambda:artifact("released-1"))[1]
    pro=wait("Second node promotion",lambda:artifact("promotion-2"))[1]
    for stage,check in ((1,a),(2,b)):
        sent=get("tx-"+str(stage))
        assert check["receipt"]["transactionHash"].lower()==sent["hash"].lower() and check["receipt"]["status"]=="0x1"
        chaincheck(PARENT,421614)
        p=rpc(PARENT,"eth_getTransactionReceipt",[check["parentPublication"]["transactionHash"]])
        assert p["status"]=="0x1" and p["from"].lower()==POSTER and p["to"].lower()==SEQUENCER_INBOX
    assert a["run"]!=b["run"] and b["nonce"]==a["nonce"]+1 and b["parentPublication"]["batchIndex"]>a["parentPublication"]["batchIndex"]
    assert rel["stopped"] and pro["predecessor"]==a["run"] and pro["run"]==b["run"] and pro["epoch"]>=rel["epoch"]
    for check in (a,b):
        def completed():
            r=public_json(f"https://api.github.com/repos/{NODE_REPO}/actions/runs/{check['run']}")
            if r is None: return None
            if r["status"]=="completed":
                if r["conclusion"]!="success": raise SystemExit("Node workflow did not complete successfully")
                return True
        wait("Node completion "+check["run"],completed)
    put("handoff-result",{"chainId":7733,"first":a,"second":b,"release":rel,"promotion":pro,"passed":True})
commands={"snapshot":create_snapshot,"wallet":wallet_init,"fund":fund,"init":init_node,"ready":mark_ready,"tx1":lambda:driver_tx(1),"tx2":lambda:driver_tx(2),"process":process,"standby":standby,"release":stop_a,"promote":promote,"verify":driver_verify}
if __name__=="__main__": commands[sys.argv[1]]()

# Restart trigger: activate journal RPC listener priority upgrade.
