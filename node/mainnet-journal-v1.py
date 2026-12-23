"""CurveYield 7333 write-ahead journal. No keys, new signatures or parent writes."""
import json, os, pathlib, re, subprocess, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from eth_account import Account
from eth_account._utils.legacy_transactions import Transaction
from eth_account.typed_transactions import TypedTransaction
from eth_utils import keccak
from hexbytes import HexBytes

BRANCH="mainnet-transactions-v1"
CHAIN=7333
ROOT=pathlib.Path("transactions/7333")
# Same public RPC surface; no alternate write route around the journal.
READS=set("""web3_clientVersion net_version net_listening net_peerCount
eth_chainId eth_blockNumber eth_syncing eth_gasPrice eth_maxPriorityFeePerGas
eth_feeHistory eth_getBalance eth_getCode eth_getStorageAt eth_getProof
eth_getTransactionCount eth_getBlockByNumber eth_getBlockByHash
eth_getBlockTransactionCountByNumber eth_getBlockTransactionCountByHash
eth_getTransactionByHash eth_getTransactionByBlockNumberAndIndex
eth_getTransactionByBlockHashAndIndex eth_getTransactionReceipt eth_getBlockReceipts
eth_getLogs eth_call eth_estimateGas eth_createAccessList debug_traceTransaction""".split())

# Reserve independent origin capacity for ordinary reads and signed writes.
HEAVY_READS={"eth_getLogs","eth_getProof","eth_getBlockReceipts","debug_traceTransaction"}

class JournalError(RuntimeError): pass

def git(args,cwd=None,timeout=25):
    p=subprocess.run(["git",*args],cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                     text=True,timeout=timeout)
    if p.returncode: raise JournalError("Journal git "+args[0]+" failed (exit "+str(p.returncode)+")")
    return p.stdout.strip()

def decode_raw(raw):
    if not isinstance(raw,str) or not re.fullmatch(r"0x(?:[0-9a-fA-F]{2})+",raw) or len(raw)>1048576:
        raise ValueError("Invalid signed transaction")
    raw=raw.lower()
    data=HexBytes(raw)
    if data[0]<0x80:
        tx=TypedTransaction.from_bytes(data).as_dict()
        chain=tx["chainId"]
    else:
        tx=Transaction.from_bytes(data).as_dict()
        v=tx["v"]
        chain=(v-35)//2 if v>=35 else None
    if chain not in (None,CHAIN): raise ValueError("Incorrect transaction chain")
    return {"raw":raw,"hash":"0x"+keccak(data).hex(),"sender":Account.recover_transaction(data).lower(),
            "nonce":int(tx["nonce"])}

def err(r,code,message):
    return {"jsonrpc":"2.0","id":r.get("id"),"error":{"code":code,"message":message}}

class Journal:
    def __init__(self, child, temp, read_only=False, canonical_remote=None, canonical_checkout=None, writer_authorized=None):
        self.child=child
        self.read_only=bool(read_only)
        self.writer_authorized=writer_authorized
        self.checkout=pathlib.Path(canonical_checkout).resolve() if canonical_checkout is not None else None
        canonical="https://github.com/curveyield3/CurveYield-Chain.git"
        if canonical_remote is not None and (not self.read_only or canonical_remote!=canonical or self.checkout is not None):
            raise JournalError("Canonical remote is only permitted for read-only standby reconciliation")
        if self.checkout is not None:
            if self.read_only or not callable(self.writer_authorized):
                raise JournalError("Shared journal writer requires native authority check")
            origin=git(["remote","get-url","origin"],self.checkout).removesuffix(".git")
            if origin!=canonical.removesuffix(".git"):
                raise JournalError("Shared journal checkout origin is not canonical")
        self.work=pathlib.Path(temp)/"mainnet-journal"
        self.lock=threading.RLock()
        self.heavy_reads=threading.BoundedSemaphore(2)
        self.admitting=False
        self.pending_update=None
        self.notifier=None
        git(["fetch","--no-tags","--depth=1",canonical_remote or "origin","refs/heads/"+BRANCH],self.checkout)
        git(["worktree","add","--detach",str(self.work),"FETCH_HEAD"],self.checkout)
        self.root=self.work/ROOT
        marker=json.loads((self.root/"journal.json").read_text())
        genesis=self.read("eth_getBlockByNumber",["0x0",False])
        base=marker["baseline"]
        b=self.read("eth_getBlockByNumber",[hex(base["number"]),False])
        if (marker["schema"]!=1 or marker["chainId"]!=CHAIN or
            int(self.read("eth_chainId",[]),16)!=CHAIN or not genesis or
            genesis["hash"]!=marker["genesis"] or not b or b["hash"]!=base["hash"]):
            raise JournalError("Journal chain/genesis/baseline mismatch")
        self.entries=[]
        for p in sorted((self.root/"entries").glob("*.json")):
            v=json.loads(p.read_text())
            seq=len(self.entries)+1
            if p.name!=f"{seq:016d}.json" or v["schema"]!=1 or v["sequence"]!=seq or v["chainId"]!=CHAIN:
                raise JournalError("Journal sequence or chain mismatch")
            if any(v[k]!=x for k,x in decode_raw(v["raw"]).items()) or v["state"] not in ("pending","accepted","rejected"):
                raise JournalError("Invalid signed journal record")
            self.entries.append(v)
        self.head=git(["rev-parse","HEAD"],self.work)
        print(f"Loaded {len(self.entries)} durable transaction intents",flush=True)

    def require_writer_authority(self):
        if self.read_only:
            raise JournalError("Read-only standby cannot write the journal")
        if self.writer_authorized is not None:
            try: authorized=self.writer_authorized() is True
            except Exception: authorized=False
            if not authorized:
                self.admitting=False
                raise JournalError("Native writer authority unavailable")

    def rpc(self, payload):
        requests=payload if isinstance(payload,list) else [payload]
        if any(isinstance(r,dict) and r.get("method")=="eth_sendRawTransaction" for r in requests):
            self.require_writer_authority()
        if self.read_only:
            requests=payload if isinstance(payload,list) else [payload]
            if not all(isinstance(r,dict) and r.get("method") in READS for r in requests):
                raise JournalError("Read-only standby cannot submit transactions")
        q=urllib.request.Request(self.child,data=json.dumps(payload,separators=(",",":")).encode(),
                                 headers={"Content-Type":"application/json"})
        timeout=25
        deadline=getattr(self,"recovery_deadline",None)
        if deadline is not None:
            remaining=deadline-time.monotonic()
            if remaining<=0: raise JournalError("Journal recovery exceeded 68-second deadline")
            timeout=min(timeout,remaining)
        with urllib.request.urlopen(q,timeout=timeout) as r:
            return json.load(r)

    def public_read(self,payload):
        requests=payload if isinstance(payload,list) else [payload]
        if not any(isinstance(r,dict) and r.get("method") in HEAVY_READS for r in requests):
            return self.rpc(payload)
        if not self.heavy_reads.acquire(timeout=5):
            raise JournalError("Heavy RPC capacity busy; retry")
        try:
            return self.rpc(payload)
        finally:
            self.heavy_reads.release()

    def read(self,method,params):
        result=self.rpc({"jsonrpc":"2.0","id":1,"method":method,"params":params})
        if "result" not in result:
            raise JournalError(method+" failed (RPC "+str(result.get("error",{}).get("code"))+")")
        return result["result"]

    def flush(self):
        v=self.pending_update
        if v is None: return
        self.require_writer_authority()
        path=ROOT/"entries"/f'{v["sequence"]:016d}.json'
        dest=self.work/path
        dest.parent.mkdir(parents=True,exist_ok=True)
        dest.write_text(json.dumps(v,sort_keys=True,separators=(",",":"))+"\n")
        git(["add","--",str(path)],self.work)
        if git(["diff","--cached","--name-only"],self.work):
            git(["-c","user.name=CurveYield transaction journal","-c","user.email=actions@users.noreply.github.com",
                 "commit","-m",f'Journal {v["sequence"]} {v["state"]} {v["hash"]}'],self.work)
        commit=git(["rev-parse","HEAD"],self.work)
        for attempt in range(3):
            try:
                self.require_writer_authority()
                git(["push","origin","HEAD:refs/heads/"+BRANCH],self.work)
                break
            except (JournalError,subprocess.TimeoutExpired):
                try:
                    remote=git(["ls-remote","--exit-code","origin","refs/heads/"+BRANCH],self.work).split()[0]
                except (JournalError,subprocess.TimeoutExpired,IndexError):
                    remote=None
                if remote==commit: break
                if remote and remote!=self.head:
                    raise JournalError("Another writer changed the journal branch")
                if attempt==2: raise JournalError("Cannot establish durable journal commit")
                time.sleep(2*(attempt+1))
        self.head=commit
        seq=v["sequence"]
        if seq==len(self.entries)+1: self.entries.append(v)
        elif 1<=seq<=len(self.entries): self.entries[seq-1].update(v)
        else: raise JournalError("Journal sequence changed during commit")
        self.pending_update=None
        if self.notifier is not None:
            try: self.notifier.offer(self.head,len(self.entries))
            except Exception: pass # Notification never changes durable journal outcomes.

    def persist(self,v):
        self.require_writer_authority()
        # No raw write can proceed until the intent/outcome is confirmed in Git.
        # Retain local unresolved commit state so transient GitHub failures can
        # be retried on the next request without requiring a node restart.
        if self.pending_update is not None: self.flush()
        self.pending_update=v
        self.flush()

    def receipt(self,v):
        r=self.read("eth_getTransactionReceipt",[v["hash"]])
        if r is None: return None
        # The existing startup synchronization establishes the local chain.
        # Receipt lookup is against that local node, not historical parent RPC.
        return {k:r.get(k) for k in ("transactionHash","blockNumber","blockHash","transactionIndex","status","contractAddress")}

    def wait_receipt(self,v,seconds=30):
        end=time.monotonic()+seconds
        while True:
            r=self.receipt(v)
            if r: return r
            if time.monotonic()>=end: return None
            time.sleep(1)

    def accept(self,v,r):
        prior=v.get("receipt")
        if prior and r and any(prior[k]!=r[k] for k in ("status","contractAddress")):
            raise JournalError("Replayed execution outcome differs for "+v["hash"])
        if v["state"]!="accepted" or (r and r!=(v.get("lastReceipt") or prior)):
            new={**v,"state":"accepted","receipt":prior or r}
            if prior and r!=prior and r: new["lastReceipt"]=r
            self.persist(new)

    def submit(self,v,request):
        result=self.rpc(request)
        if isinstance(result.get("result"),str) and result["result"].lower()==v["hash"]:
            # Nitro returned the exact signed transaction hash. The durable
            # intent and acceptance are sufficient; no receipt polling on writes.
            self.accept(v,None)
        elif isinstance(result.get("error"),dict):
            r=self.receipt(v)
            if r:
                self.accept(v,r)
                return {"jsonrpc":"2.0","id":request.get("id"),"result":v["hash"]}
            elif self.read("eth_getTransactionByHash",[v["hash"]]):
                self.accept(v,None)
                return {"jsonrpc":"2.0","id":request.get("id"),"result":v["hash"]}
            elif v["state"]=="pending":
                error=result["error"]
                msg=str(error.get("message","")).lower()
                definitive=error.get("code") in (-32601,-32602) or any(x in msg for x in (
                    "nonce too low","nonce too high","insufficient funds","intrinsic gas too low",
                    "invalid sender","invalid chain id","transaction type not supported",
                    "max fee per gas less than block base fee","fee cap less than block base fee",
                    "transaction underpriced","exceeds block gas limit","oversized data"))
                if definitive:
                    self.persist({**v,"state":"rejected","rpcErrorCode":error.get("code")})
                # An uncertain server/transport rejection is not proof that
                # the signed transaction was never accepted. Retain pending.
        else:
            raise JournalError("Unrecognized transaction submission result")
        return result

    def recover_entry(self,v):
        if v["state"]=="rejected": return
        r=self.receipt(v)
        if r:
            self.accept(v,r)
            return
        known=self.read("eth_getTransactionByHash",[v["hash"]])
        if known:
            r=self.wait_receipt(v)
            if not r: raise JournalError("Previously submitted transaction not yet included: "+v["hash"])
            self.accept(v,r)
            return
        nonce=int(self.read("eth_getTransactionCount",[v["sender"],"latest"]),16)
        if nonce>v["nonce"]:
            raise JournalError("Nonce consumed without journal transaction receipt: "+v["hash"])
        # A pending intent has never been acknowledged. Re-submit only the
        # exact signed bytes, never change nonce, fees, data or sender.
        result=self.submit(v,{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":[v["raw"]]})
        if v["state"]=="rejected":
            print("Unacknowledged intent rejected on recovery: "+v["hash"],flush=True)
            return
        if "error" in result and not self.receipt(v):
            raise JournalError("Accepted journal transaction replay rejected: "+v["hash"]+
                               " (RPC "+str(result["error"].get("code"))+")")
        r=self.wait_receipt(v)
        if not r: raise JournalError("Journal transaction not included: "+v["hash"])
        self.accept(v,r)
        print("Recovered signed transaction "+v["hash"],flush=True)

    def recover(self, progress=None, seconds=68, verify_only=False):
        if not verify_only: self.require_writer_authority()
        # The local node already supports JSON-RPC batches. Reconcile receipts
        # for accepted entries in bounded read-only groups; the existing
        # per-entry path is unchanged for missing or non-accepted entries.
        total=len(self.entries)
        self.recovery_deadline=time.monotonic()+seconds
        def check_deadline():
            if time.monotonic()>=self.recovery_deadline:
                raise JournalError("Journal recovery exceeded 68-second deadline")
        try:
            if progress is not None: progress(0,total)
            for offset in range(0,total,16):
                check_deadline()
                group=self.entries[offset:offset+16]
                accepted={i:v for i,v in enumerate(group,1) if v["state"]=="accepted"}
                cached={}
                if accepted:
                    result=self.rpc([{"jsonrpc":"2.0","id":i,"method":"eth_getTransactionReceipt",
                                      "params":[v["hash"]]} for i,v in accepted.items()])
                    if isinstance(result,list):
                        for item in result:
                            if not isinstance(item,dict) or item.get("id") not in accepted or item["id"] in cached:
                                raise JournalError("Invalid receipt batch response")
                            if "result" not in item:
                                raise JournalError("Journal receipt batch failed (RPC "+str(item.get("error",{}).get("code"))+")")
                            raw=item["result"]
                            cached[item["id"]]=None if raw is None else {k:raw.get(k) for k in ("transactionHash","blockNumber","blockHash","transactionIndex","status","contractAddress")}
                        if cached.keys()!=accepted.keys():
                            raise JournalError("Incomplete receipt batch response")
                    elif not isinstance(result,dict) or "error" not in result:
                        raise JournalError("Invalid receipt batch response")
                    # A node that does not support batch requests uses the
                    # original single-entry path within the same deadline.
                for i,v in enumerate(group,1):
                    check_deadline()
                    receipt=cached.get(i)
                    if verify_only:
                        if v["state"]!="rejected":
                            if v["state"]!="accepted":
                                raise JournalError("Snapshot has non-accepted journal intent; publication refused")
                            r=receipt if receipt is not None else self.receipt(v)
                            prior=v.get("receipt")
                            if r is None or str(r.get("transactionHash","")).lower()!=v["hash"].lower() or (prior and any(prior[k]!=r[k] for k in ("status","contractAddress"))):
                                raise JournalError("Snapshot does not reconcile accepted receipt; publication refused")
                    elif receipt is not None: self.accept(v,receipt)
                    else: self.recover_entry(v)
                    if progress is not None: progress(offset+i,total)
                    check_deadline()
            print("Journal recovery complete; accepted transaction receipts reconciled",flush=True)
        finally:
            self.recovery_deadline=None

    def write(self,r):
        try:
            params=r.get("params",[])
            if len(params)!=1: raise ValueError("Expected one signed transaction")
            decoded=decode_raw(params[0])
        except Exception:
            return err(r,-32602,"Invalid signed transaction for CurveYield")
        with self.lock:
            if not self.admitting: return err(r,-32002,"Durable transaction journal unavailable")
            try:
                self.require_writer_authority()
                self.flush()
                # Uncertain intents stay durable and are reconciled on boot.
                # Do not scan or wait for earlier receipts on the normal write path.
                v={"schema":1,"chainId":CHAIN,"sequence":len(self.entries)+1,
                   "state":"pending","run":os.environ["GITHUB_RUN_ID"],**decoded}
                existing=next((x for x in reversed(self.entries) if x["hash"]==v["hash"] and x["state"]!="rejected"),None)
                if existing:
                    return self.submit(existing,r)
                self.persist(v)
                return self.submit(v,r)
            except Exception as e:
                # Never emit raw signed bytes, credentials, or an invented hash.
                print("Journal submission incomplete: "+type(e).__name__,flush=True)
                return err(r,-32002,"Journal submission incomplete; check transaction receipt")

    def ha_status(self):
        # Served only on the existing authenticated origin. No secrets,
        # journal contents, signer information or peer endpoints.
        try: chosen=callable(self.writer_authorized) and self.writer_authorized() is True
        except Exception: chosen=False
        return {"chainId":CHAIN,"chosen":chosen,"journalReady":bool(self.admitting and chosen)}

    def start(self):
        self.require_writer_authority()
        journal=self
        try:
            from mainnet_journal_notify import configured_notifier
            self.notifier=configured_notifier()
            if self.notifier is not None:
                self.notifier.offer(self.head,len(self.entries))
        except Exception as exc:
            print("Journal notifications unavailable: "+type(exc).__name__,flush=True)
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def setup(self):
                super().setup()
                self.connection.settimeout(35)
            def do_GET(self):
                if self.path!="/ha-health":
                    self.send_error(404)
                    return
                payload=json.dumps(journal.ha_status(),separators=(",",":")).encode()
                self.send_response(200)
                self.send_header("Content-Type","application/json")
                self.send_header("Cache-Control","no-store")
                self.send_header("Content-Length",str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            def do_POST(self):
                try:
                    n=int(self.headers.get("Content-Length","0"))
                    if not 0<n<=1048576: raise ValueError()
                    payload=json.loads(self.rfile.read(n))
                    batch=isinstance(payload,list)
                    requests=payload if batch else [payload]
                    if not requests: raise ValueError()
                    def one(r):
                        if not isinstance(r,dict) or r.get("jsonrpc")!="2.0":
                            return err({},-32600,"Invalid Request")
                        if r.get("method")=="eth_sendRawTransaction":
                            return journal.write(r)
                        if r.get("method") in READS: return journal.public_read(r)
                        return err(r,-32601,"Method not found")
                    if all(isinstance(r,dict) and r.get("method") in READS for r in requests):
                        answer=journal.public_read(payload)
                    else:
                        answers=[one(r) for r in requests]
                        answer=answers if batch else answers[0]
                    raw=json.dumps(answer,separators=(",",":")).encode()
                    self.send_response(200)
                    self.send_header("Content-Type","application/json")
                    self.send_header("Content-Length",str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except (BrokenPipeError,ConnectionResetError): pass
                except Exception:
                    self.send_error(503,"RPC unavailable")
        class Server(ThreadingHTTPServer):
            request_queue_size=128
            daemon_threads=False
            block_on_close=True
        server=Server(("127.0.0.1",8449),Handler)
        self.admitting=True
        thread=threading.Thread(target=server.serve_forever,daemon=True)
        thread.start()
        def stop():
            with self.lock: self.admitting=False
            server.shutdown()
            server.server_close()
            thread.join()
            if self.notifier is not None: self.notifier.close()
        return stop
