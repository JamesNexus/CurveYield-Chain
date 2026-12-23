#!/usr/bin/env python3
"""Mainnet parent JSON-RPC router; replaces the eRPC process at the same address.

Provider policies:
https://drpc.org/docs/howitworks/ratelimiting
https://drpc.org/docs/pricing/compute-units
https://drpc.org/docs/arbitrum-api
https://docs.blockpi.io/pricing/pricing-and-rate-limit
https://docs.blockpi.io/pricing/request-unit-ru
https://docs.blockpi.io/pricing/request-unit-ru/evm-ru-table
https://docs.blockpi.io/basic-tutorials/best-practices
https://docs.blockpi.io/build/api-reference/arbitrum
"""
import concurrent.futures as cf
import hashlib, itertools, json, os, re, threading, time, urllib.request, urllib.error
from email.utils import parsedate_to_datetime
from collections import deque, OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from eth_account._utils.legacy_transactions import Transaction
from eth_account.typed_transactions import TypedTransaction
from hexbytes import HexBytes

# Published BlockPI fixed-price methods; additional native methods verified through the Hub.
# Archive-mode costs are represented in tenths of an RU: base * 13.
BLOCKPI = {
    "eth_chainId":5,"eth_syncing":5,"net_version":5,"eth_blockNumber":10,
    "eth_getBalance":15,"eth_getCode":15,"eth_getStorageAt":15,
    "eth_getTransactionCount":15,"eth_gasPrice":15,"web3_clientVersion":15,
    "web3_sha3":15,"eth_getTransactionReceipt":15,
    "eth_getBlockTransactionCountByNumber":15,"eth_getBlockTransactionCountByHash":15,
    "eth_getBlockByNumber":20,"eth_getBlockByHash":20,"eth_call":20,
    "eth_estimateGas":20,"eth_getTransactionByBlockHashAndIndex":30,
    "eth_getTransactionByBlockNumberAndIndex":30,"eth_getTransactionByHash":35,
    "eth_getLogs":50,"eth_sendRawTransaction":200,"eth_getBlockReceipts":150,
}
# Native BlockPI methods verified on Arbitrum; published unlisted-method pricing
# is 5 RU per 250 bytes, multiplied by 1.3 in archive mode.
BLOCKPI_SIZE = {"eth_getProof","eth_feeHistory","eth_maxPriorityFeePerGas",
                "eth_createAccessList","eth_config"}
DRPC = set(BLOCKPI) | {
    "eth_accounts","eth_getProof","eth_getBlockReceipts","eth_feeHistory",
    "eth_maxPriorityFeePerGas","eth_createAccessList","eth_protocolVersion",
    "net_listening","net_peerCount","eth_getUncleByBlockHashAndIndex",
    "eth_getUncleByBlockNumberAndIndex","eth_getUncleCountByBlockHash",
    "eth_getUncleCountByBlockNumber","eth_coinbase","eth_mining","eth_hashrate",
}
WRITE = "eth_sendRawTransaction"
ROUTE = "/parent/evm/42161"
# At most two upstream HTTP requests per second per endpoint across the
# two overlapping workflow slots: each slot owns one request per second.
# Batches also obey the existing per-item call and compute-unit limits.
# BlockPI: 15 items and 300 RU/s total; dRPC: 18 items and 360 CU/s total.
HTTP_RATE_PER_SLOT=1.0
BATCH_WINDOW=0.05
CACHE_MAX_ENTRIES=256
CACHE_MAX_RESULT_BYTES=65536
# Exact block-hash results are immutable; retain through the 315-minute node slot.
IMMUTABLE_HASH_TTL=315*60
SLOT = int(os.environ.get("STAGE","1"))
SERIAL = itertools.count(1)

def reply(request, code, message):
    return {"jsonrpc":"2.0","id":request.get("id"),"error":{"code":code,"message":message}}

# Absolute batch priority fee ceiling, in wei. Applies to the existing
# SequencerInbox destination and does not cap the independently priced base fee.
BATCH_INBOX=bytes.fromhex("d5ad6ca18c956772bf98d20b46d662d0b410d765")
BATCH_TIP_MAX_WEI=100000
# Arbitrum One native fee floor getter (ArbGasInfo). No transaction data
# is included in these read-only queries.
ARB_GAS_INFO="0x000000000000000000000000000000000000006c"
def read_batch_fee_snapshot(router):
    query={"jsonrpc":"2.0","id":1}
    header=router.one(query,"eth_getBlockByNumber",["latest",False]).get("result")
    if not isinstance(header,dict):raise ValueError("parent header unavailable")
    block=header.get("number");base=header.get("baseFeePerGas")
    if not isinstance(block,str) or not re.fullmatch(r"0x[0-9a-fA-F]+",block):
        raise ValueError("parent block unavailable")
    if not isinstance(base,str) or not re.fullmatch(r"0x[0-9a-fA-F]+",base):
        raise ValueError("parent base fee unavailable")
    floor=router.one(query,"eth_call",[{"to":ARB_GAS_INFO,"data":"0xf918379a"},block]).get("result")
    if not isinstance(floor,str) or not re.fullmatch(r"0x[0-9a-fA-F]{64}",floor) or int(floor,16)<=0:
        raise ValueError("parent minimum unavailable")
    return int(floor,16),int(base,16)

def reject_excess_batch_tip(request,read_fee=None):
    if request.get("method")!=WRITE:
        return None
    try:
        params=request.get("params",[])
        if len(params)!=1 or not isinstance(params[0],str) or not re.fullmatch(r"0x(?:[0-9a-fA-F]{2})+",params[0]):
            raise ValueError("invalid parent transaction envelope")
        data=HexBytes(params[0])
        typed=data[0]<0x80
        decoded=TypedTransaction.from_bytes(data).as_dict() if typed else Transaction.from_bytes(data).as_dict()
        destination=bytes(decoded.get("to") or b"")
        if destination!=BATCH_INBOX:
            return None
        # Do not accept legacy fee envelopes for this destination because
        # their separate priority fee is not explicitly bounded.
        if not typed or "maxPriorityFeePerGas" not in decoded or int(decoded["maxPriorityFeePerGas"])>BATCH_TIP_MAX_WEI:
            return reply(request,-32602,"Batch priority fee exceeds configured 100000 wei maximum")
        if read_fee is not None:
            try:
                floor,base=read_fee()
                cap=floor*105//100
                fee=int(decoded["maxFeePerGas"])
                if type(floor) is not int or type(base) is not int or floor<=0 or base<0:
                    raise ValueError("fee policy unavailable")
            except Exception:
                return reply(request,-32002,"Batch deferred: verified parent fee data unavailable")
            if base>cap or fee>cap or fee<base:
                return reply(request,-32002,"Batch deferred: dynamic parent fee ceiling")
        return None
    except Exception:
        # Never include signed bytes, calldata, or a traceback in a log or response.
        return reply(request,-32602,"Invalid parent transaction envelope for fee policy")

def tip_policy_selftest():
    import rlp
    # Synthetic envelopes only; no private/operational signing material or network access.
    def envelope(tip,to=BATCH_INBOX,maxfee=1000000000):
        fields=[42161,0,tip,maxfee,200000,to,0,b"",[],0,1,1]
        return {"id":1,"method":WRITE,"params":["0x02"+rlp.encode(fields).hex()]}
    assert reject_excess_batch_tip(envelope(0)) is None
    assert reject_excess_batch_tip(envelope(100000)) is None
    assert reject_excess_batch_tip(envelope(100001)) is not None
    assert reject_excess_batch_tip(envelope(50000000)) is not None
    assert reject_excess_batch_tip(envelope(50000000,b"\x11"*20)) is None
    legacy=[0,1000000000,200000,BATCH_INBOX,0,b"",27,1,1]
    assert reject_excess_batch_tip({"method":WRITE,"params":["0x"+rlp.encode(legacy).hex()]}) is not None
    assert reject_excess_batch_tip({"method":WRITE,"params":["0x1234"]}) is not None
    assert reject_excess_batch_tip({"method":"eth_blockNumber","params":[]}) is None
    floor=lambda:(20_000_000,20_500_000)
    assert reject_excess_batch_tip(envelope(100000,maxfee=21_000_000),floor) is None
    assert reject_excess_batch_tip(envelope(100000,maxfee=21_000_001),floor) is not None
    assert reject_excess_batch_tip(envelope(0,maxfee=20_499_999),floor) is not None
    assert reject_excess_batch_tip(envelope(0,maxfee=21_000_000),lambda:(20_000_000,21_000_001)) is not None
    assert reject_excess_batch_tip(envelope(0,maxfee=31_500_000),lambda:(30_000_000,31_500_000)) is None
    assert reject_excess_batch_tip(envelope(0,maxfee=20_000_000),lambda:(0,20_000_000)) is not None
    assert reject_excess_batch_tip(envelope(0,to=bytes([17])*20,maxfee=50_000_000),lambda:(_ for _ in ()).throw(ValueError())) is None
    print("15 batch fee policy cases passed; no network calls or production signatures.")

def rate_error(response):
    err=response.get("error") or {}
    msg=str(err.get("message","")).lower()
    return err.get("code") in (429,"429") or any(x in msg for x in (
        "rate limit","rate-limit","ratelimit","too many requests","requests per second",
        "request rate exceeded","ru per second","cu per second","rups limit","rps limit"))

def quota_error(response):
    err=response.get("error") or {}
    msg=str(err.get("message","")).lower()
    return any(x in msg for x in ("monthly free request limit","monthly request quota","monthly quota","monthly limit","quota exhausted","quota exceeded","credits exhausted","insufficient credits","request units exhausted"))

def archive_error(response):
    err=response.get("error") or {}
    msg=str(err.get("message","")).lower()
    return any(x in msg for x in ("archive","historical state","missing trie node","missing historical data","historical data"))

def historical_call(request):
    params=request.get("params") or []
    return (request.get("method")=="eth_call" and len(params)>=2
            and isinstance(params[1],str) and bool(re.fullmatch(r"0x[0-9a-fA-F]+",params[1])))

def read_capability(request):
    method=request.get("method")
    params=request.get("params") or []
    if method=="eth_call":
        return method+(":historical" if historical_call(request) or (len(params)>1 and isinstance(params[1],dict)) else ":head")
    if method=="eth_getLogs":
        f=params[0] if params and isinstance(params[0],dict) else {}
        a,b=f.get("fromBlock"),f.get("toBlock")
        return method+(":hash" if "blockHash" in f else ":single" if a==b and a is not None else ":range")
    return method

def qualified_public_read(name,request):
    # Exact capability receipts justify these limits. Do not spend a request
    # on a provider already shown to reject this category. Ordinary head/basic
    # reads stay eligible and all per-provider throttling stays in force.
    cap=read_capability(request)
    if cap=="eth_call:historical":
        return name in ("tenderly-archive","nodies-archive","alchemy-public","thirdweb-public")
    if cap=="eth_getLogs:hash":
        return name in ("tenderly-archive","nodies-archive","alchemy-public","drpc-public","1rpc")
    if cap=="eth_getLogs:range":
        params=request.get("params") or []
        f=params[0] if params and isinstance(params[0],dict) else {}
        a,b=f.get("fromBlock"),f.get("toBlock")
        if name=="tenderly-archive":return True
        # Independent read-only capability recheck: official Arbitrum RPC
        # returned actual logs for both known sparse parent filters, including
        # a 50,000-block range. Keep the same filter and range restrictions.
        if name=="official":
            addresses=f.get("address")
            if isinstance(addresses,str):addresses=[addresses]
            allowed={"0xd5ad6ca18c956772bf98d20b46d662d0b410d765","0xc1066f2cd8d340456450224c5d46921b3fbe3cad"}
            if not isinstance(addresses,list) or len(addresses)!=1 or not isinstance(addresses[0],str) or addresses[0].lower() not in allowed:return False
            if not all(isinstance(x,str) and re.fullmatch(r"0x[0-9a-fA-F]+",x) for x in (a,b)):return False
            return 1<=int(b,16)-int(a,16)+1<=50000
        if name=="thirdweb-public" and isinstance(a,str) and isinstance(b,str) and a.startswith("0x") and b.startswith("0x"):
            try:return 1<=int(b,16)-int(a,16)+1<=128
            except ValueError:return False
        return False
    return True

def gated_read_candidates(ordered,task,now,allow_private=False):
    # Every capable public provider needs two consecutive genuine failures
    # before a private read may be considered. A busy provider is not a failure.
    cap=read_capability(task.request)
    qualified=[]
    for p in ordered:
        cost=p.price(task.request)
        if not p.disabled and cost is not None and cost<=p.units:
            qualified.append((p,cost))
    public=[(p,cost) for p,cost in qualified if p.kind=="public"]
    in_time=[(p,cost) for p,cost in public if max(p.cool,p.next_send)<task.until-1
             and task.public_attempts.get(p.name,0)<2]
    if in_time:
        return archive_candidates(in_time,task.request,task.until)
    all_failed=bool(public) and all(max(p.public_failures.get(cap,0),p.public_unavailable)>=2 for p,_ in public)
    if allow_private and all_failed:
        return [(p,cost) for p,cost in qualified if p.kind!="public" and p.name not in task.tried]
    return []

def record_public_outcome(p,task,response,failed):
    if p.kind!="public":return
    cap=read_capability(task.request)
    if failed:
        p.public_failures[cap]=min(2,p.public_failures.get(cap,0)+1)
        task.public_attempts[p.name]=task.public_attempts.get(p.name,0)+1
    else:
        p.public_failures[cap]=0
        p.public_unavailable=0

def archive_candidates(eligible,request,deadline):
    # Public reads first. A healthy public endpoint that is briefly busy
    # remains preferred; never spend private quota just because a public
    # request is already in flight. Exhausted/disabled/per-request failed
    # endpoints were removed by the scheduler before this function.
    public=[(p,cost) for p,cost in eligible
            if p.kind=="public" and max(p.cool,p.next_send)<deadline-1]
    pool=public or eligible
    if request.get("method")=="eth_getLogs":
        params=request.get("params") or []
        f=params[0] if params and isinstance(params[0],dict) else {}
        a,b=f.get("fromBlock"),f.get("toBlock")
        if isinstance(a,str) and isinstance(b,str) and a.startswith("0x") and b.startswith("0x"):
            try: broad=int(b,16)>int(a,16)
            except ValueError: broad=False
            if broad:
                # Only Tenderly proved filtered 128, 1024 and 5000 block
                # queries. Prefer it; other eligible public providers remain
                # fallbacks subject to their own limits.
                return sorted(pool,key=lambda pair:pair[0].name!="tenderly-archive")
    if not historical_call(request):return pool
    # Stable ordering retains rotation between qualified archive providers.
    # Other public endpoints remain fallbacks for a particular block.
    return sorted(pool,key=lambda pair:not (
        pair[0].name in ("tenderly-archive","nodies-archive","alchemy-public","thirdweb-public")
        or pair[0].kind=="blockpi"))

def semantic_revert_key(method,response):
    # An actual contract revert is not a provider availability problem.
    # Still rotate after the first response; only independent corroboration
    # establishes a terminal semantic result on these read-only methods.
    if method not in ("eth_call","eth_estimateGas","eth_createAccessList"):return None
    err=(response or {}).get("error") or {}
    message=str(err.get("message","")).lower().strip()
    if err.get("code") not in (3,"3") and "execution reverted" not in message:return None
    data=err.get("data")
    return ("revert",json.dumps(data,sort_keys=True,separators=(",",":")) if data is not None else message)

def paid_plan_read_error(method,response):
    # A provider billing restriction is not a contract execution result.
    err=(response or {}).get("error") or {}
    return (method=="eth_call" and err.get("code") in (-16401,"-16401")
            and "paid plans only" in str(err.get("message","")).lower())

def unsupported_eth_call(response):
    # Provider -32000 capability response observed during live rollout.
    # A contract revert (including its data) is not a provider capability fault.
    err=(response or {}).get("error") or {}
    msg=str(err.get("message","")).strip().lower()
    return (err.get("code") in (-32000,"-32000") and not err.get("data")
            and re.fullmatch(r"(?:the )?method eth_call (?:is )?not supported[.!]?",msg) is not None)

def retryable(response):
    err=response.get("error") or {}
    msg=str(err.get("message","")).lower()
    return rate_error(response) or unsupported_eth_call(response) or err.get("code") in (-32601,-32602,-32603,-32002) or any(x in msg for x in (
        "method not supported","method not available","method disabled","methoddisabled",
        "archive","historical state","missing trie node","missing historical data",
        "block range","blockrange","logsargvlimit","response size","response too large",
        "timeout","timed out","service unavailable","upstream unavailable"))

def size_multiplier(method, size):
    # BlockPI bills a further base-price increment per additional traffic
    # interval. Reserve one extra interval on potentially large results, then
    # account for the observed response size (which cannot be known in advance).
    threshold=200000 if method=="eth_getLogs" else 1000000
    return max(1,(size+threshold-1)//threshold)

class Endpoint:
    def __init__(self,name,url,kind,primary=True,read_only=False):
        self.name,self.url,self.kind,self.primary=name,url,kind,primary
        self.read_only=read_only
        self.calls,self.units,self.batch=(
            (8 if SLOT==1 else 7,1500,750) if kind=="blockpi" else
            (9,180,2) if kind=="drpc" else (2,2,1))
        # A native receipt request costs 195 RU in archive mode. Give
        # opposite slots 200/100 RU on the two private keys, retaining
        # the combined 300 RU/s limit on each endpoint during overlap.
        if kind=="blockpi" and name in ("blockpi-1","blockpi-2"):
            self.units=2000 if name==f"blockpi-{SLOT}" else 1000
        self.used=deque()
        self.rate_events=deque()
        self.cool=0
        self.disabled=False
        self.verified=False
        self.busy=False
        self.unsupported=set()
        self.unsupported_capabilities=set()
        self.public_failures={}
        self.public_unavailable=0
        self.method_counts={}
        self.method_error_counts={}
        self.reported=set()
        self.send_rate=HTTP_RATE_PER_SLOT
        self.rate_limit_events=0
        self.next_send=0.0
        self.total_http=0
        self.failures=0
        self.total_calls=0
        self.total_units=0
        self.total_errors=0
        self.disabled_reason=None

    def report(self,method,detail):
        # Only provider aliases, RPC method names and sanitized status codes.
        key=(method,detail)
        if key not in self.reported:
            self.reported.add(key)
            print(self.name,method,detail,flush=True)

    def price(self,r):
        m=r["method"]
        if self.read_only and m==WRITE:return None
        if m in self.unsupported or (self.kind=="public" and (read_capability(r) in self.unsupported_capabilities or not qualified_public_read(self.name,r))): return None
        if self.name=="nodies-archive" and m=="eth_getLogs":
            params=r.get("params") or []
            f=params[0] if params and isinstance(params[0],dict) else {}
            a,b=f.get("fromBlock"),f.get("toBlock")
            if "blockHash" not in f and a!=b:
                # Single-block forms verified. Range requests >=128 blocks
                # explicitly rejected; don't fan out into hundreds of calls.
                return None
        if self.kind=="drpc":
            # The Arbitrum dRPC reference documents the block-number form.
            if m=="eth_getBlockReceipts" and r.get("params") and len(str(r["params"][0]))==66:
                return None
            return 20 if m in DRPC else None
        if self.kind!="blockpi": return 1
        if m in BLOCKPI_SIZE:
            # Variable response size is unknown before transmission.
            # Reserve the whole slot budget and settle actual bytes below.
            return self.units
        if m not in BLOCKPI: return None
        if m=="eth_getLogs":
            p=(r.get("params") or [{}])[0]
            if not isinstance(p,dict) or "blockHash" in p: return None
            a,b=p.get("fromBlock","latest"),p.get("toBlock","latest")
            if isinstance(a,str) and isinstance(b,str) and a.startswith("0x") and b.startswith("0x"):
                if int(b,16)-int(a,16)+1 > (5000 if p.get("address") else 1024): return None
        base=13*BLOCKPI[m]
        large=m in ("eth_getLogs","eth_getBlockByNumber","eth_getBlockByHash",
                    "eth_getTransactionReceipt","eth_call")
        return base*(2 if large else 1)

    def remaining(self,now):
        while self.used and now-self.used[0][0]>=1: self.used.popleft()
        # A batch cannot evade either the item budget or learned throttling.
        effective=max(1,int(self.calls*self.send_rate/HTTP_RATE_PER_SLOT))
        return effective-sum(x[1] for x in self.used),self.units-sum(x[2] for x in self.used)

    def reserve_send(self,now):
        # Called only under the scheduler lock, for every envelope (including
        # chain identity probes and retries). One in-flight envelope per RPC.
        self.next_send=now+1.0/self.send_rate
        self.total_http+=1

    def limited(self,now,retry_after):
        while self.rate_events and now-self.rate_events[0]>=1800: self.rate_events.popleft()
        self.rate_events.append(now)
        # Stack every rate-limit response: 1.0, 0.9, 0.81, 0.729, ...
        # One event per upstream envelope, not one per duplicate error item.
        self.rate_limit_events+=1
        self.send_rate*=0.9
        self.next_send=max(self.next_send,now+1.0/self.send_rate)
        # Consecutive 429s in the recent window extend the cooldown instead of
        # immediately sending another request. Retain provider-directed Retry-After.
        backoff=min(480,60*2**min(len(self.rate_events)-1,3))
        self.cool=max(self.cool,now+max(backoff,retry_after))
        print(self.name,"rate-limited; cooling","seconds",round(self.cool-now),
              "http_requests_per_second",round(self.send_rate,6),
              "rate_limit_events",self.rate_limit_events,flush=True)

    def transient_failure(self,now):
        self.failures+=1
        self.cool=max(self.cool,now+min(120,2**min(self.failures,7)))

    def healthy(self):
        # Clear transient transport failures, but never erase learned throttling.
        self.failures=0

    def disable(self,reason):
        self.disabled=True
        self.disabled_reason=reason
        print(self.name,"disabled for workflow:",reason,flush=True)

    def summary(self,now):
        return {"provider":self.name,"verified":self.verified,"disabled":self.disabled_reason,
                "calls":self.total_calls,"estimated_units":self.total_units,
                "unit_scale":10 if self.kind=="blockpi" else 1,
                "errors":self.total_errors,"cooldown_seconds":max(0,round(self.cool-now)),
                "http_requests":self.total_http,
                "rate_limit_events":self.rate_limit_events,
                "configured_http_requests_per_second":HTTP_RATE_PER_SLOT,
                "effective_http_requests_per_second":self.send_rate,
                "configured_calls_per_second":self.calls,
                "effective_calls_per_second":max(1,int(self.calls*self.send_rate/HTTP_RATE_PER_SLOT)),
                "configured_units_per_second":self.units,
                "unsupported_methods":sorted(self.unsupported),
                "unsupported_capabilities":sorted(self.unsupported_capabilities),
                "public_failure_streaks":dict(self.public_failures),
                "public_unavailable_streak":self.public_unavailable,
                "method_counts":dict(self.method_counts),
                "method_error_counts":dict(self.method_error_counts)}

    def exchange(self,requests):
        body=json.dumps(requests if len(requests)>1 else requests[0],separators=(",",":")).encode()
        method=requests[0]["method"]
        req=urllib.request.Request(self.url,data=body,headers={
            "Content-Type":"application/json","Accept":"application/json",
            "User-Agent":"CurveYield-ParentRPC/1.0"})
        retry_after=0
        try:
            with urllib.request.urlopen(req,timeout=2 if self.kind=="drpc" else 8) as res:
                raw=res.read()
        except urllib.error.HTTPError as e:
            self.report(method,"HTTP "+str(e.code))
            header=e.headers.get("Retry-After","0")
            try: retry_after=max(0,float(header))
            except (TypeError,ValueError):
                try: retry_after=max(0,parsedate_to_datetime(header).timestamp()-time.time())
                except (TypeError,ValueError,OverflowError): pass
            if e.code==429:
                return {},True,retry_after
            if e.code in (401,402,403):
                # Credentials or exhausted billing entitlement cannot be repaired by polling.
                code=-32002
                reason="HTTP "+str(e.code)+" provider access unavailable"
                return {r["id"]:reply(r,code,reason) for r in requests},False,0
            if e.code>=500:
                return {},False,retry_after
            try: raw=e.read()
            except OSError: return {},False,0
        except (OSError,ValueError) as e:
            self.report(method,type(e).__name__)
            return {},False,0
        try: out=json.loads(raw)
        except (ValueError,UnicodeError):
            self.report(method,"Non-JSON response")
            return {},False,0
        if isinstance(out,dict) and "error" in out and out.get("id") is None:
            err=out.get("error") or {}
            # Do not confuse rejected batch envelopes with unsupported methods.
            if len(requests)>1 and (err.get("code") in (-32600,-32601,-32602) or "batch" in str(err.get("message","")).lower() and not rate_error(out) and not quota_error(out)):
                return {q["id"]:reply(q,-32002,"Provider batch envelope rejected") for q in requests},False,0
            out=[{**out,"id":r["id"]} for r in requests]
        elif isinstance(out,dict): out=[out]
        if not isinstance(out,list): return {},False,0
        ids={str(r["id"]):r["id"] for r in requests}
        result={ids[str(x.get("id"))]:x for x in out if isinstance(x,dict)
                and str(x.get("id")) in ids and ("result" in x or "error" in x)}
        for r in requests:
            x=result.get(r["id"])
            if x is None: self.report(r["method"],"Missing response ID")
            elif "error" in x:
                code=(x.get("error") or {}).get("code")
                self.report(r["method"],"RPC error "+str(code) if isinstance(code,int) else "RPC error")
            else: self.report(r["method"],"OK")
        return result,any(rate_error(x) or (self.kind=="drpc" and
                          (x.get("error") or {}).get("code") in (15,31)) for x in result.values()),retry_after

def read_cache_policy(request):
    # Never reuse mutable nonce, balance, simulation, pending-state or write
    # responses. Only verified chain identity, brief scalar reads and exact
    # block-hash-addressed results qualify for reuse.
    method=request["method"]
    params=request.get("params") or []
    if not isinstance(params,list): return None,0
    ttl=0
    if method=="eth_chainId" and not params: ttl=3600
    elif method=="eth_blockNumber" and not params: ttl=0.25
    elif method=="eth_gasPrice" and not params: ttl=1
    elif method=="eth_getBlockByHash" and len(params)==2 and isinstance(params[0],str) and re.fullmatch(r"0x[0-9a-fA-F]{64}",params[0]): ttl=IMMUTABLE_HASH_TTL
    elif method=="eth_getBlockReceipts" and len(params)==1 and isinstance(params[0],str) and re.fullmatch(r"0x[0-9a-fA-F]{64}",params[0]): ttl=IMMUTABLE_HASH_TTL
    elif method=="eth_getLogs" and len(params)==1 and isinstance(params[0],dict) and isinstance(params[0].get("blockHash"),str) and re.fullmatch(r"0x[0-9a-fA-F]{64}",params[0]["blockHash"]): ttl=IMMUTABLE_HASH_TTL
    if not ttl:
        # Coalesce concurrent identical fixed-reference read requests without
        # retaining results across time or reorgs. Never cache mutable nonces,
        # balance/fee estimates, latest eth_call, pending or signed writes.
        fixed=lambda v:isinstance(v,str) and bool(re.fullmatch(r"0x[0-9a-fA-F]+",v))
        coalesce_only=(
            (method=="eth_call" and historical_call(request)) or
            (method=="eth_getBlockByNumber" and len(params)==2 and fixed(params[0])) or
            (method in ("eth_getTransactionReceipt","eth_getTransactionByHash") and len(params)==1 and isinstance(params[0],str) and bool(re.fullmatch(r"0x[0-9a-fA-F]{64}",params[0]))) or
            (method=="eth_getLogs" and len(params)==1 and isinstance(params[0],dict) and fixed(params[0].get("fromBlock")) and fixed(params[0].get("toBlock"))))
        if not coalesce_only:return None,0
    return (method,json.dumps(params,sort_keys=True,separators=(",",":"))),ttl

def cacheable_result(request,response):
    value=response.get("result")
    if value is None: return False
    method=request["method"]
    params=request.get("params") or []
    if method=="eth_chainId": return value=="0xa4b1"
    if method in ("eth_blockNumber","eth_gasPrice"):
        return isinstance(value,str) and bool(re.fullmatch(r"0x[0-9a-fA-F]+",value))
    if method=="eth_getBlockByHash":
        return isinstance(value,dict) and str(value.get("hash","")).lower()==params[0].lower()
    if method in ("eth_getBlockReceipts","eth_getLogs"):
        expected=params[0] if method=="eth_getBlockReceipts" else params[0]["blockHash"]
        return isinstance(value,list) and all(isinstance(x,dict) and str(x.get("blockHash","")).lower()==expected.lower() for x in value)
    return False

# A consecutive failure budget belongs to the exact read, not to its JSON-RPC
# ID or selected provider. Do not apply read suppression to signed writes.
REPEAT_FAILURE_LIMIT=15
REPEAT_FAILURE_CODE=-32099
def logical_read_class(request):
    method=request.get("method","")
    params=request.get("params") or []
    if method=="eth_getBlockByNumber" and isinstance(params,list) and params:
        tag=params[0]
        if isinstance(tag,str) and tag in ("latest","safe","finalized","pending","earliest"):
            return method+":"+tag
        if isinstance(tag,str) and re.fullmatch(r"0x[0-9a-fA-F]+",tag):return method+":fixed-number"
    if method=="eth_getLogs" and isinstance(params,list) and params and isinstance(params[0],dict):
        f=params[0]
        if "blockHash" in f:return method+":hash"
        if all(isinstance(f.get(k),str) and re.fullmatch(r"0x[0-9a-fA-F]+",f[k]) for k in ("fromBlock","toBlock")):
            return method+":fixed-range"
        return method+":moving-range"
    if method=="eth_call":return method+(":historical" if historical_call(request) else ":head")
    return method

class ConsecutiveReadBudget:
    def __init__(self):
        self.states={}
        self.limit_hits=0
        self.blocked=0
        self.delayed=0
    @staticmethod
    def key(request):
        if request.get("method")==WRITE:return None
        data=json.dumps([request.get("method"),request.get("params") or []],sort_keys=True,separators=(",",":"))
        return hashlib.sha256(data.encode()).digest()
    def admission(self,key,now):
        if key is None:return "ready"
        n,ready,inflight=self.states.get(key,(0,0.0,False))
        if n>=REPEAT_FAILURE_LIMIT:return "limit"
        if inflight or now<ready:return "wait"
        return "ready"
    def reserve(self,key):
        if key is None:return
        n,ready,_=self.states.get(key,(0,0.0,False))
        self.states[key]=(n,ready,True)
    def complete(self,key,success,now):
        if key is None:return 0
        n,_,_=self.states.get(key,(0,0.0,False))
        if success:
            self.states.pop(key,None)
            return 0
        n=min(n+1,REPEAT_FAILURE_LIMIT)
        self.states[key]=(n,now+n,False)
        if n==REPEAT_FAILURE_LIMIT:self.limit_hits+=1
        return n
    def summary(self):
        return {"repeat_limit_hits":self.limit_hits,"repeat_blocked":self.blocked,
                "repeat_delayed":self.delayed,"repeat_tracked":len(self.states)}

class FinalizedReadCache:
    """Passive, bounded cache. No provider calls are initiated by this class.

    Two verified public providers must independently observe the same finalized
    header and the same exact historical result before it can be reused.
    Conflicting observations disable reuse, never return a guessed result.
    """
    def __init__(self):
        self.height=-1
        self.anchors=OrderedDict()
        self.pending=OrderedDict()
        self.values=OrderedDict()
        self.conflicts=set()
        self.disabled=False
        self.hits=0
        self.qualified=0
        self.conflict_count=0
    @staticmethod
    def number(value):
        return int(value,16) if isinstance(value,str) and re.fullmatch(r"0x[0-9a-fA-F]+",value) else None
    @staticmethod
    def hash_ok(value):
        return isinstance(value,str) and bool(re.fullmatch(r"0x[0-9a-fA-F]{64}",value))
    def observe_anchor(self,request,value,provider):
        if request.get("method")!="eth_getBlockByNumber" or request.get("params")!=["finalized",False]:return
        if not isinstance(value,dict):return
        number=self.number(value.get("number"));block_hash=value.get("hash")
        if number is None or not self.hash_ok(block_hash):return
        h=block_hash.lower();prior=self.anchors.get(number)
        if prior is not None and prior[0]!=h:
            self.disabled=True;self.values.clear();self.pending.clear();self.conflict_count+=1;return
        votes=prior[1] if prior is not None else set()
        votes.add(provider);self.anchors[number]=(h,votes);self.anchors.move_to_end(number)
        if len(votes)>=2:self.height=max(self.height,number)
        while len(self.anchors)>64:self.anchors.popitem(last=False)
    def bounds(self,request):
        if self.disabled or self.height<0:return None
        m=request.get("method");ps=request.get("params")
        if not isinstance(ps,list):return None
        if m=="eth_getBlockByNumber" and len(ps)==2 and type(ps[1]) is bool:
            n=self.number(ps[0]); bounds=(n,n)
        elif m=="eth_getLogs" and len(ps)==1 and isinstance(ps[0],dict) and "blockHash" not in ps[0]:
            bounds=(self.number(ps[0].get("fromBlock")),self.number(ps[0].get("toBlock")))
        else:return None
        a,b=bounds
        return bounds if a is not None and b is not None and 0<=a<=b<=self.height else None
    def valid(self,request,value,bounds):
        m=request["method"];a,b=bounds
        if m=="eth_getBlockByNumber":
            return isinstance(value,dict) and self.number(value.get("number"))==a and self.hash_ok(value.get("hash"))
        if m=="eth_getLogs":
            return isinstance(value,list) and all(isinstance(x,dict) and self.number(x.get("blockNumber")) is not None and a<=self.number(x["blockNumber"])<=b and self.hash_ok(x.get("blockHash")) and x.get("removed",False) is False for x in value)
        return False
    def observe(self,request,value,provider):
        if self.disabled:return
        self.observe_anchor(request,value,provider)
        bounds=self.bounds(request)
        if bounds is None or not self.valid(request,value,bounds):return
        key=ConsecutiveReadBudget.key(request)
        if key in self.conflicts:return
        encoded=json.dumps(value,sort_keys=True,separators=(",",":")).encode()
        if len(encoded)>CACHE_MAX_RESULT_BYTES:return
        digest=hashlib.sha256(encoded).digest();prior=self.pending.get(key)
        if prior is not None and prior[0]!=digest:
            self.conflicts.add(key);self.pending.pop(key,None);self.values.pop(key,None);self.conflict_count+=1
            # A very large conflict set is a provider integrity issue, so
            # fail open to ordinary fresh reads rather than grow without bound.
            if len(self.conflicts)>CACHE_MAX_ENTRIES:self.disabled=True;self.values.clear();self.pending.clear()
            return
        votes=prior[1] if prior is not None else set()
        votes.add(provider);self.pending[key]=(digest,votes);self.pending.move_to_end(key)
        if len(votes)>=2:
            if key not in self.values:self.qualified+=1
            self.values[key]=value;self.values.move_to_end(key)
        while len(self.pending)>CACHE_MAX_ENTRIES:
            dropped,_=self.pending.popitem(last=False);self.values.pop(dropped,None)
        while len(self.values)>CACHE_MAX_ENTRIES:self.values.popitem(last=False)
    def lookup(self,request):
        if self.bounds(request) is None:return False,None
        key=ConsecutiveReadBudget.key(request)
        if key not in self.values:return False,None
        self.hits+=1;self.values.move_to_end(key)
        return True,self.values[key]
    def summary(self):
        return {"finalized_cache_height":self.height,"finalized_cache_hits":self.hits,"finalized_cache_qualified":self.qualified,"finalized_cache_conflicts":self.conflict_count,"finalized_cache_disabled":self.disabled}

class Task:
    def __init__(self,request):
        self.original=request
        self.repeat_key=ConsecutiveReadBudget.key(request)
        self.request={**request,"id":next(SERIAL)}
        self.future=cf.Future()
        self.until=time.monotonic()+22
        self.tried=set()
        self.public_attempts={}
        self.semantic_votes={}
        self.last=None
        self.transient_seen=False
        self.retried_after_cooldown=False
    def finish(self,response):
        if not self.future.done(): self.future.set_result({**response,"id":self.original.get("id")})

def local_parent_checkpoint_candidate():
    """Inspect existing pinned data locally; no network on startup."""
    if os.environ.get("CURVEYIELD_PARENT_STATE_RESTORE")!="1":return None
    import pathlib,importlib.util
    root=pathlib.Path(__file__).resolve().parent
    digest="ea0b145886af947c0b1df08697e31eb5896ed645286e1503d484ea2819a69366"
    segment=root/"parent-state"/"checkpoints"/("42161-535880623-"+digest+".json")
    try:
        if segment.stat().st_size>2*1024*1024:return None
        data=json.loads(segment.read_text())
        spec=importlib.util.spec_from_file_location("parent_checkpoint_eligibility",root/"parent-state-bundle-qualification-v1.py")
        q=importlib.util.module_from_spec(spec);spec.loader.exec_module(q)
        if q.b.sha(data)!=digest or data.get("source_commit")!="40ae7ca0c7cadf20115d2e1251562c7598671756":return None
        return (q,data)
    except (Exception,SystemExit):return None

def load_verified_parent_checkpoint():
    # Explicit candidate opt-in. The accepted source and digest are pinned
    # here, not supplied by an untrusted RPC response or a mutable receipt.
    if os.environ.get("CURVEYIELD_PARENT_STATE_RESTORE")!="1":return None
    import pathlib,importlib.util
    root=pathlib.Path(__file__).resolve().parent
    digest="ea0b145886af947c0b1df08697e31eb5896ed645286e1503d484ea2819a69366"
    source="40ae7ca0c7cadf20115d2e1251562c7598671756"
    segment=root/"parent-state"/"checkpoints"/("42161-535880623-"+digest+".json")
    try:
        if segment.stat().st_size>2*1024*1024:raise ValueError("checkpoint size")
        data=json.loads(segment.read_text())
        spec=importlib.util.spec_from_file_location("parent_checkpoint_qualification",root/"parent-state-bundle-qualification-v1.py")
        q=importlib.util.module_from_spec(spec);spec.loader.exec_module(q)
        # Two independent public header observations; never a paid read.
        # This runs once per process before accepting immutable responses.
        with cf.ThreadPoolExecutor(max_workers=2) as pool:
            anchors=list(pool.map(lambda kv:q.observe(kv[0],kv[1],False),q.providers.items()))
        loaded=q.b.restore(data,digest,source,anchors,q.allowlist)
        print("PARENT_STATE_RESTORE "+json.dumps({"status":"verified","records":len(data["records"]),"anchor_calls":q.stats["anchor_calls"],"state_calls":q.stats["state_calls"]}),flush=True)
        return loaded
    except (Exception,SystemExit) as exc:
        # Optional optimization: a failure is a cache miss, never a bypass
        # of the native parent/inbox/proof safety checks.
        print("PARENT_STATE_RESTORE "+json.dumps({"status":"not_used","reason":type(exc).__name__}),flush=True)
        return None

class Router:
    def __init__(self):
        self.endpoints=[]
        seen=set()
        configured=(
            ("drpc",os.environ.get("DRPC_ARBITRUM"),"drpc",True),
            ("blockpi-1",os.environ.get("BLOCKPI_RPC_ARBITRUM"),"blockpi",True),
            ("blockpi-2",os.environ.get("BLOCKPI_RPC_ARBITRUM2"),"blockpi",True),
            ("official","https://arb1.arbitrum.io/rpc","public",True),
            ("blockpi-existing",os.environ.get("BLOCKPI_ARBITRUM_ONE_RPC"),"blockpi",True),
            ("publicnode","https://arbitrum-one-rpc.publicnode.com","public",False),
        )
        for name,url,kind,primary in configured:
            url=(url or "").strip()
            if not url: continue
            # Provider dashboards expose equivalent HTTPS and WSS URLs.
            # Use HTTPS for the documented JSON-RPC batch transport.
            if url.startswith("wss://"):
                url="https://"+url[6:]
                if kind=="blockpi": url=url.replace("/v1/ws/","/v1/rpc/",1)
            elif "://" not in url and re.fullmatch(r"[A-Za-z0-9_-]+",url):
                if kind=="blockpi": url="https://arbitrum.blockpi.network/v1/rpc/"+url
                elif kind=="drpc": url="https://lb.drpc.live/arbitrum/"+url
            # Count equivalent trailing-slash URLs as one upstream, rather
            # than assigning independent request budgets to duplicate aliases.
            identity=url.rstrip("/")
            if identity in seen: continue
            seen.add(identity)
            self.endpoints.append(Endpoint(name,url,kind,primary))
        # Independently tested public parent read endpoints. Tenderly alone
        # passed the historical inbox state call in the initial probe; Nodies also
        # passed the bounded public archive/read qualification (exact node probe pending).
        # They must never receive signed parent transaction envelopes.
        for name,url in (
            ("tenderly-archive","https://arbitrum.gateway.tenderly.co"),
            ("nodies-archive","https://arb-pokt.nodies.app"),
            ("alchemy-public","https://arb-mainnet.g.alchemy.com/public"),
            ("thirdweb-public","https://42161.rpc.thirdweb.com"),
            ("drpc-public","https://arbitrum.drpc.org"),
            ("1rpc","https://public.1rpc.io/arb"),
            ("blockreq","https://arbitrum-one-rpc.blockreq.com/v1/rpc/public"),
        ):
            if url.rstrip("/") not in seen:
                seen.add(url.rstrip("/"))
                self.endpoints.append(Endpoint(name,url,"public",False,read_only=True))
        self.cursor=0
        self.last_summary=time.monotonic()
        self.pending=[]
        self.repeat_budget=ConsecutiveReadBudget()
        self.logical_method_counts={}
        self.finalized_reads=FinalizedReadCache()
        self.logical_read_classes={}
        self.logical_read_fingerprints=OrderedDict()
        self.logical_duplicate_reads={}
        self.logical_read_evictions=0
        self.cache=OrderedDict()
        self.inflight_reads={}
        self.cache_hits=0
        self.coalesced_reads=0
        self.parent_state_hits=0
        self.log_range_completed=0
        self.log_range_duplicates=0
        self.log_range_fingerprints=set()
        self.log_range_first=None
        self.log_range_high=None
        self.log_range_last=None
        self.log_range_result_count=0
        self.log_broad_coverage={}
        self.parent_state=None
        self.parent_state_candidate=local_parent_checkpoint_candidate()
        self.parent_state_matches=0
        self.parent_state_started=False
        self.cv=threading.Condition()
        self.pool=cf.ThreadPoolExecutor(max_workers=len(self.endpoints))
        print("Parent RPC slot",SLOT,"endpoints",
              ", ".join(f"{p.name}:HTTP<={HTTP_RATE_PER_SLOT}/s,items<={p.calls}/s,batch<={min(p.batch,p.calls)}" for p in self.endpoints),flush=True)
        threading.Thread(target=self.schedule,daemon=True).start()

    def record_log_progress(self,request,result):
        # Only numeric range coverage and duplicate counts, never log data.
        if request.get("method")!="eth_getLogs" or not isinstance(result,list):return
        params=request.get("params") or []
        f=params[0] if params and isinstance(params[0],dict) else {}
        try:
            a,b=int(f.get("fromBlock",""),16),int(f.get("toBlock",""),16)
        except (TypeError,ValueError):return
        if b<a:return
        import hashlib
        fingerprint=hashlib.sha256(json.dumps(f,sort_keys=True,separators=(",",":")).encode()).digest()
        self.log_range_completed+=1
        self.log_range_result_count+=len(result)
        if fingerprint in self.log_range_fingerprints:self.log_range_duplicates+=1
        elif len(self.log_range_fingerprints)<4096:self.log_range_fingerprints.add(fingerprint)
        self.log_range_first=a if self.log_range_first is None else min(a,self.log_range_first)
        self.log_range_high=b if self.log_range_high is None else max(b,self.log_range_high)
        self.log_range_last=[a,b]
        if b>a:
            # Aggregate actual successful coverage separately for each
            # hashed filter; identical or overlapping windows cannot inflate
            # progress. No filter or response payload is persisted.
            base={k:v for k,v in f.items() if k not in ("fromBlock","toBlock")}
            key=hashlib.sha256(json.dumps(base,sort_keys=True,separators=(",",":")).encode()).hexdigest()
            if key in self.log_broad_coverage or len(self.log_broad_coverage)<32:
                metric=self.log_broad_coverage.setdefault(key,{"spans":[],"successful":0,"duplicates":0})
                spans=metric["spans"]
                old_covered=sum(y-x+1 for x,y in spans)
                merged=[]
                for x,y in sorted(spans+[(a,b)]):
                    if merged and x<=merged[-1][1]+1:merged[-1]=(merged[-1][0],max(merged[-1][1],y))
                    else:merged.append((x,y))
                metric["successful"]+=1
                if sum(y-x+1 for x,y in merged)==old_covered:metric["duplicates"]+=1
                if len(merged)<=4096:metric["spans"]=merged

    def qualify_parent_state_when_needed(self,request):
        if self.parent_state_started or self.parent_state_candidate is None or request.get("method")!="eth_call":return
        q,data=self.parent_state_candidate
        key=q.b.call_identity(request,data["number"],data["block_hash"],q.allowlist)
        if key is None or key not in data["records"]:return
        self.parent_state_matches+=1
        # Repeated actual demand, not a speculative startup scan, justifies
        # the optional fresh independent anchor observations.
        if self.parent_state_matches<2:return
        self.parent_state_started=True
        def load():
            verified=load_verified_parent_checkpoint()
            with self.cv:
                self.parent_state=verified
                self.cv.notify_all()
        threading.Thread(target=load,daemon=True).start()

    def submit(self,requests):
        tasks=[Task(r) for r in requests]
        with self.cv:
            for t in tasks:
                method=t.original["method"]
                self.logical_method_counts[method]=self.logical_method_counts.get(method,0)+1
                category=logical_read_class(t.original)
                self.logical_read_classes[category]=self.logical_read_classes.get(category,0)+1
                # Fingerprints remain in memory; only method-level aggregate
                # counts leave the process. A bounded LRU makes duplicate counts
                # a lower bound, not an assertion that all calls are redundant.
                key=t.repeat_key
                if key is not None:
                    if key in self.logical_read_fingerprints:
                        self.logical_duplicate_reads[category]=self.logical_duplicate_reads.get(category,0)+1
                    self.logical_read_fingerprints[key]=None
                    self.logical_read_fingerprints.move_to_end(key)
                    while len(self.logical_read_fingerprints)>4096:
                        self.logical_read_fingerprints.popitem(last=False)
                        self.logical_read_evictions+=1
                found,value=self.finalized_reads.lookup(t.original)
                if found:
                    t.finish({"jsonrpc":"2.0","result":value})
                    continue
                self.qualify_parent_state_when_needed(t.original)
                if self.parent_state is not None and t.original.get('method')=='eth_call':
                    value=self.parent_state.lookup(t.original)
                    if value is not None:
                        self.parent_state_hits+=1
                        t.finish({'jsonrpc':'2.0','result':value})
                        continue
                key,ttl=read_cache_policy(t.original)
                if key is None:
                    self.pending.append(t)
                    continue
                cached=self.cache.get(key)
                if cached and cached[0]>time.monotonic():
                    self.cache.move_to_end(key)
                    self.cache_hits+=1
                    t.finish({"jsonrpc":"2.0","result":cached[1]})
                    continue
                if cached: self.cache.pop(key,None)
                prior=self.inflight_reads.get(key)
                if prior is not None and not prior.future.done():
                    self.coalesced_reads+=1
                    prior.future.add_done_callback(lambda f,t=t:t.finish(f.result()))
                    continue
                self.inflight_reads[key]=t
                t.future.add_done_callback(lambda f,t=t,key=key,ttl=ttl:self.remember_read(t,key,ttl,f))
                self.pending.append(t)
            self.cv.notify()
        return tasks

    def remember_read(self,t,key,ttl,future):
        with self.cv:
            if self.inflight_reads.get(key) is t: self.inflight_reads.pop(key,None)
            response=future.result()
            if ttl>0 and cacheable_result(t.original,response):
                value=response["result"]
                if len(json.dumps(value,separators=(",",":")).encode())<=CACHE_MAX_RESULT_BYTES:
                    self.cache[key]=(time.monotonic()+ttl,value)
                    self.cache.move_to_end(key)
                    while len(self.cache)>CACHE_MAX_ENTRIES: self.cache.popitem(last=False)

    def one(self,request,method=None,params=None):
        r={**request}
        if method is not None: r.update(method=method,params=params)
        return self.submit([r])[0].future.result(timeout=24)

    def block_receipts(self,r):
        # Both block-number and block-hash native receipt calls succeeded
        # on the configured BlockPI archive endpoint. Use native first.
        p=r.get("params",[])
        if len(p)!=1: return reply(r,-32602,"Expected one block identifier")
        ident=p[0]
        if isinstance(ident,dict):
            ident=ident.get("blockHash",ident.get("blockNumber"))
        if not isinstance(ident,str):
            return reply(r,-32602,"Invalid block identifier")
        by_hash=bool(re.fullmatch(r"0x[0-9a-fA-F]{64}",ident))
        if not by_hash and not re.fullmatch(r"0x[0-9a-fA-F]+|latest|earliest|safe|finalized|pending",ident):
            return reply(r,-32602,"Invalid block identifier")
        direct=self.one(r,"eth_getBlockReceipts",[ident])
        if "result" in direct: return direct
        # A transport, quota or rate-limit failure is not a reason to fan out
        # into potentially hundreds of paid receipt requests.
        if (direct.get("error") or {}).get("code") not in (-32601,-32602):
            return direct
        # Preserve the exact primitive fallback for unsupported native methods.
        block=self.one(r,"eth_getBlockByHash" if by_hash else "eth_getBlockByNumber",[ident,False])
        if "error" in block or block.get("result") is None: return block
        b=block["result"]
        hashes=b.get("transactions")
        if not isinstance(hashes,list) or not b.get("hash"):
            return reply(r,-32002,"Parent block lacks transaction hashes")
        if by_hash or not re.fullmatch(r"0x[0-9a-fA-F]+",ident):
            direct=self.one(r,"eth_getBlockReceipts",[b["number"]])
            result=direct.get("result")
            if isinstance(result,list) and len(result)==len(hashes) and all(
                isinstance(x,dict) and x.get("blockHash")==b["hash"] and x.get("transactionHash")==h
                for x,h in zip(result,hashes)):
                return direct
            if "error" in direct and (direct.get("error") or {}).get("code") not in (-32601,-32602):
                return direct
        # Feed the primitive receipt calls through the same scheduler, so
        # BlockPI and dRPC can serve them simultaneously within their budgets.
        tasks=self.submit([{**r,"method":"eth_getTransactionReceipt","params":[h]} for h in hashes])
        results=[]
        for h,t in zip(hashes,tasks):
            item=t.future.result(timeout=24)
            if "error" in item: return item
            v=item.get("result")
            if not isinstance(v,dict) or v.get("transactionHash")!=h or v.get("blockHash")!=b["hash"]:
                return reply(r,-32002,"Receipt unavailable for exact requested block")
            results.append(v)
        return {"jsonrpc":"2.0","id":r.get("id"),"result":results}

    def hash_logs(self,r):
        # A block-hash filter cannot safely be reduced to a block-number
        # query after a reorg. Reconstruct matching logs from exact receipts
        # if the native hash-filter form is unavailable.
        f=r["params"][0]
        if "fromBlock" in f or "toBlock" in f:
            return reply(r,-32602,"blockHash cannot be combined with a block range")
        direct=self.one(r)
        if isinstance(direct.get("result"),list) and all(
            x.get("blockHash")==f["blockHash"] for x in direct["result"]):
            return direct
        if "error" in direct and (direct.get("error") or {}).get("code") not in (-32601,-32602):
            return direct
        receipts=self.block_receipts({**r,"method":"eth_getBlockReceipts","params":[f["blockHash"]]})
        if "error" in receipts: return receipts
        if receipts.get("result") is None:
            return reply(r,-32000,"Unknown block")
        addresses=f.get("address")
        if isinstance(addresses,str): addresses=[addresses]
        addresses={a.lower() for a in addresses} if addresses else None
        topics=f.get("topics",[])
        logs=[]
        for receipt in receipts["result"]:
            for log in receipt["logs"]:
                if addresses is not None and log["address"].lower() not in addresses: continue
                actual=log["topics"]
                if len(actual)<len(topics): continue
                if all(wanted is None or actual[i].lower() in
                       [x.lower() for x in (wanted if isinstance(wanted,list) else [wanted])]
                       for i,wanted in enumerate(topics)):
                    logs.append(log)
        return {"jsonrpc":"2.0","id":r.get("id"),"result":logs}

    def schedule(self):
        with self.cv:
            while True:
                self.cv.wait_for(lambda:bool(self.pending),timeout=60)
                now=time.monotonic()
                if now-self.last_summary>=60:
                    print("RPC_USAGE "+json.dumps([p.summary(now) for p in self.endpoints],separators=(",",":")),flush=True)
                    print("RPC_OPTIMIZATION "+json.dumps({"cache_hits":self.cache_hits,"coalesced_reads":self.coalesced_reads,"parent_state_hits":self.parent_state_hits,"parent_state_matches":self.parent_state_matches,"parent_state_started":self.parent_state_started,"log_range_completed":self.log_range_completed,"log_range_duplicates":self.log_range_duplicates,"log_range_distinct_bounded":len(self.log_range_fingerprints),"log_range_first":self.log_range_first,"log_range_high":self.log_range_high,"log_range_last":self.log_range_last,"log_range_result_count":self.log_range_result_count,"broad_coverage":[{"successful":v["successful"],"duplicates":v["duplicates"],"first":v["spans"][0][0],"high":v["spans"][-1][1],"covered":sum(y-x+1 for x,y in v["spans"]),"spans":len(v["spans"])} for v in self.log_broad_coverage.values() if v["spans"]],"queue":len(self.pending),"logical_method_counts":self.logical_method_counts,"logical_read_classes":self.logical_read_classes,"logical_duplicate_reads":self.logical_duplicate_reads,"logical_read_evictions":self.logical_read_evictions,**self.repeat_budget.summary(),**self.finalized_reads.summary()},separators=(",",":")),flush=True)
                    self.last_summary=now
                if not self.pending: continue
                self.cv.wait(BATCH_WINDOW) # coalesce concurrent Nitro requests
                now=time.monotonic()
                groups={p:[] for p in self.endpoints}
                keep=[]
                # Archive read backlog must not starve signed transaction publication.
                for t in sorted(self.pending,key=lambda t:t.request["method"]!=WRITE):
                    if now>=t.until:
                        t.finish(reply(t.original,-32002,"Parent RPC request deadline exceeded"))
                        continue
                    admission=self.repeat_budget.admission(t.repeat_key,now)
                    if admission=="limit":
                        self.repeat_budget.blocked+=1
                        t.finish(reply(t.original,REPEAT_FAILURE_CODE,"Parent RPC consecutive failure limit reached (15)"))
                        continue
                    if admission=="wait":
                        if not getattr(t,"repeat_delay_recorded",False):
                            self.repeat_budget.delayed+=1
                            t.repeat_delay_recorded=True
                        keep.append(t)
                        continue
                    # An identity request can be answered from any successful
                    # provider probe; do not send it again to the upstream.
                    if t.request["method"]=="eth_chainId" and not t.request.get("params"):
                        if any(p.verified and not p.disabled for p in self.endpoints):
                            t.finish({"jsonrpc":"2.0","result":"0xa4b1"})
                            continue
                        if any(p.busy and not p.verified for p in self.endpoints):
                            keep.append(t)
                            continue
                    ordered=self.endpoints[self.cursor:]+self.endpoints[:self.cursor]
                    eligible=[]
                    if t.request["method"]!=WRITE:
                        # User confirmed private allowances exhausted. Leave disabled
                        # until a durable per-account budget is connected/authorized.
                        eligible=gated_read_candidates(ordered,t,now,allow_private=False)
                        if not eligible:
                            t.finish(reply(t.original,-32002,"Public capability unavailable; private reads suspended"))
                            continue
                    else:
                        for p in ordered:
                            if p.disabled or p.name in t.tried: continue
                            cost=p.price(t.request)
                            if cost is None or cost>p.units: continue
                            eligible.append((p,cost))
                    if not eligible:
                        # Permit one delayed read retry only after alternatives
                        # have failed, without extending the request deadline.
                        if t.request["method"]!=WRITE and t.transient_seen and not t.retried_after_cooldown:
                            recoverable=[p for p in ordered if not p.disabled and p.name in t.tried and p.price(t.request) is not None and p.price(t.request)<=p.units and max(p.cool,p.next_send)<t.until-1]
                            if recoverable:
                                t.retried_after_cooldown=True
                                t.tried.difference_update(p.name for p in recoverable)
                                keep.append(t)
                                continue
                        if t.transient_seen or not any(not p.disabled for p in self.endpoints):
                            t.finish(reply(t.original,-32002,"Parent providers temporarily unavailable or quota exhausted"))
                        else:
                            t.finish(t.last or reply(t.original,-32601,"No available provider for parent RPC method"))
                        continue
                    chosen=None
                    # Alternate reads across all eligible providers, including publicnode.
                    # Keep existing write ordering and exact signed-byte handling.
                    candidates=sorted(eligible,key=lambda pair:not pair[0].primary) if t.request["method"]==WRITE else archive_candidates(eligible,t.request,t.until)
                    for p,cost in candidates:
                        if p.busy or now<max(p.cool,p.next_send): continue
                        calls,units=p.remaining(now)
                        g=groups[p]
                        if not p.verified:
                            if not g:
                                probe={"jsonrpc":"2.0","id":next(SERIAL),"method":"eth_chainId","params":[]}
                                charge=p.price(probe)
                                if calls>=1 and units>=charge:
                                    p.busy=True
                                    use=[now,1,charge]
                                    p.used.append(use)
                                    p.reserve_send(now)
                                    self.pool.submit(self.complete,p,[],use,probe)
                                    if t.request["method"]=="eth_chainId" and not t.request.get("params"):
                                        break
                            continue
                        if (len(g)>=min(p.batch,calls) or sum(c for _,c in g)+cost>units or
                            (g and (t.request["method"]==WRITE or g[0][0].request["method"]==WRITE))):
                            continue
                        chosen=(p,cost)
                        break
                    if chosen is None:
                        keep.append(t)
                        continue
                    p,cost=chosen
                    self.repeat_budget.reserve(t.repeat_key)
                    groups[p].append((t,cost))
                    self.cursor=(self.endpoints.index(p)+1)%len(self.endpoints)
                self.pending=keep
                for p,g in groups.items():
                    if not g: continue
                    p.busy=True
                    use=[now,len(g),sum(c for _,c in g)]
                    p.used.append(use)
                    p.reserve_send(now)
                    self.pool.submit(self.complete,p,g,use,None)
                if self.pending: self.cv.wait(.05)

    @staticmethod
    def report_workflow_retry(t,count):
        # Only report a retry for a tagged workflow request, not a background
        # Nitro request. No payload or endpoint is logged.
        request_id=t.original.get("id")
        if isinstance(request_id,str) and re.fullmatch(r"cyworkflow-[0-9a-f]{32}",request_id) and 0<count<REPEAT_FAILURE_LIMIT:
            print("RPC_WORKFLOW_RETRY "+json.dumps({"id":request_id,"failure_count":count,"epoch":time.time(),"delay_seconds":count},separators=(",",":")),flush=True)

    def complete(self,p,group,use,probe):
        requests=[probe] if probe else [t.request for t,_ in group]
        try: results,limited,retry_after=p.exchange(requests)
        except Exception as e:
            p.report(requests[0]["method"],type(e).__name__)
            results,limited,retry_after={},False,0
        with self.cv:
            now=time.monotonic()
            # Count the whole in-flight batch against the rolling window until
            # completion; charge any additional observed BlockPI traffic.
            use[0]=now
            # Use completion as the conservative pacing reference, so slow
            # threads or responses cannot compress actual upstream send times.
            p.next_send=max(p.next_send,now+1.0/p.send_rate)
            if p.kind=="blockpi" and not probe:
                def billed(t,cost):
                    m=t.request["method"]
                    response_size=len(json.dumps(results.get(t.request["id"],{}),separators=(",",":")).encode())
                    if m in BLOCKPI_SIZE:
                        request_size=len(json.dumps(t.request,separators=(",",":")).encode())
                        return max(cost,65*((request_size+response_size+249)//250))
                    return max(cost,13*BLOCKPI[m]*size_multiplier(m,response_size))
                use[2]=sum(billed(t,cost) for t,cost in group)
            p.total_calls+=use[1]
            for request in requests:
                label=read_capability(request)
                p.method_counts[label]=p.method_counts.get(label,0)+1
            p.total_units+=use[2]
            p.total_errors+=sum(1 for req in requests if "result" not in results.get(req["id"],{}))
            for req in requests:
                result=results.get(req["id"],{})
                if "result" not in result:
                    code=(result.get("error") or {}).get("code")
                    label=read_capability(req)+":"+str(code if type(code) is int else "transport")
                    p.method_error_counts[label]=p.method_error_counts.get(label,0)+1
            quota_exhausted=any(quota_error(r) or (p.kind=="drpc" and (r.get("error") or {}).get("code") in (37,"37")) for r in results.values())
            access_unavailable=any((r.get("error") or {}).get("message") in ("HTTP 401 provider access unavailable","HTTP 402 provider access unavailable","HTTP 403 provider access unavailable") for r in results.values())
            batch_rejected=len(group)>1 and bool(results) and all((q.get("error") or {}).get("message")=="Provider batch envelope rejected" for q in results.values())
            if batch_rejected:
                p.batch=1
                print(p.name,"batch unsupported; using throttled single requests",flush=True)
                self.pending.extend(t for t,_ in group)
                p.busy=False
                self.cv.notify_all()
                return
            if quota_exhausted: p.disable("monthly request quota exhausted")
            elif access_unavailable and p.kind=="public" and (probe or all(t.request["method"]!=WRITE for t,_ in group)):
                # Requalification is demand-driven after a bounded cooldown;
                # no constant polling and no retry against explicit quota exhaustion.
                p.verified=False
                p.cool=max(p.cool,now+120,retry_after+now)
            elif access_unavailable: p.disable("provider access unavailable")
            elif limited: p.limited(now,retry_after)
            elif not results:
                p.transient_failure(now)
                p.cool=max(p.cool,now+retry_after)
            elif any("result" in r for r in results.values()): p.healthy()
            elif all(retryable(r) for r in results.values()): p.transient_failure(now)
            if probe:
                value=results.get(probe["id"],{}).get("result")
                if value=="0xa4b1":
                    p.verified=True
                    if p.kind=="public":p.public_unavailable=0
                    key,ttl=read_cache_policy({"method":"eth_chainId","params":[]})
                    self.cache[key]=(now+ttl,value)
                    print(p.name,"Arbitrum One ready",flush=True)
                elif value is not None:
                    p.disable("wrong chain ID")
                else:
                    if p.kind=="public":p.public_unavailable=min(2,p.public_unavailable+1)
                    if not limited and not p.disabled:p.cool=max(p.cool,now+2)
            for t,_ in group:
                r=results.get(t.request["id"])
                if p.kind=="public" and p.verified and not p.disabled and isinstance(r,dict) and "result" in r and "error" not in r:
                    self.finalized_reads.observe(t.request,r["result"],p.name)
                # Count actual provider outcomes once, including corroborated
                # reverts; an optional call may receive an ordinary RPC error
                # without aborting the node. The caller classifies requiredness.
                failure_count=self.repeat_budget.complete(t.repeat_key,isinstance(r,dict) and "result" in r and "error" not in r,now)
                if failure_count>=REPEAT_FAILURE_LIMIT:
                    print("RPC_REPEAT_LIMIT "+json.dumps({"method":t.request["method"],"consecutive_failures":failure_count,"epoch":time.time()},separators=(",",":")),flush=True)
                    t.finish(reply(t.original,REPEAT_FAILURE_CODE,"Parent RPC consecutive failure limit reached (15)"))
                    continue
                limited_item=r is not None and (rate_error(r) or (p.kind=="drpc" and
                             (r.get("error") or {}).get("code") in (15,31)))
                # dRPC range/result caps and free-tier timeouts are
                # provider-specific, not terminal errors for the caller.
                provider_rejected=(p.kind=="drpc" or (p.name=="drpc-public" and t.request["method"]!=WRITE)) and r is not None and (r.get("error") or {}).get("code") in (35,37,"37",38,40,46,48,51,29,13,1,2)
                if paid_plan_read_error(t.request["method"],r):
                    provider_rejected=True
                    p.report(t.request["method"],"provider paid-plan-only restriction (-16401)")
                # Any individual read error (or malformed read reply) rotates,
                # even when a provider invents a new numeric error code.
                if t.request["method"]!=WRITE and isinstance(r,dict) and ("error" in r or "result" not in r):
                    vote=semantic_revert_key(t.request["method"],r)
                    if vote is not None and not limited_item and not quota_error(r) and not access_unavailable:
                        voters=t.semantic_votes.setdefault(vote,set())
                        voters.add(p.name)
                        if len(voters)>=2:
                            if p.kind=="public":record_public_outcome(p,t,r,False)
                            t.finish(r)
                            continue
                        # A reported semantic result did not prove that the
                        # endpoint is down. Ask a different qualified provider
                        # rather than penalizing it or repeating this vote.
                        t.last=r
                        t.tried.add(p.name)
                        if p.kind=="public":t.public_attempts[p.name]=2
                        self.report_workflow_retry(t,failure_count)
                        self.pending.append(t)
                        continue
                    provider_rejected=True
                if r is not None and not quota_error(r) and not access_unavailable and not limited_item and not provider_rejected and not retryable(r):
                    if p.kind=="public" and t.request["method"]!=WRITE:record_public_outcome(p,t,r,False)
                    if "result" in r:self.record_log_progress(t.request,r["result"])
                    t.finish(r)
                    continue
                if p.kind=="public" and t.request["method"]!=WRITE:record_public_outcome(p,t,r,True)
                t.last=r or reply(t.original,-32002,"Parent upstream unavailable")
                if r is None or (r.get("error") or {}).get("code") not in (-32601,-32602):
                    t.transient_seen=True
                if r is not None and ((r.get("error") or {}).get("code")==-32601 or (t.request["method"]=="eth_call" and unsupported_eth_call(r))) and not archive_error(r):
                    if p.kind=="public" and t.request["method"]!=WRITE:p.unsupported_capabilities.add(read_capability(t.request))
                    else:p.unsupported.add(t.request["method"])
                # A read gets at most one attempt at each provider per request.
                # Preserve the existing same-bytes write retry policy.
                if t.request["method"]!=WRITE or not limited or (r is not None and not limited_item):
                    t.tried.add(p.name)
                self.report_workflow_retry(t,failure_count)
                self.pending.append(t)
            p.busy=False
            self.cv.notify_all()

def sparse_parent_range(r):
    # Opt-in only for the two verified sparse CurveYield parent deployments.
    if os.environ.get("CURVEYIELD_SPARSE_PARENT_RANGE")!="1" or r.get("method")!="eth_getLogs":return False
    params=r.get("params")
    if not isinstance(params,list) or len(params)!=1 or not isinstance(params[0],dict):return False
    f=params[0]
    if "blockHash" in f:return False
    addresses=f.get("address")
    if isinstance(addresses,str):addresses=[addresses]
    if not isinstance(addresses,list) or not addresses or any(not isinstance(a,str) for a in addresses):return False
    allowed={"0xd5ad6ca18c956772bf98d20b46d662d0b410d765","0xc1066f2cd8d340456450224c5d46921b3fbe3cad"}
    # Benchmark covered one address at a time, not an arbitrary multi-address query.
    if len(addresses)!=1 or addresses[0].lower() not in allowed:return False
    a,b=f.get("fromBlock"),f.get("toBlock")
    if not all(isinstance(x,str) and re.fullmatch(r"0x[0-9a-fA-F]+",x) for x in (a,b)):return False
    return 5000<int(b,16)-int(a,16)+1<=50000

def explicit_range_rejection(response):
    if not isinstance(response,dict):return False
    err=response.get("error") or {}
    msg=str(err.get("message","")).lower()
    if rate_error(response) or quota_error(response):return False
    return err.get("code")==-32602 and any(x in msg for x in ("block range","blockrange","blocks","range limit","too many results","more than 3000","query returned"))

def wide_sparse_parent_logs(router,r):
    # Use the already qualified 50k provider path. On an explicit range
    # rejection only, a single bounded fallback reconstructs all subranges.
    # Never return partial or invented empty results.
    deadline=time.monotonic()+24
    task=router.submit([r])[0]
    result=task.future.result(timeout=max(.1,deadline-time.monotonic()))
    if isinstance(result.get("result"),list):return result
    if deadline-time.monotonic()<12 or not explicit_range_rejection(task.last or result):return result
    sub=split_logs(r)
    if len(sub)<=1 or len(sub)>10:return result
    tasks=router.submit(sub)
    responses=[t.future.result(timeout=max(.1,deadline-time.monotonic())) for t in tasks]
    for x in responses:
        if not isinstance(x.get("result"),list):return x
    return {"jsonrpc":"2.0","id":r.get("id"),"result":[log for x in responses for log in x["result"]]}

def split_logs(r):
    if r.get("method")!="eth_getLogs": return [r]
    params=r.get("params") or [{}]
    p=params[0]
    if not isinstance(p,dict) or "blockHash" in p: return [r]
    a,b=p.get("fromBlock"),p.get("toBlock")
    if not (isinstance(a,str) and isinstance(b,str) and a.startswith("0x") and b.startswith("0x")): return [r]
    try: lo,hi=int(a,16),int(b,16)
    except ValueError: return [r]
    step=5000 if p.get("address") else 1024
    return [{**r,"params":[{**p,"fromBlock":hex(n),"toBlock":hex(min(hi,n+step-1))},*params[1:]]}
            for n in range(lo,hi+1,step)] if hi-lo+1>step else [r]

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def do_POST(self):
        if self.path!=ROUTE:
            self.send_error(404); return
        try:
            payload=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            batch=isinstance(payload,list)
            requests=payload if batch else [payload]
            if not requests or not all(isinstance(r,dict) and isinstance(r.get("method"),str) for r in requests):
                raise ValueError("Invalid RPC request")
            router=self.server.router
            def special(r):
                if sparse_parent_range(r):return lambda req:wide_sparse_parent_logs(router,req)
                if r["method"]=="eth_getBlockReceipts": return router.block_receipts
                if r["method"]=="eth_getLogs" and r.get("params") and isinstance(r["params"][0],dict) and "blockHash" in r["params"][0]:
                    return router.hash_logs
                return None
            work=[]
            for r in requests:
                fee_reader=(lambda:read_batch_fee_snapshot(router)) if os.environ.get("CURVEYIELD_DYNAMIC_FEE_CAP")=="1" else None
                rejected=reject_excess_batch_tip(r,read_fee=fee_reader)
                handler=(lambda _r, result=rejected: result) if rejected is not None else special(r)
                work.append((r,handler,None if handler else router.submit(split_logs(r))))
            out=[]
            for request,handler,tasks in work:
                if handler:
                    out.append(handler(request))
                    continue
                result=[t.future.result(timeout=24) for t in tasks]
                if len(result)==1: out.append(result[0])
                else:
                    failure=next((r for r in result if "error" in r),None)
                    out.append(failure if failure else {"jsonrpc":"2.0","id":request.get("id"),
                        "result":[log for r in result for log in r["result"]]})
            body=json.dumps(out if batch else out[0],separators=(",",":")).encode()
        except (ValueError,KeyError,TypeError,cf.TimeoutError):
            body=json.dumps(reply({},-32002,"Parent RPC request failed")).encode()
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers()
        try: self.wfile.write(body)
        except (BrokenPipeError,ConnectionResetError): pass

def paid_plan_read_selftest():
    # Synthetic responses, no network or signing material.
    router=object.__new__(Router)
    router.cv=threading.Condition()
    router.pending=[]
    router.repeat_budget=ConsecutiveReadBudget()
    router.finalized_reads=FinalizedReadCache()
    p=Endpoint("test-public","http://127.0.0.1:1","public")
    task=Task({"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]})
    denied={"error":{"code":-16401,"message":"Method 'eth_call' is available for paid plans only."}}
    p.exchange=lambda requests:({r["id"]:{**denied,"id":r["id"]} for r in requests},False,0)
    for attempt in (1,2):
        router.complete(p,[(task,1)],[time.monotonic(),1,1],None)
        assert not task.future.done() and task in router.pending
        assert p.public_failures["eth_call:head"]==attempt
        assert task.public_attempts[p.name]==attempt
        router.pending.clear()
    reverted=Task({"jsonrpc":"2.0","id":2,"method":"eth_call","params":[]})
    p.exchange=lambda requests:({r["id"]:{"id":r["id"],"error":{"code":3,"message":"execution reverted"}} for r in requests},False,0)
    router.complete(p,[(reverted,1)],[time.monotonic(),1,1],None)
    assert not reverted.future.done() and reverted in router.pending
    assert reverted.public_attempts[p.name]==2
    router.pending.clear()
    peer=Endpoint("test-public-peer","http://127.0.0.1:2","public")
    peer.exchange=lambda requests:({r["id"]:{"id":r["id"],"error":{"code":3,"message":"execution reverted"}} for r in requests},False,0)
    router.complete(peer,[(reverted,1)],[time.monotonic(),1,1],None)
    assert reverted.future.result()["error"]["code"]==3 and not router.pending
    assert not paid_plan_read_error(WRITE,denied)
    assert not paid_plan_read_error("eth_call",{"error":{"code":3,"message":"paid plans only"}})
    assert not paid_plan_read_error("eth_call",{"error":{"code":-16401,"message":"other problem"}})
    absent={"error":{"code":-32000,"message":"The method eth_call is not supported."}}
    rejected=Task({"jsonrpc":"2.0","id":3,"method":"eth_call","params":[]})
    p.exchange=lambda requests:({r["id"]:{**absent,"id":r["id"]} for r in requests},False,0)
    router.complete(p,[(rejected,1)],[time.monotonic(),1,1],None)
    assert not rejected.future.done() and rejected in router.pending
    assert "eth_call:head" in p.unsupported_capabilities
    assert retryable(absent)
    assert not unsupported_eth_call({"error":{"code":-32000,"message":"execution reverted","data":"0x01"}})
    assert not unsupported_eth_call({"error":{"code":-32000,"message":"The method eth_call is not supported.","data":"0x01"}})
    router.pending.clear()
    unknown=Task({"jsonrpc":"2.0","id":4,"method":"eth_getBalance","params":[]})
    p.exchange=lambda requests:({r["id"]:{"id":r["id"],"error":{"code":-38123,"message":"unknown provider fault"}} for r in requests},False,0)
    router.complete(p,[(unknown,1)],[time.monotonic(),1,1],None)
    assert not unknown.future.done() and unknown in router.pending
    router.pending.clear()
    peer.exchange=lambda requests:({r["id"]:{"id":r["id"],"result":"0x2"} for r in requests},False,0)
    router.complete(peer,[(unknown,1)],[time.monotonic(),1,1],None)
    assert unknown.future.result()["result"]=="0x2"
    print("Read provider rotation and corroborated-revert regression cases passed; no network calls.")

if __name__=="__main__":
    import sys
    if sys.argv[1:]==["--self-test-tip"]:
        tip_policy_selftest();paid_plan_read_selftest();sys.exit(0)
    server=ThreadingHTTPServer(("127.0.0.1",4000),Handler)
    server.router=Router()
    server.serve_forever()

# 2026-12-23: operator-approved journal recovery trigger; no runtime configuration change.

# 2026-12-23: operator-approved manual publication of the verified retained block-152 snapshot.

# 2026-12-23: operator-approved replacement of stalled journal recovery using bounded receipt reconciliation.

# 2026-12-23: replace over-budget manual sync with verified published bootstrap; no fee changes.

# Restart with bounded external-health reporting; parent RPC behavior unchanged.

# Bounded publication attempt using accepted snapshot and unchanged parent fee policy.

# Restore ordinary service after bounded publication shutdown failure; no new posting request.

# Owner-approved funded batch publication; observer-only receipt preflight and original fee policy.

