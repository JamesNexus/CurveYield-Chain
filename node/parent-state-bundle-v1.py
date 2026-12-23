"""Read-only, append-only parent checkpoint records for CurveYield.
No signer, live RPC calls, raw transaction data, fee state, or mutable-state replay.
The caller supplies independently authenticated observations and a trusted artifact digest.
"""
import hashlib,json,os,pathlib,re,tempfile
SCHEMA="curveyield-parent-state-v1"
CHAIN=42161
MAX_RECORDS=4096
MAX_BYTES=2*1024*1024
HEX32=re.compile(r"0x[0-9a-fA-F]{64}\Z")
ADDRESS=re.compile(r"0x[0-9a-fA-F]{40}\Z")
SELECTOR=re.compile(r"0x[0-9a-fA-F]{8}\Z")
PROVIDERS={"tenderly","nodies","alchemy","thirdweb"}
def canonical(obj):
    return json.dumps(obj,separators=(",",":"),sort_keys=True,ensure_ascii=True).encode()
def sha(obj):return hashlib.sha256(canonical(obj)).hexdigest()
def hex32(v):return isinstance(v,str) and HEX32.fullmatch(v) is not None
def valid_anchor(n,h):
    return type(n) is int and n>=0 and hex32(h)
def call_identity(request,number,block_hash,allowlist):
    if request.get("method")!="eth_call":return None
    params=request.get("params")
    if not isinstance(params,list) or len(params)!=2:return None
    call,ref=params
    if not isinstance(call,dict) or not {"to"}<=set(call)<= {"to","data","input","from","value"}:return None
    # Geth-style input field and explicit default sender/value are equivalent
    # for this strictly allowlisted set of read-only ABI getters. Other call
    # contexts, gas fields and state overrides remain ineligible.
    if "from" in call and str(call["from"]).lower()!="0x"+"0"*40:return None
    if "value" in call:
        value=call["value"]
        if not (type(value) is int and value==0 or isinstance(value,str) and re.fullmatch(r"0x0+",value)):return None
    if "data" in call and "input" in call and call["data"]!=call["input"]:return None
    to,data=call["to"],call.get("data",call.get("input"))
    if not isinstance(to,str) or not ADDRESS.fullmatch(to) or not isinstance(data,str):return None
    if not re.fullmatch(r"0x[0-9a-fA-F]+",data):return None
    to,data=to.lower(),data.lower()
    length=allowlist.get((to,data[:10]))
    if length not in (10,74) or len(data)!=length:return None
    if isinstance(ref,str):
        if not re.fullmatch(r"0x[0-9a-fA-F]+",ref) or int(ref,16)!=number:return None
    elif isinstance(ref,dict):
        if set(ref)!={"blockHash","requireCanonical"} or ref.get("requireCanonical") is not True or str(ref.get("blockHash")).lower()!=block_hash.lower():return None
    else:return None
    return sha({"chain":CHAIN,"block_hash":block_hash.lower(),"method":"eth_call","to":to,"data":data})
def matched_observations(observations,number,block_hash):
    if not valid_anchor(number,block_hash):raise ValueError("invalid checkpoint")
    good={}
    for o in observations:
        if o.get("provider") not in PROVIDERS:continue
        if (o.get("chain")!=CHAIN or o.get("number")!=number or str(o.get("hash")).lower()!=block_hash.lower() or
            type(o.get("finalized_number")) is not int or o["finalized_number"]<number):continue
        good[o["provider"]]=o
    if len(good)<2:raise ValueError("two independent finalized canonical observations required")
    return good
def build(number,block_hash,source_commit,observations,requests,allowlist):
    if not isinstance(source_commit,str) or not re.fullmatch("[a-f0-9]{40}",source_commit):raise ValueError("invalid source commit")
    block_hash=block_hash.lower()
    good=matched_observations(observations,number,block_hash)
    records={}
    for req in requests:
        key=call_identity(req,number,block_hash,allowlist)
        if key is None:raise ValueError("out-of-scope read")
        grouped={}
        for name,o in good.items():
            value=o.get("results",{}).get(key)
            if hex32(value):grouped.setdefault(value.lower(),[]).append(name)
        winners=[(v,names) for v,names in grouped.items() if len(names)>=2]
        if len(winners)!=1:raise ValueError("independent read results do not agree")
        value,names=winners[0]
        records[key]={"value":value,"providers":sorted(names)}
    if not records or len(records)>MAX_RECORDS:raise ValueError("record count out of bounds")
    data={"schema":SCHEMA,"chain":CHAIN,"number":number,"block_hash":block_hash,"source_commit":source_commit,
          "anchor_providers":sorted(good),"records":records}
    if len(canonical(data))>MAX_BYTES:raise ValueError("bundle exceeds limit")
    return data,sha(data)
def restore(data,expected_sha,expected_source_commit,fresh_anchors,allowlist):
    if not isinstance(data,dict) or set(data)!={"schema","chain","number","block_hash","source_commit","anchor_providers","records"}:raise ValueError("bundle shape")
    if data.get("schema")!=SCHEMA or data.get("chain")!=CHAIN or data.get("source_commit")!=expected_source_commit:raise ValueError("bundle identity")
    if not isinstance(expected_sha,str) or not re.fullmatch("[a-f0-9]{64}",expected_sha) or sha(data)!=expected_sha:raise ValueError("untrusted/mismatched bundle digest")
    if len(canonical(data))>MAX_BYTES:raise ValueError("bundle size")
    matched_observations(fresh_anchors,data["number"],data["block_hash"])
    records=data.get("records")
    if not isinstance(records,dict) or not 0<len(records)<=MAX_RECORDS:raise ValueError("record count")
    if not isinstance(data["anchor_providers"],list) or len(set(data["anchor_providers"])&PROVIDERS)<2:raise ValueError("anchor provenance")
    for key,rec in records.items():
        if not isinstance(key,str) or not re.fullmatch("[a-f0-9]{64}",key) or not isinstance(rec,dict) or set(rec)!={"value","providers"} or not hex32(rec["value"]) or not isinstance(rec["providers"],list) or len(set(rec["providers"])&PROVIDERS)<2:raise ValueError("record validation")
    return RestoredState(data,allowlist)
class RestoredState:
    def __init__(self,data,allowlist):self.data=data;self.allowlist=allowlist
    def lookup(self,request):
        key=call_identity(request,self.data["number"],self.data["block_hash"],self.allowlist)
        record=self.data["records"].get(key)
        return record["value"] if record else None
def write_atomic(path,data):
    path=pathlib.Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    payload=canonical(data)
    if len(payload)>MAX_BYTES:raise ValueError("bundle size")
    # State segments are content addressed; never overwrite differing data.
    if path.exists():
        if path.read_bytes()!=payload:raise ValueError("immutable segment conflict")
        return
    fd,name=tempfile.mkstemp(prefix=".parent-state-",dir=str(path.parent))
    try:
        with os.fdopen(fd,"wb") as f:f.write(payload);f.flush();os.fsync(f.fileno())
        # Atomic create, never clobber an existing segment.
        try:os.link(name,path)
        except FileExistsError:
            if path.read_bytes()!=payload:raise ValueError("immutable segment conflict")
        directory_fd=os.open(str(path.parent),os.O_RDONLY)
        try:os.fsync(directory_fd)
        finally:os.close(directory_fd)
    finally:
        try:os.unlink(name)
        except FileNotFoundError:pass
