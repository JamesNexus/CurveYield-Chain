"""Collect only a newly required finalized parent anchor; no historical scanning.
Acceptance and index append are separate, after an independent cold restore.
"""
import importlib.util,json,os,pathlib,sys
ROOT=pathlib.Path(__file__).resolve().parent
def module(name,path):
    spec=importlib.util.spec_from_file_location(name,ROOT/path)
    m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m
q=module("parent_qualification","parent-state-bundle-qualification-v1.py")
idx=module("parent_index","parent-state-index-v1.py")
INDEX_SHA="4323f3bf12bc61fef35c842fb402e853d2d48c09a1162d8067ce8411dfcf0470"
INDEX_PATH=ROOT/"parent-state"/"index"/("000001-"+INDEX_SHA+".json")
def plan(index,index_sha,requested):
    entries=idx.verify(index,index_sha)
    if type(requested) is not int or requested<0:raise ValueError("invalid requested checkpoint")
    if any(x["number"]==requested for x in entries):return False
    if requested<=entries[-1]["number"]:raise ValueError("backfill requires a separate reviewed index")
    return True
def request(addr,sig,number,index=None):
    return {"method":"eth_call","params":[{"to":addr,"data":q.selector(sig)+(format(index,"064x") if index is not None else "")},hex(number)]}
def collect(number,index,index_sha):
    if not plan(index,index_sha,number):return None
    anchors=[]
    for name,url in q.providers.items():
        chain=int(q.rpc(url,"eth_chainId",[]),16)
        finalized=q.rpc(url,"eth_getBlockByNumber",["finalized",False])
        # Fail before state reads if the required block isn't finalized.
        if chain!=42161 or int(finalized["number"],16)<number:raise ValueError("checkpoint not finalized")
        exact=q.rpc(url,"eth_getBlockByNumber",[hex(number),False])
        if int(exact["number"],16)!=number:raise ValueError("checkpoint number mismatch")
        anchors.append({"provider":name,"chain":chain,"number":number,"hash":exact["hash"],"finalized_number":int(finalized["number"],16),"results":{}})
    anchor=anchors[0]["hash"]
    # Both providers must agree on the canonical block before any state calls.
    q.b.matched_observations(anchors,number,anchor)
    requests=[request(q.inbox,"batchCount()",number),request(q.bridge,"delayedMessageCount()",number)]
    def fetch(req):
        key=q.b.call_identity(req,number,anchor,q.allowlist)
        values=[]
        for o in anchors:
            value=q.rpc(q.providers[o["provider"]],"eth_call",req["params"])
            if not q.b.hex32(value):raise ValueError("invalid ABI word")
            o["results"][key]=value;values.append(value.lower())
        if len(set(values))!=1:raise ValueError("provider disagreement")
        return int(values[0],16)
    counts=[fetch(req) for req in requests]
    if any(c<=0 for c in counts):raise ValueError("invalid inbox counts")
    for addr,sig,count in ((q.inbox,"inboxAccs(uint256)",counts[0]),(q.bridge,"delayedInboxAccs(uint256)",counts[1])):
        req=request(addr,sig,number,count-1);requests.append(req);fetch(req)
    data,digest=q.b.build(number,anchor,os.environ["GITHUB_SHA"],anchors,requests,q.allowlist)
    return data,digest
def main():
    # Explicit required anchor supplied by the calling workflow, never a
    # speculative range scan. Already indexed anchors need zero calls.
    number=int(os.environ["PARENT_REQUIRED_FINALIZED_BLOCK"])
    index=json.loads(INDEX_PATH.read_text())
    result=collect(number,index,INDEX_SHA)
    if result is None:
        print(json.dumps({"status":"ALREADY_INDEXED","state_calls":0,"anchor_calls":0}));return
    data,digest=result
    out=pathlib.Path("evidence/parent-state-incremental");out.mkdir(parents=True,exist_ok=True)
    q.b.write_atomic(out/"segment.json",data)
    # CANDIDATE ONLY: separate successor verification and accepted receipt
    # are required before any index update or native use.
    receipt={"status":"INCREMENTAL_CANDIDATE","number":number,"segment_sha":digest,"records":len(data["records"]),"previous_index_sha":INDEX_SHA,**q.stats}
    (out/"receipt.json").write_text(json.dumps(receipt,indent=2))
    print(json.dumps(receipt),flush=True)
if __name__=="__main__":main()
