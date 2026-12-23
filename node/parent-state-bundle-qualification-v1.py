#!/usr/bin/env python3
"""Bounded proof of finalized parent-state creation and cold-runner restoration."""
import importlib.util, json, os, pathlib, sys, time, urllib.request
from eth_utils import keccak
HERE=pathlib.Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location("parent_bundle",HERE/"parent-state-bundle-v1.py")
b=importlib.util.module_from_spec(spec);spec.loader.exec_module(b)
providers={"tenderly":"https://arbitrum.gateway.tenderly.co","nodies":"https://arb-pokt.nodies.app"}
number=535880623
inbox="0xD5Ad6Ca18c956772BF98D20B46D662D0B410D765".lower()
bridge="0xC1066F2Cd8D340456450224c5D46921b3FbE3CAd".lower()
def selector(sig):return "0x"+keccak(text=sig)[:4].hex()
specs=[(inbox,"batchCount()",None),(bridge,"delayedMessageCount()",None),(inbox,"inboxAccs(uint256)",27),(bridge,"delayedInboxAccs(uint256)",41)]
allowlist={(addr,selector(sig)):10 if idx is None else 74 for addr,sig,idx in specs}
requests=[{"method":"eth_call","params":[{"to":addr,"data":selector(sig)+(format(idx,"064x") if idx is not None else "")},hex(number)]} for addr,sig,idx in specs]
stats={"anchor_calls":0,"state_calls":0}
def rpc(url,method,params):
    time.sleep(.8)
    stats["state_calls" if method=="eth_call" else "anchor_calls"]+=1
    try:
        req=urllib.request.Request(url,data=json.dumps({"jsonrpc":"2.0","id":1,"method":method,"params":params}).encode(),headers={"Content-Type":"application/json","Accept":"application/json","User-Agent":"CurveYield-ParentRPC/1.0"})
        with urllib.request.urlopen(req,timeout=8) as response: data=json.loads(response.read(8*1024*1024))
    except Exception as e:raise SystemExit("Public checkpoint request failed: "+type(e).__name__) from None
    if "error" in data or "result" not in data:raise SystemExit("Public checkpoint RPC rejected method "+method)
    return data["result"]
def observe(name,url,with_state):
    chain=int(rpc(url,"eth_chainId",[]),16)
    finalized=rpc(url,"eth_getBlockByNumber",["finalized",False])
    exact=rpc(url,"eth_getBlockByNumber",[hex(number),False])
    assert chain==42161 and int(exact["number"],16)==number and int(finalized["number"],16)>=number
    obs={"provider":name,"chain":chain,"number":number,"hash":exact["hash"],"finalized_number":int(finalized["number"],16),"results":{}}
    if with_state:
        for request in requests:
            key=b.call_identity(request,number,exact["hash"],allowlist)
            obs["results"][key]=rpc(url,"eth_call",request["params"])
    return obs
def main():
    folder=pathlib.Path("evidence/parent-state");folder.mkdir(parents=True,exist_ok=True)
    if sys.argv[1:]==["produce"]:
        observations=[observe(name,url,True) for name,url in providers.items()]
        anchor=observations[0]["hash"]
        bundle,digest=b.build(number,anchor,os.environ["GITHUB_SHA"],observations,requests,allowlist)
        assert int(bundle["records"][b.call_identity(requests[0],number,anchor,allowlist)]["value"],16)==28
        assert int(bundle["records"][b.call_identity(requests[1],number,anchor,allowlist)]["value"],16)==42
        b.write_atomic(folder/"segment.json",bundle)
        receipt={"status":"PRODUCED","sha256":digest,"records":len(bundle["records"]),"checkpoint":number,**stats}
        (folder/"producer-receipt.json").write_text(json.dumps(receipt,indent=2))
        with open(os.environ["GITHUB_OUTPUT"],"a") as f:f.write("segment_sha="+digest+"\n")
    elif sys.argv[1:]==["restore"]:
        bundle=json.loads((folder/"segment.json").read_text())
        anchors=[observe(name,url,False) for name,url in providers.items()]
        restored=b.restore(bundle,os.environ["EXPECTED_SEGMENT_SHA"],os.environ["GITHUB_SHA"],anchors,allowlist)
        assert all(restored.lookup(req) is not None for req in requests)
        assert restored.lookup({"method":"eth_call","params":[requests[0]["params"][0],"latest"]}) is None
        assert stats["state_calls"]==0
        receipt={"status":"RESTORED","checkpoint":number,"records_reused":len(requests),"sha256":os.environ["EXPECTED_SEGMENT_SHA"],**stats}
        (folder/"successor-receipt.json").write_text(json.dumps(receipt,indent=2))
    else:raise SystemExit("invalid mode")
    print(json.dumps(receipt),flush=True)
if __name__=="__main__":main()
