#!/usr/bin/env python3
"""Read-only Arbitrum One historical base fee samples. No signer or write RPC."""
import concurrent.futures, csv, datetime, importlib.util, json, math, os, pathlib, statistics, time
from collections import Counter

HERE=pathlib.Path(__file__).resolve().parent
THRESHOLD=20_000_000
DAYS=90
PER_DAY=96
OUT=pathlib.Path("evidence");OUT.mkdir(exist_ok=True)
def load():
    spec=importlib.util.spec_from_file_location("parent_router",HERE/"mainnet-parent-rpc-v1.py")
    m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m.Router()
def as_int(v):return int(v,16) if isinstance(v,str) and v.startswith("0x") else int(v)
def iso(t):return datetime.datetime.fromtimestamp(t,datetime.timezone.utc).isoformat()
def summary(rows,start,end,expected,refinements,errors):
    ordered=sorted(rows,key=lambda r:r["timestamp"])
    if not ordered:return {"status":"NO_DATA","errors":errors}
    above=[r for r in ordered if r["baseFeeWei"]>THRESHOLD]
    segments=[];active=[]
    for r in ordered:
        if r["baseFeeWei"]>THRESHOLD:active.append(r)
        elif active:segments.append(active);active=[]
    if active:segments.append(active)
    times=[r["timestamp"] for r in ordered]
    # Midpoint weighting accounts for irregular blocks/time sampling. Only covered intervals contribute.
    weight_above=0;covered=0;intervals=[]
    for i,r in enumerate(ordered):
        left=start if i==0 else (times[i-1]+times[i])/2
        right=end if i==len(ordered)-1 else (times[i]+times[i+1])/2
        width=max(0,right-left)
        # Exclude uncovered stretches if RPC failures leave large sampling gaps.
        if width>3600:continue
        covered+=width
        if r["baseFeeWei"]>THRESHOLD:weight_above+=width
    for seq in segments:
        first,last=seq[0],seq[-1];a=ordered.index(first);b=ordered.index(last)
        low=last["timestamp"]-first["timestamp"]
        hi=(times[b+1] if b+1<len(times) else end)-(times[a-1] if a else start)
        intervals.append({"startObserved":iso(first["timestamp"]),"endObserved":iso(last["timestamp"]),
                          "samples":len(seq),"durationLowerSeconds":low,"durationUpperSeconds":hi,
                          "approxSeconds":(low+hi)/2,"peakWei":max(x["baseFeeWei"] for x in seq)})
    ds=[i["approxSeconds"] for i in intervals]
    return {"status":"COMPLETE" if len(rows)-refinements>=expected*.99 else "PARTIAL",
            "method":"uniform block-height samples over preceding 90 days, midpoint-weighted actual timestamps; 15-minute target grid and finer boundary probes; short excursions may be missed",
            "thresholdWei":THRESHOLD,"thresholdGwei":0.02,"start":iso(start),"end":iso(end),
            "expectedCoarseSamples":expected,"actualCoarseSamples":len(rows)-refinements,
            "refinedSamples":refinements,"totalUniqueSamples":len(rows),"failedReads":errors,
            "aboveSampleCount":len(above),"aboveSamplePercent":len(above)/len(rows)*100,
            "timeWeightedAbovePercent":100*weight_above/covered if covered else None,
            "coveredSecondsEstimated":covered,"estimatedAboveSeconds":weight_above,"peakWei":max(r["baseFeeWei"] for r in ordered),
            "minimumWei":min(r["baseFeeWei"] for r in ordered),"observedEpisodes":len(intervals),
            "episodeApproxMedianSeconds":statistics.median(ds) if ds else None,
            "episodeApproxLongestSeconds":max(ds) if ds else None,
            "episodes":intervals}
def main():
    forbidden=("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY","MAINNET_TUNNEL_TOKEN")
    assert all(not os.environ.get(k) for k in forbidden)
    r=load();errors=Counter();samples={}
    def batch(blocks):
        calls=[{"jsonrpc":"2.0","id":i+1,"method":"eth_getBlockByNumber","params":[hex(b) if isinstance(b,int) else b,False]} for i,b in enumerate(blocks)]
        tasks=r.submit(calls);out=[]
        for q,t in zip(calls,tasks):
            try:
                result=t.future.result(timeout=30)
                b=result.get("result")
                if not isinstance(b,dict) or not b.get("baseFeePerGas"):
                    errors["rpc_"+str((result.get("error") or {}).get("code","missing_header"))]+=1;out.append(None);continue
                row={"block":as_int(b["number"]),"timestamp":as_int(b["timestamp"]),"baseFeeWei":as_int(b["baseFeePerGas"])}
                assert q["params"][0]=="latest" or row["block"]==as_int(q["params"][0])
                out.append(row)
            except (concurrent.futures.TimeoutError,ValueError,KeyError,AssertionError,TypeError):
                errors["invalid_or_timeout"]+=1;out.append(None)
        return out
    def one(n):
        b=batch([n])[0]
        if b is None:raise RuntimeError("header unavailable; abort bounded sampling")
        return b
    end_row=one("latest");end=end_row["timestamp"];start=end-DAYS*86400
    lo,hi=max(0,end_row["block"]-DAYS*86400*12),end_row["block"]
    while lo<hi:
        mid=(lo+hi)//2
        if one(mid)["timestamp"]<start:lo=mid+1
        else:hi=mid
    print("Sampling block range",lo,end_row["block"],"time range",iso(start),iso(end),flush=True)
    count=DAYS*PER_DAY+1
    blocks=sorted(set(lo+(end_row["block"]-lo)*i//(count-1) for i in range(count)))
    def persist():
        with (OUT/"basefee-samples.csv").open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=["block","timestamp","baseFeeWei"]);w.writeheader();w.writerows(sorted(samples.values(),key=lambda x:x["timestamp"]))
        (OUT/"basefee-progress.json").write_text(json.dumps({"samples":len(samples),"expected":len(blocks),"errors":dict(errors)},indent=2)+"\n")
    for i in range(0,len(blocks),64):
        for b in batch(blocks[i:i+64]):
            if b:samples[b["block"]]=b
        if i%512==0:print("coarse samples",len(samples),"/",len(blocks),"errors",sum(errors.values()),flush=True);persist()
    persist();coarse=sorted(samples.values(),key=lambda x:x["block"])
    boundaries=[]
    for a,b in zip(coarse,coarse[1:]):
        if (a["baseFeeWei"]>THRESHOLD)!=(b["baseFeeWei"]>THRESHOLD):
            steps=min(15,max(2,math.ceil((b["timestamp"]-a["timestamp"])/60)))
            boundaries.extend(a["block"]+(b["block"]-a["block"])*k//steps for k in range(1,steps))
    candidates=sorted(set(boundaries)-samples.keys())
    # Cap refinement to 1,500 additional reads; sample equally across all transitions if necessary.
    if len(candidates)>1500:candidates=[candidates[(len(candidates)-1)*i//1499] for i in range(1500)]
    orig=len(samples)
    for i in range(0,len(candidates),64):
        for b in batch(candidates[i:i+64]):
            if b:samples[b["block"]]=b
        if i%256==0:persist()
    persist();result=summary(list(samples.values()),start,end,len(blocks),len(samples)-orig,dict(errors))
    result["coarseSampleCompleteness"]=orig/len(blocks)
    result["coarseAboveCount"]=sum(x["baseFeeWei"]>THRESHOLD for x in coarse)
    result["coarseAbovePercent"]=100*result["coarseAboveCount"]/orig if orig else None
    result["transitionRefinementRequested"]=len(candidates)
    result["coarseGridTargetSeconds"]=900
    (OUT/"basefee-summary.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps({k:v for k,v in result.items() if k!="episodes"},indent=2),flush=True)
if __name__=="__main__":main()
