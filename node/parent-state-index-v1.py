"""Immutable, source-bound parent-state index; no network or signer access."""
import hashlib,json,re
CHAIN=42161
SCHEMA="curveyield-parent-state-index-v1"
MAX_ENTRIES=4096
def encoding(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()
def digest(x):return hashlib.sha256(encoding(x)).hexdigest()
def hex64(x):return isinstance(x,str) and bool(re.fullmatch(r"[0-9a-f]{64}",x))
def valid_entry(e):
    return isinstance(e,dict) and set(e)=={"number","block_hash","segment_sha","source_commit","receipt_run","records"} and type(e["number"]) is int and e["number"]>=0 and isinstance(e["block_hash"],str) and bool(re.fullmatch(r"0x[0-9a-f]{64}",e["block_hash"])) and hex64(e["segment_sha"]) and isinstance(e["source_commit"],str) and bool(re.fullmatch(r"[0-9a-f]{40}",e["source_commit"])) and type(e["receipt_run"]) is int and e["receipt_run"]>0 and type(e["records"]) is int and 0<e["records"]<=4096
def verify(index,expected_sha):
    if not isinstance(index,dict) or set(index)!={"schema","chain","generation","previous_index_sha","entries"} or index["schema"]!=SCHEMA or index["chain"]!=CHAIN or not hex64(expected_sha) or digest(index)!=expected_sha:raise ValueError("untrusted index")
    entries=index["entries"]
    if not isinstance(entries,list) or not 0<len(entries)<=MAX_ENTRIES or index["generation"]!=len(entries) or not all(valid_entry(e) for e in entries):raise ValueError("index entries")
    if len(entries)==1:
        if index["previous_index_sha"] is not None:raise ValueError("initial index predecessor")
    elif not hex64(index["previous_index_sha"]):raise ValueError("missing previous index")
    if any(a["number"]>=b["number"] for a,b in zip(entries,entries[1:])):raise ValueError("non-increasing anchors")
    if len({e["segment_sha"] for e in entries})!=len(entries):raise ValueError("duplicate segments")
    return entries
def entry_from_accepted_receipt(segment,segment_sha,receipt):
    # The caller must bind receipt to a previously accepted independent
    # qualification workflow. Matching hashes alone are not authenticity.
    if not isinstance(segment,dict) or segment.get("schema")!="curveyield-parent-state-v1" or segment.get("chain")!=CHAIN or digest(segment)!=segment_sha:raise ValueError("segment mismatch")
    if receipt.get("status")!="COLD_RESTORE_VERIFIED" or receipt.get("chain")!=CHAIN or receipt.get("parent_block")!=segment.get("number") or receipt.get("sha256")!=segment_sha or receipt.get("source_commit")!=segment.get("source_commit") or receipt.get("successor",{}).get("repeated_state_calls")!=0 or receipt.get("successor",{}).get("records_reused")!=len(segment["records"]):raise ValueError("receipt does not bind")
    e={"number":segment["number"],"block_hash":segment["block_hash"],"segment_sha":segment_sha,"source_commit":segment["source_commit"],"receipt_run":receipt["workflow_run"],"records":len(segment["records"])}
    if not valid_entry(e):raise ValueError("invalid segment descriptor")
    return e
def append(previous,previous_sha,entry):
    if not valid_entry(entry):raise ValueError("invalid appended segment")
    prior=[] if previous is None else verify(previous,previous_sha)
    if previous is None and previous_sha is not None:raise ValueError("unexpected previous digest")
    if prior and (entry["number"]<=prior[-1]["number"] or any(entry["segment_sha"]==e["segment_sha"] for e in prior)):raise ValueError("non-monotonic or duplicate checkpoint")
    if len(prior)>=MAX_ENTRIES:raise ValueError("rotate index generation under explicit migration")
    v={"schema":SCHEMA,"chain":CHAIN,"generation":len(prior)+1,"previous_index_sha":previous_sha,"entries":[*prior,entry]}
    return v,digest(v)
def verify_extension(previous,previous_sha,new,new_sha):
    prior=verify(previous,previous_sha);current=verify(new,new_sha)
    if new["previous_index_sha"]!=previous_sha or current[:-1]!=prior or len(current)!=len(prior)+1:raise ValueError("index was rewritten or skipped")
    return current[-1]
def segment_filename(entry):
    if not valid_entry(entry):raise ValueError("invalid descriptor")
    return f"42161-{entry['number']}-{entry['segment_sha']}.json"
