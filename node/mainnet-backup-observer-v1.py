#!/usr/bin/env python3
"""Isolated backup read-only rehearsal. No tunnel, signer, or write endpoints."""
import importlib.util,json,os,pathlib,time,subprocess,hashlib
HERE=pathlib.Path(__file__).resolve().parent
if os.environ.get("GITHUB_REPOSITORY")!="JamesNexus/CurveYield-Chain" or os.environ.get("BACKUP_OBSERVER_MODE")!="1":
    raise SystemExit("Backup observer rehearsal requires the candidate personal repository")
if any(os.environ.get(k) for k in ("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY","MAINNET_TUNNEL_TOKEN")):
    raise SystemExit("Backup observer must not receive production secrets")
spec=importlib.util.spec_from_file_location("backup_mainnet_observer",HERE/"mainnet-handoff-v3.py")
h=importlib.util.module_from_spec(spec);spec.loader.exec_module(h)
PRIMARY="curveyield3/CurveYield-Chain"
def classified_observer_diagnostics():
    # Inspection is limited to the disposable observer's own logs. Export
    # fixed labels/counters only, never raw errors, URLs, or transaction data.
    classes={
        "provider_deadline":("parent rpc request deadline exceeded","parent rpc request failed","parent providers temporarily unavailable"),
        "network_timeout":("context deadline exceeded","i/o timeout","timed out"),
        "range_limit":("block range","blockrange","logsargvlimit","response size","too many results"),
        "archive_state_missing":("missing trie node","missing historical data","historical state","archive"),
        "method_unsupported":("method not found","method not supported","method not available","-32601"),
        "rate_limit":("rate limit","too many requests","http 429"),
        "provider_access":("http 401","http 403","provider access unavailable"),
        "quota_or_billing":("quota exhausted","quota exceeded","payment required","http 402"),
        "accumulator_mismatch":("accumulator mismatch","delayed mismatch"),
        "inbox_read_error":("error reading inbox",),
    }
    methods=("eth_getLogs","eth_call","eth_getBlockByNumber","eth_getBlockByHash","eth_getTransactionReceipt","eth_getTransactionByHash","eth_getBlockReceipts","eth_config")
    out={"read_only":True,"classification_counts":{},"rpc_method_counts":{}}
    try:
        status=h.rpc(h.CHILD,"eth_syncing")
        keep=("batchSeen","batchProcessed","blockNum","consensusMaxMessageCount","consensusSyncTargetMsgCount","executionSyncTarget","feedPendingMessageCount","lastL1BlockNum","msgCount")
        out["sync"]=False if status is False else {k:status[k] for k in keep if isinstance(status,dict) and type(status.get(k)) is int}
    except Exception:
        out["sync"]="unavailable"
    try:
        logs=subprocess.run(["docker","logs","--tail","250",h.h.NODE],capture_output=True,text=True,timeout=8)
        for line in (logs.stdout+"\n"+logs.stderr).splitlines():
            low=line.lower()
            if not any(x in low for x in ("error reading inbox","rpc response","warn","error","fatal")):continue
            for label,words in classes.items():
                if any(x in low for x in words):
                    out["classification_counts"][label]=out["classification_counts"].get(label,0)+1
            for method in methods:
                if method.lower() in low:
                    out["rpc_method_counts"][method]=out["rpc_method_counts"].get(method,0)+1
    except (OSError,subprocess.SubprocessError):
        out["log_classification"]="unavailable"
    h.E.mkdir(parents=True,exist_ok=True)
    (h.E/"backup-observer-diagnostic-receipt.json").write_text(json.dumps(out,indent=2)+"\n")
    print("Saved classification-only observer diagnostic receipt",flush=True)
def main():
    (h.STATE/"job-start").write_text(str(time.time()))
    manifest=json.loads((h.h.SNAP/"manifest.json").read_text())
    archive=h.h.SNAP/"snapshot.tar.gz"
    if manifest["run"]!="49776013514" or manifest["chainId"]!=7333 or manifest["parentChainId"]!=42161:
        raise SystemExit("Wrong snapshot identity")
    with archive.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=manifest["sha256"] or manifest["sha256"]!="dcc62a7655f46ace7beb5cfeba412cca0afbbe6be81e5df8a066d9ee61857eb6":
            raise SystemExit("Snapshot integrity failed")
    genesis=h.d["rpcOrigin"]["earlyTransition"]["incumbentGenesis"]
    if manifest["genesis"]!=genesis:raise SystemExit("Snapshot genesis differs")
    proof=h.bootstrap_api("-X","GET",f"repos/{PRIMARY}/contents/handoff-evidence/mainnet-forced-publication-51250536727.json","-f","ref=handoff-evidence-51250536727")
    import base64
    envelope=json.loads(base64.b64decode(proof["content"]))
    result=envelope["data"]
    if (envelope["repository"]!=PRIMARY or str(envelope["run"])!="51250536727"
        or result["source"]!=manifest["run"] or result["target"]!=manifest["block"]
        or result["published"]["block"]!=manifest["block"] or result["published"]["batch"]!=27
        or result["published"]["parentBatchCount"]<28):
        raise SystemExit("Canonical publication proof did not bind snapshot")
    h.h.inspect_archive(archive,manifest["layout"])
    (h.STATE/"genesis.json").write_text(json.dumps(genesis))
    h.start_parent()
    h.verify_parent()
    h.install_cycle_snapshot(manifest,stop_observer=False)
    try:
        h.runtime(False)
        h.mainnet_wait("Backup observer identity",h.identity,timeout=90)
        h.mainnet_wait("Backup exact snapshot checkpoint",lambda:h.snapshot_matches(manifest),timeout=60)
        h.mainnet_wait("Backup full native parent synchronization",lambda:h.match(result["published"]),progress=True,timeout=360)
        journal=h.journal_module.Journal(h.CHILD,h.T,read_only=True,canonical_remote="https://github.com/curveyield3/CurveYield-Chain.git")
        journal.recover(verify_only=True,seconds=68)
        canonical=h.canonical()
        if not canonical or canonical["block"]["number"]<152:raise SystemExit("Backup canonical head not established")
        report={"status":"READ_ONLY_READY","chainId":7333,"checkpoint":canonical["block"],"parentBatchCount":canonical["parentBatchCount"],"journalEntries":len(journal.entries),"journalHead":journal.head,"writeAuthority":False,"publicRpc":False}
        # A successful observer may preserve its approved database roots,
        # never keys, environment, or the separate transaction journal.
        h.h.SNAP=h.E/"backup-verified-snapshot"
        fresh=h.capture_cycle_snapshot()
        if fresh["block"]!=canonical["block"]:raise SystemExit("Read-only snapshot head changed before clean stop")
        report["snapshot"]={"block":fresh["block"],"sha256":fresh["sha256"],"bytes":fresh["bytes"],"configSha":fresh["configSha"]}
        (h.E/"backup-observer-receipt.json").write_text(json.dumps(report,indent=2)+"\n")
        print("READ_ONLY_READY: exact native checkpoint, authoritative journal and clean snapshot verified",flush=True)
    finally:
        try: classified_observer_diagnostics()
        except (OSError,ValueError,subprocess.SubprocessError): print("Observer diagnostic receipt unavailable",flush=True)
        subprocess.run(["docker","rm","-f",h.h.NODE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        pid=h.STATE/"parent-rpc.pid"
        if pid.exists():
            import signal
            try: os.kill(int(pid.read_text()),signal.SIGTERM)
            except ProcessLookupError: pass
if __name__=="__main__":main()
