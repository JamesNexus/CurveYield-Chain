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
        h.mainnet_wait("Backup full native parent synchronization",lambda:h.match(result["published"]),progress=True,timeout=180)
        journal=h.journal_module.Journal(h.CHILD,h.T,read_only=True,canonical_remote="https://github.com/curveyield3/CurveYield-Chain.git")
        journal.recover(verify_only=True,seconds=68)
        canonical=h.canonical()
        if not canonical or canonical["block"]["number"]<152:raise SystemExit("Backup canonical head not established")
        report={"status":"READ_ONLY_READY","chainId":7333,"checkpoint":canonical["block"],"parentBatchCount":canonical["parentBatchCount"],"journalEntries":len(journal.entries),"journalHead":journal.head,"writeAuthority":False,"publicRpc":False}
        (h.E/"backup-observer-receipt.json").write_text(json.dumps(report,indent=2)+"\n")
        print("READ_ONLY_READY: exact native checkpoint and existing authoritative journal verified",flush=True)
        h.h.clean_stop()
    finally:
        subprocess.run(["docker","rm","-f",h.h.NODE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        pid=h.STATE/"parent-rpc.pid"
        if pid.exists():
            import signal
            try: os.kill(int(pid.read_text()),signal.SIGTERM)
            except ProcessLookupError: pass
if __name__=="__main__":main()
