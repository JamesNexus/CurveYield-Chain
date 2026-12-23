#!/usr/bin/env python3
"""Candidate backup runtime: one-time verified bootstrap, native coordinated
standby, and journal gateway only for a freshly reconciled chosen tenure.
No batch poster, parent-chain wallet, or validator authority.
"""
import hashlib, importlib.util, json, os, pathlib, tempfile, time
import redis
HERE=pathlib.Path(__file__).resolve().parent
PRIMARY="curveyield3/CurveYield-Chain"
SELF="JamesNexus/CurveYield-Chain"
PRIMARY_ORIGIN="https://mainnet-origin.curveyield.org"
BACKUP_ORIGIN="https://backup-origin.curveyield.org"
if os.environ.get("GITHUB_REPOSITORY")!=SELF or os.environ.get("GITHUB_REF_NAME")!="full-backup-ha-candidate-20261223" or os.environ.get("BACKUP_HA_CANDIDATE")!="1":
    raise SystemExit("Dedicated candidate runtime only")
if any(os.environ.get(k) for k in ("NODE_PRODUCTION_SIGNER","MAINNET_VALIDATOR_KEY")):
    raise SystemExit("Backup may not have parent signing credentials")
def load(name,file):
    spec=importlib.util.spec_from_file_location(name,HERE/file)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module
h=load("backup_runtime","mainnet-handoff-v3.py")
Tenure=load("native_tenure","native-journal-tenure-v1.py").Tenure
chosen=load("native_authority","native-writer-authority-v1.py").chosen_locally

def require_native_enrollment():
    enrollment=load("native_ha_enrollment","native-ha-enrollment-v1.py")
    client=redis.Redis.from_url(os.environ["SEQUENCER_LIST"],ssl_cert_reqs="required",socket_connect_timeout=5,socket_timeout=5)
    return enrollment.verify_existing(client,h.d["rpcOrigin"]["earlyTransition"]["incumbentGenesis"],h.bootstrap_api)

def verify_own_snapshot():
    manifest=json.loads((h.h.SNAP/"manifest.json").read_text())
    receipt=json.loads((h.T/"backup-snapshot-receipt"/"backup-observer-receipt.json").read_text())
    archive=h.h.SNAP/"snapshot.tar.gz"
    source="51276600782"
    source_sha="8a9480d91d1297433750aa29978ed4bd25c7aa7d"
    if (receipt.get("status")!="READ_ONLY_READY" or receipt.get("writeAuthority") is not False
        or receipt.get("publicRpc") is not False or receipt["chainId"]!=7333
        or manifest["run"]!=source or manifest["configSha"]!=source_sha
        or manifest["chainId"]!=7333 or manifest["parentChainId"]!=42161
        or receipt["checkpoint"]!=manifest["block"]
        or receipt["snapshot"]!={k:manifest[k] for k in ("block","sha256","bytes","configSha")}
        or manifest["bytes"]!=archive.stat().st_size or h.h.file_digest(archive)!=manifest["sha256"]
        or manifest["genesis"]!=h.d["rpcOrigin"]["earlyTransition"]["incumbentGenesis"]):
        raise SystemExit("Backup-owned clean checkpoint proof differs")
    h.h.inspect_archive(archive,manifest["layout"])
    return manifest,receipt

def verify_native_catchup(manifest,receipt,native,block_ref,batch_for):
    anchor=block_ref(manifest["block"]["number"])
    if (anchor!=manifest["block"] or native["block"]["number"]<manifest["block"]["number"]
        or native["parentBatchCount"]<receipt["parentBatchCount"]
        or batch_for(manifest["block"]["number"])>=native["parentBatchCount"]):
        raise SystemExit("Backup current native chain does not preserve verified published anchor")

def main():
    require_native_enrollment()
    (h.STATE/"job-start").write_text(str(time.time()))
    manifest,receipt=verify_own_snapshot()
    (h.STATE/"genesis.json").write_text(json.dumps(manifest["genesis"]))
    h.start_parent();h.verify_parent()
    if h.h.batch_count()<receipt["parentBatchCount"]:
        raise SystemExit("Parent anchor regressed below verified backup source")
    # A previously verified own checkpoint is a bootstrap base, not a
    # substitute for current native synchronization. The parent may advance
    # while this runner is down; allow forward catch-up and verify the old
    # anchor as well as the current canonical head before coordination.
    h.install_cycle_snapshot(manifest,stop_observer=False)
    stop_origin=None
    tenure=None
    try:
        h.runtime(False)
        h.mainnet_wait("Backup identity",h.identity,timeout=90)
        h.mainnet_wait("Backup exact checkpoint",lambda:h.snapshot_matches(manifest),timeout=60)
        native=h.mainnet_wait("Backup native canonical sync",h.canonical,timeout=180,progress=True)
        verify_native_catchup(manifest,receipt,native,h.h.block_ref,h.h.batch_for)
        h.h.clean_stop()
        require_native_enrollment()
        h.runtime(coordinated_backup=True)
        h.mainnet_wait("Native backup runtime identity",h.identity,timeout=90)
        checkout=pathlib.Path(os.environ["GITHUB_WORKSPACE"])/"canonical-journal"
        def fresh(authority):
            work=pathlib.Path(tempfile.mkdtemp(prefix="backup-tenure-",dir=h.T))
            return h.journal_module.Journal(h.CHILD,work,canonical_checkout=checkout,writer_authorized=authority)
        tenure=Tenure(chosen,fresh)
        token=os.environ.pop("MAINNET_TUNNEL_TOKEN","").strip()
        if not token:raise SystemExit("Backup connector credential absent")
        stop_origin=h.start_origin(token)
        if not stop_origin:raise SystemExit("Backup origin unavailable")
        state=None
        # Candidate bounded run; scheduling, durable own snapshot continuation,
        # and production cutover need live qualification before release.
        end=time.monotonic()+300
        while time.monotonic()<end:
            mode=tenure.tick()
            if mode!=state:
                print("Native backup tenure:",mode,flush=True)
                state=mode
            time.sleep(.25)
        if state in ("reconciliation_failed","reconciliation_backoff"):raise SystemExit("Backup journal reconciliation remains incomplete")
    finally:
        if tenure:tenure.close()
        if stop_origin:stop_origin()
        h.cleanup()
if __name__=="__main__":main()
