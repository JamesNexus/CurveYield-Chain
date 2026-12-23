#!/usr/bin/env python3
"""Candidate backup runtime: one-time verified bootstrap, native coordinated
standby, and journal gateway only for a freshly reconciled chosen tenure.
No batch poster, parent-chain wallet, or validator authority.
"""
import hashlib, importlib.util, json, os, pathlib, tempfile, time, shutil, subprocess, re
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

def verify_qualified_own(manifest,receipt,archive,run,source_sha,genesis):
    return (receipt.get("status")=="BACKUP_NATIVE_CLEAN"
        and receipt.get("nativeSyncComplete") is True and receipt.get("parentSigningAuthority") is False
        and receipt.get("chainId")==7333 and receipt.get("run")==run
        and receipt.get("configSha")==source_sha and receipt.get("checkpoint")==manifest.get("block")
        and type(receipt.get("parentBatchCount")) is int and receipt["parentBatchCount"]>0
        and manifest.get("version")==1 and manifest.get("run")==run
        and manifest.get("configSha")==source_sha and manifest.get("chainId")==7333
        and manifest.get("parentChainId")==42161 and manifest.get("genesis")==genesis
        and receipt.get("snapshot")=={k:manifest[k] for k in ("block","sha256","bytes","configSha")}
        and archive.stat().st_size==manifest["bytes"] and h.h.file_digest(archive)==manifest["sha256"])

def discover_latest_own_snapshot():
    # A fresh runner prefers its own backup-produced, native-qualified
    # checkpoint. Unqualified/expired/corrupt archives never replace the
    # existing pinned independent backup bootstrap.
    genesis=h.d["rpcOrigin"]["earlyTransition"]["incumbentGenesis"]
    try:
        listing=h.bootstrap_api("-X","GET",f"repos/{SELF}/actions/artifacts","-f","per_page=100")
        candidates=sorted((x for x in listing["artifacts"] if not x["expired"]
            and re.fullmatch(r"backup-ha-qualified-clean-state-[0-9]+",x["name"])
            and (x.get("workflow_run") or {}).get("head_branch")=="full-backup-ha-candidate-20261223"),
            key=lambda x:x["created_at"],reverse=True)
    except Exception:
        return verify_own_snapshot()
    for artifact in candidates:
        source=artifact["workflow_run"]
        run=str(source["id"]);sha=source["head_sha"]
        if run==h.RUN or artifact["name"]!="backup-ha-qualified-clean-state-"+run:continue
        try:
            producer=h.bootstrap_api(f"repos/{SELF}/actions/runs/{run}")
            if (producer["status"]!="completed" or producer["conclusion"]!="success"
                or producer["head_sha"]!=sha or producer["head_branch"]!="full-backup-ha-candidate-20261223"
                or producer.get("path")!=".github/workflows/native-backup-ha-candidate-v1.yml"
                or not h.compatible_snapshot_source(sha)):continue
            with tempfile.TemporaryDirectory(prefix="backup-qualified-",dir=h.T) as temp:
                candidate=pathlib.Path(temp)/"archive";candidate.mkdir()
                subprocess.run(["gh","run","download",run,"--name",artifact["name"],"--dir",str(candidate),"--repo",SELF],
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True,timeout=90)
                manifest=json.loads((candidate/"manifest.json").read_text())
                receipt=json.loads((candidate/"qualification.json").read_text())
                archive=candidate/"snapshot.tar.gz"
                if not verify_qualified_own(manifest,receipt,archive,run,sha,genesis):continue
                h.h.inspect_archive(archive,manifest["layout"])
                (candidate/"qualification.json").unlink()
                # Only the disposable runner's bootstrap archive is replaced;
                # the existing running node database is never modified here.
                previous=h.h.SNAP.with_name("handoff-snapshot-fallback")
                if previous.exists():raise ValueError("Bootstrap rollback path already present")
                h.h.SNAP.rename(previous)
                try:candidate.rename(h.h.SNAP)
                except OSError:
                    previous.rename(h.h.SNAP)
                    raise
                shutil.rmtree(previous,ignore_errors=True)
                print("Restored own qualified backup snapshot from run",run,"block",manifest["block"]["number"],flush=True)
                return manifest,receipt
        except (OSError,ValueError,KeyError,TypeError,RuntimeError,subprocess.SubprocessError,SystemExit) as exc:
            print("Own snapshot candidate rejected",run,type(exc).__name__,flush=True)
    return verify_own_snapshot()

def capture_own_qualified_checkpoint():
    # The native backup itself already maintains its state. No third observer.
    # Only a fully published head may become a bootstrapping checkpoint.
    cp=h.canonical()
    if not cp or cp["observedLatest"]!=cp["block"]["number"]:
        print("Backup node head not fully published; retain last independently qualified own checkpoint",flush=True)
        return False
    h.h.SNAP=h.E/"backup-ha-qualified-snapshot"
    manifest=h.capture_cycle_snapshot()
    if manifest["block"]!=cp["block"]:
        print("Backup checkpoint moved during clean stop; not qualified",flush=True)
        return False
    receipt={"status":"BACKUP_NATIVE_CLEAN","nativeSyncComplete":True,"parentSigningAuthority":False,
             "chainId":7333,"run":h.RUN,"configSha":os.environ["GITHUB_SHA"],"checkpoint":cp["block"],
             "parentBatchCount":cp["parentBatchCount"],"snapshot":{k:manifest[k] for k in ("block","sha256","bytes","configSha")}}
    (h.h.SNAP/"qualification.json").write_text(json.dumps(receipt,indent=2)+"\n")
    print("Own published backup checkpoint qualified",manifest["block"]["number"],flush=True)
    return True

def verify_native_catchup(manifest,receipt,native,block_ref,batch_for):
    anchor=block_ref(manifest["block"]["number"])
    if (anchor!=manifest["block"] or native["block"]["number"]<manifest["block"]["number"]
        or native["parentBatchCount"]<receipt["parentBatchCount"]
        or batch_for(manifest["block"]["number"])>=native["parentBatchCount"]):
        raise SystemExit("Backup current native chain does not preserve verified published anchor")

def run_backup():
    h.heartbeat_stage("Verify native backup enrollment")
    require_native_enrollment()
    (h.STATE/"job-start").write_text(str(time.time()))
    manifest,receipt=discover_latest_own_snapshot()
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
        h.heartbeat_stage("Backup initial qualification")
        # Complete once an actual native standby or elected, reconciled node is proved.
        # No fixed five-minute idle wait; a missing prerequisite has a defined deadline.
        qualification_seconds=40
        h.heartbeat_update(stage_deadline_seconds=qualification_seconds)
        deadline=time.monotonic()+qualification_seconds
        started=time.monotonic()
        verified=None
        while time.monotonic()<deadline:
            mode=tenure.tick()
            if mode!=state:
                event={"run":os.environ["GITHUB_RUN_ID"],"chainId":7333,"mode":mode,"epoch":time.time(),"elapsedSeconds":round(time.monotonic()-started,3)}
                h.E.mkdir(parents=True,exist_ok=True)
                with (h.E/"native-backup-tenure-events.jsonl").open("a") as stream:
                    stream.write(json.dumps(event,sort_keys=True)+"\n")
                    stream.flush()
                print("Native backup tenure:",mode,flush=True)
                state=mode
            if mode in ("chosen_ready","standby") and h.synchronized():
                height=h.h.num(h.CHILD,"eth_blockNumber")
                if mode=="chosen_ready" and (not chosen() or tenure.journal is None or not tenure.journal.admitting):
                    continue
                if mode=="standby" and chosen():
                    continue
                verified={"status":"qualified_"+mode,"mode":mode,"chainId":7333,"childHeight":height,"syncVerified":True,"journalReady":bool(mode=="chosen_ready"),"elapsedSeconds":round(time.monotonic()-started,3)}
                break
            time.sleep(.25)
        if verified is None:
            raise SystemExit("Backup qualification deadline reached before verified native readiness")
        h.heartbeat_stage("Publish backup qualification receipt")
        h.record("native-backup-qualification",verified)
        print("Native backup qualification completed:",verified["mode"],"child height",verified["childHeight"],flush=True)
        if os.environ.get("BACKUP_PERSISTENT")=="1":
            # Qualification is complete. Service is a separate planned slot,
            # not an unfinished startup check.
            h.heartbeat_stage("Backup scheduled service slot")
            job_start=float(os.environ["BACKUP_JOB_STARTED_EPOCH"])
            age=max(0.0,time.time()-job_start)
            wall_end=job_start+18900
            slot_end=time.monotonic()+max(0.0,18900-age)
            def remaining():
                return max(0.0,min(slot_end-time.monotonic(),wall_end-time.time()))
            h.heartbeat_update(serving=True,stage_deadline_seconds=remaining()+10)
            last_mode=None
            next_report=0
            failed_since=None
            print("Backup scheduled service started; total job age seconds",round(age,1),"slot remaining seconds",round(remaining(),1),flush=True)
            while remaining()>0:
                mode=tenure.tick()
                now=time.monotonic()
                if mode in ("reconciliation_failed","reconciliation_backoff"):
                    failed_since=now if failed_since is None else failed_since
                    if now-failed_since>=90:raise SystemExit("Persistent backup reconciliation did not recover within 90 seconds")
                else:
                    failed_since=None
                if mode!=last_mode or now>=next_report:
                    height=h.h.num(h.CHILD,"eth_blockNumber")
                    event={"run":os.environ["GITHUB_RUN_ID"],"chainId":7333,"mode":mode,"childHeight":height,"epoch":time.time(),"slotRemainingSeconds":round(remaining(),1),"jobAgeSeconds":round(max(0,time.time()-job_start),1)}
                    h.heartbeat_update(child_height=height,child_height_epoch=time.time(),backup_mode=mode,backup_next_handoff_seconds=event["slotRemainingSeconds"],backup_job_age_seconds=event["jobAgeSeconds"])
                    if mode!=last_mode:
                        with (h.E/"native-backup-tenure-events.jsonl").open("a") as stream:
                            stream.write(json.dumps(event,sort_keys=True)+"\n")
                            stream.flush()
                    print("Backup service status:",mode,"child height",height,"slot remaining seconds",event["slotRemainingSeconds"],flush=True)
                    last_mode=mode
                    next_report=now+30
                time.sleep(min(.25,remaining()))
        h.heartbeat_stage("Backup close tenure")
        tenure.close();tenure=None
        if stop_origin:stop_origin();stop_origin=None
        h.heartbeat_stage("Backup own checkpoint capture")
        capture_own_qualified_checkpoint()
    finally:
        if tenure:tenure.close()
        if stop_origin:stop_origin()
        h.cleanup()
def main():
    h.run_with_heartbeat("init",run_backup)
if __name__=="__main__":main()
