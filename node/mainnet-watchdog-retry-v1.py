"""Root pre-serving timeout retry controller. No RPC, signer or funding actions."""
import base64,json,os,re,subprocess,time,math
MAX_RETRIES=2
REQUIRED="pre_serving_restart_eligible_after_old_job_terminated_and_existing_snapshot_nonce_checks"
def allowed(failure,attempt,old_job_failed,other_active,active_started,publication_started):
    if not isinstance(failure,dict):return False
    return (0<=attempt<MAX_RETRIES and old_job_failed and not other_active and not active_started and not publication_started
            and failure.get("chainId")==7333 and failure.get("outcome")=="failure"
            and failure.get("serving") is False and failure.get("reason")=="watchdog_or_bounded_timeout"
            and failure.get("restart_disposition")==REQUIRED)
def gh(*args):
    return subprocess.check_output(["gh",*args],text=True,stderr=subprocess.PIPE,timeout=20)
def get(repo,run,name):
    try:
        item=json.loads(gh("api","-X","GET",f"repos/{repo}/contents/handoff-evidence/{name}-{run}.json","-f","ref=handoff-evidence-"+run))
    except subprocess.CalledProcessError as e:
        if "HTTP 404" in (e.stderr or ""):return None
        raise
    env=json.loads(base64.b64decode(item["content"]))
    if env["repository"]!=repo or str(env["run"])!=run or str(env["campaign"])!=run:raise ValueError("evidence provenance differs")
    return env["data"]
def main():
    repo=os.environ["GITHUB_REPOSITORY"];run=os.environ["GITHUB_RUN_ID"];branch=os.environ["GITHUB_REF_NAME"]
    if branch!="mainnet-transaction-journal-v1" or repo!="curveyield3/CurveYield-Chain":return
    event=json.load(open(os.environ["GITHUB_EVENT_PATH"]));inputs=event.get("inputs") or {}
    if str(inputs.get("predecessor") or "0")!="0":return # existing successor controller owns those
    attempt=int(inputs.get("watchdog_attempt") or "0")
    if not 0<=attempt<MAX_RETRIES:return
    jobs=json.loads(gh("api",f"repos/{repo}/actions/runs/{run}/jobs"))["jobs"]
    old_failed=any(j["name"]=="mainnet-startup" and j["status"]=="completed" and j["conclusion"]=="failure" for j in jobs)
    fail=get(repo,run,"mainnet-phase-activate-failure") or get(repo,run,"mainnet-phase-init-failure")
    if fail and (fail.get("configSha")!=os.environ["GITHUB_SHA"] or str(fail.get("run"))!=run):raise ValueError("failure revision differs")
    active=get(repo,run,"mainnet-active-1") is not None
    publishing=get(repo,run,"mainnet-forced-publication-started") is not None or get(repo,run,"mainnet-forced-publication") is not None
    def another_active():
        runs=json.loads(gh("run","list","--workflow","nitro-testnet-handoff.yml","--branch",branch,"--limit","100","--json","databaseId,status"))
        for r in runs:
            if str(r["databaseId"])==run or r["status"]=="completed":continue
            other_jobs=json.loads(gh("api",f"repos/{repo}/actions/runs/{r['databaseId']}/jobs"))["jobs"]
            if any(j["name"]=="mainnet-startup" and j["status"]!="completed" for j in other_jobs):return True
        return False
    other=another_active()
    if not allowed(fail,attempt,old_failed,other,active,publishing):
        print("Automatic root retry withheld: no verified safe pre-serving timeout or another authority exists.")
        return
    # Honor known provider/registry cooldowns before replacement. Never
    # bypass external rate limits by repeatedly starting new runners.
    wait=max(0,math.ceil(float(fail.get("rate_limit_cooldown_until",0) or 0)-time.time()))
    for provider in fail.get("provider_usage",[]):
        if provider.get("verified") and provider.get("rate_limit_events",0):
            wait=max(wait,int(provider.get("cooldown_seconds",0) or 0))
    if wait>900:
        print("Automatic retry withheld: provider cooldown exceeds bounded recovery window.")
        return
    if wait:
        print("Respecting provider cooldown",wait,"seconds")
        time.sleep(wait)
    if another_active():
        print("Automatic retry withheld: another startup became active.")
        return
    source=str(inputs.get("watchdog_source_snapshot") or "")
    msg=event.get("head_commit",{}).get("message","").splitlines()[0] if event.get("head_commit") else ""
    m=re.fullmatch(r"Restart journal-enabled mainnet run ([0-9]+) and publish recovered snapshot",msg)
    if m:source=m.group(1)
    if source and not source.isdecimal():raise ValueError("invalid retained snapshot source")
    config=str(inputs.get("mainnet_config") or "bridge/config-v104.json")
    deployment=str(inputs.get("mainnet_deployment") or "node/mainnet-launch-v1.json")
    if not re.fullmatch(r"bridge/config-v[0-9]+\.json",config) or not re.fullmatch(r"node/mainnet-[a-zA-Z0-9_-]+\.json",deployment):raise ValueError("invalid paths")
    args=["workflow","run","nitro-testnet-handoff.yml","--ref",branch,"-f","profile=mainnet-startup","-f","predecessor=0","-f","stage=1","-f","campaign=","-f",f"watchdog_attempt={attempt+1}","-f",f"watchdog_source_snapshot={source}","-f",f"watchdog_restart_of={run}","-f",f"mainnet_config={config}","-f",f"mainnet_deployment={deployment}"]
    print("Dispatching bounded replacement; prior job terminal, no public origin or publication start, existing canonical snapshot and nonce validation remains mandatory.")
    gh(*args)
if __name__=="__main__":main()
