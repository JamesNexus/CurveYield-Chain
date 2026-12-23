"""Deterministic watchdog budget/policy; no RPC, GitHub or signer access."""
import math,re
def group(label):
    return re.sub(r"^(Recover durable journal) \d+/\d+$",r"\1",label)
def measured_multiplier(seconds,multiplier):
    return max(4,multiplier) if seconds<60 else multiplier

def budget(policy,phase,label,serving=False):
    name=group(label)
    if policy["mode"] not in ("testing","production"): raise ValueError("invalid watchdog mode")
    multiplier=policy[policy["mode"]+"_multiplier"]
    if name=="Backup scheduled service slot":
        return 18910,"absolute 315-minute total job rotation cap with 10-second hang grace"
    if name=="Backup initial qualification":
        return 40,"explicit readiness qualification cap; no fixed wait"
    if name in policy["stage_seconds"]:
        seconds=policy["stage_seconds"][name]
        raw=seconds*measured_multiplier(seconds,multiplier)
        return max(1.0,raw),("operator-approved 1-second minimum for subsecond measured stage" if raw<1.0 else "measured hard stage upper bound"+(" (4x short historical completion)" if seconds<60 else ""))
    if name in policy["legacy_bounds_seconds"]:
        return policy["legacy_bounds_seconds"][name],"existing bounded fallback pending new successful stage measurement"
    if phase=="activate" and serving: phase="finish"
    return math.ceil(policy["phase_seconds"][phase]*measured_multiplier(policy["phase_seconds"][phase],multiplier)),"measured enclosing phase upper bound"
def hard_stage_started(observed):
    return observed["group_since"] if group(observed["stage"])=="Recover durable journal" else observed["stage_since"]

def termination_disposition(phase,label,serving=False):
    name=group(label)
    if serving or phase=="finish": return "canonical_release_required"
    if "publication" in name.lower() or "publish" in name.lower() and phase=="activate":
        return "publication_outcome_requires_reconciliation"
    if phase=="init" or name in ("activate","Recover durable journal","Start active Nitro","Active authorized Nitro and BoLD readiness","Restored unpublished child checkpoint"):
        return "pre_serving_restart_eligible_after_old_job_terminated_and_existing_snapshot_nonce_checks"
    return "review_required"

def calibrated(policy,profile):
    """Use only measured successful live-profile durations, not arbitrary timeout edits."""
    if not isinstance(profile,dict) or profile.get("chainId")!=7333 or profile.get("publicVerified") is not True:
        raise ValueError("unverified timing profile")
    run=profile.get("run")
    if not isinstance(run,str) or not run.isdecimal(): raise ValueError("invalid timing run")
    out={**policy,"stage_seconds":dict(policy["stage_seconds"]),"phase_seconds":dict(policy["phase_seconds"])}
    measured={}
    for rec in profile.get("events",[]):
        name=group(rec["from"])
        seconds=rec["elapsed_seconds"]
        if not isinstance(seconds,(int,float)) or not math.isfinite(seconds) or seconds<0 or len(name)>150: raise ValueError("invalid measured interval")
        # Journal labels are per-entry; aggregate their contiguous work.
        if name=="Recover durable journal": measured[name]=measured.get(name,0)+seconds
        else: measured[name]=max(measured.get(name,0),seconds)
    out["stage_seconds"].update({k:v for k,v in measured.items() if v>0 and k not in ("startup","init","activate","Backup bounded tenure")})
    for k,v in profile.get("phase_seconds",{}).items():
        if k not in ("init","activate","finish") or not isinstance(v,(int,float)) or not math.isfinite(v) or v<=0: raise ValueError("invalid measured phase")
        out["phase_seconds"][k]=max(1,math.ceil(v))
    out["baseline_evidence"]={**policy["baseline_evidence"],"latest_verified_live_run":run}
    return out
