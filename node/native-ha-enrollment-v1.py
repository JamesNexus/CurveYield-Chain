"""Native HA enrollment proof, distinct from ongoing leader liveness.
A coordinator reset (missing or mismatched installation marker) fails closed;
normal loss of the primary does not invalidate a previously enrolled pair.
"""
import base64,json,re,uuid
PRIMARY_REPO="curveyield3/CurveYield-Chain"
PRIMARY_ORIGIN="https://mainnet-origin.curveyield.org"
BACKUP_ORIGIN="https://backup-origin.curveyield.org"
PAIR=[PRIMARY_ORIGIN,BACKUP_ORIGIN]
MARKER="curveyield.ha.enrollment.v1"

def check_pair(client):
    if client.get("coordinator.priorities")!=",".join(PAIR).encode():
        raise ValueError("Native priority pair differs")
    chosen=client.get("coordinator.chosen")
    if chosen not in (None,PRIMARY_ORIGIN.encode(),BACKUP_ORIGIN.encode()):
        raise ValueError("Unknown native coordinator identity")
    return chosen

def marker_identity(marker,genesis):
    if (not isinstance(marker,dict) or marker.get("version")!=1
        or marker.get("chainId")!=7333 or marker.get("parentChainId")!=42161
        or marker.get("pair")!=PAIR or marker.get("genesis")!=genesis
        or not re.fullmatch(r"[a-f0-9]{32}",str(marker.get("enrollmentId","")))
        or not str(marker.get("run","")).isdecimal() or not str(marker.get("campaign","")).isdecimal()
        or not re.fullmatch(r"[a-f0-9]{40}",str(marker.get("configSha","")))):
        raise ValueError("Native enrollment marker identity differs")
    return marker

def verify_existing(client,genesis,api):
    check_pair(client) # absence of chosen is explicitly valid after enrollment
    raw=client.get(MARKER)
    if not raw or len(raw)>4096:raise ValueError("Durable native enrollment marker absent")
    marker=marker_identity(json.loads(raw),genesis)
    run=api(f"repos/{PRIMARY_REPO}/actions/runs/{marker['run']}")
    if (str(run["id"])!=marker["run"] or run["head_branch"]!="mainnet-transaction-journal-v1"
        or run["head_sha"]!=marker["configSha"]):
        raise ValueError("Native enrollment producer differs")
    item=api("-X","GET",f"repos/{PRIMARY_REPO}/contents/handoff-evidence/mainnet-native-ha-enrolled-{marker['run']}.json",
             "-f","ref=handoff-evidence-"+marker["campaign"])
    envelope=json.loads(base64.b64decode(item["content"]))
    receipt=envelope["data"]
    if (envelope["repository"]!=PRIMARY_REPO or str(envelope["run"])!=marker["run"]
        or str(envelope["campaign"])!=marker["campaign"] or receipt.get("nativePrimaryChosen") is not True
        or receipt.get("journalReady") is not True or receipt.get("enrollment")!=marker
        or receipt.get("configSha")!=marker["configSha"]):
        raise ValueError("Durable native enrollment receipt differs")
    return marker

def enroll_primary(client,genesis,api,record,chosen_locally,run,campaign,config_sha):
    if client.get(MARKER):
        return verify_existing(client,genesis,api)
    # Only an initially chosen primary can publish the pair's first enrollment.
    if check_pair(client)!=PRIMARY_ORIGIN.encode() or chosen_locally() is not True:
        raise ValueError("Initial native primary is not chosen")
    marker=marker_identity({"version":1,"chainId":7333,"parentChainId":42161,"pair":PAIR,
             "genesis":genesis,"enrollmentId":uuid.uuid4().hex,"run":run,"campaign":campaign,"configSha":config_sha},genesis)
    record("mainnet-native-ha-enrolled",{"nativePrimaryChosen":True,"journalReady":True,"enrollment":marker})
    if check_pair(client)!=PRIMARY_ORIGIN.encode() or chosen_locally() is not True:
        raise ValueError("Native primary authority changed during enrollment")
    if not client.set(MARKER,json.dumps(marker,sort_keys=True,separators=(",",":")),nx=True):
        return verify_existing(client,genesis,api)
    return verify_existing(client,genesis,api)
