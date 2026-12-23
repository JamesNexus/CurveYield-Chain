"""Candidate-only configuration for the existing Nitro native HA sequencer.
No network, secret reads, signing, process launches, or production activation.
The caller must use the same coordinator and independently maintained databases.
"""
from copy import deepcopy
from urllib.parse import urlsplit

def candidate_role(base, role, endpoint, peer_endpoint, coordinator_uri, chosen_healthcheck):
    if role not in ("primary","backup"):
        raise ValueError("unknown node role")
    def parse_endpoint(value):
        u=urlsplit(value)
        if u.scheme!="https" or not u.hostname or u.username or u.password or u.fragment or u.query:
            raise ValueError("authenticated, distinct HTTPS origins required")
        return u
    a,b=parse_endpoint(endpoint),parse_endpoint(peer_endpoint)
    if a.geturl()==b.geturl():
        raise ValueError("primary and backup origins must be distinct")
    if urlsplit(coordinator_uri).scheme!="rediss":
        raise ValueError("TLS coordinator required")
    if not chosen_healthcheck.startswith("127.0.0.1:"):
        raise ValueError("chosen health must stay on loopback")
    cfg=deepcopy(base)
    node=cfg["node"]
    execution=cfg["execution"]
    # Neither node may sequence independently of the same native coordinator.
    node["sequencer"]=True
    node["delayed-sequencer"]["enable"]=True
    execution["sequencer"]["enable"]=True
    node.setdefault("seq-coordinator",{}).update({
        "enable":True,"redis-url":coordinator_uri,"my-url":endpoint,
        "chosen-healthcheck-addr":chosen_healthcheck,
        "lockout-duration":"6s","lockout-spare":"2s"})
    # Do not give the backup parent-chain signing authority. Existing primary
    # publication and validation remain governed by the incumbent workflow.
    if role=="backup":
        for kind in ("batch-poster","staker"):
            section=node[kind]
            if section.get("enable") is not False or section.get("parent-chain-wallet"):
                raise ValueError("backup must start from non-signing baseline")
        node["batch-poster"]["enable"]=False
        node["staker"]["enable"]=False
    return cfg
