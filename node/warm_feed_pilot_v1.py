"""Candidate-only native feed overlays. No credential handling, tunnel setup,
promotion, production authority or transaction submission. Apply only after a
separately authenticated private transport has been provisioned and verified."""
from copy import deepcopy

PRIMARY_PORT = "9643"
STANDBY_PROXY_URL = "ws://127.0.0.1:9644"

def primary_feed_candidate(config):
    """A normal active producer may emit a loopback-only feed.
    Existing signing, journal, publication and RPC paths are unchanged.
    """
    cfg = deepcopy(config)
    node = cfg["node"]
    if node.get("sequencer") is not True or cfg["execution"]["sequencer"].get("enable") is not True:
        raise ValueError("Expected existing normal active producer")
    if node["batch-poster"].get("enable") is not False:
        raise ValueError("Feed pilot is not active during publication")
    feed = node.setdefault("feed", {})
    output = feed.setdefault("output", {})
    output.update({"enable": True, "addr": "127.0.0.1", "port": PRIMARY_PORT})
    return cfg

def readonly_standby_feed_candidate(config):
    """Consume an already authenticated loopback relay. Never sequence, post,
    validate actively or forward transaction submissions. Do not change
    upstream signature policy, parent identity, or journal verification.
    """
    cfg = deepcopy(config)
    node = cfg["node"]
    execution = cfg["execution"]
    if (node.get("sequencer") is not False
        or node["delayed-sequencer"].get("enable") is not False
        or node["batch-poster"].get("enable") is not False
        or node["staker"].get("enable") is not False
        or execution["sequencer"].get("enable") is not False
        or execution.get("forwarding-target") != "null"):
        raise ValueError("Standby is not strictly read-only")
    feed = node.setdefault("feed", {})
    feed.setdefault("output", {})["enable"] = False
    inp = feed.setdefault("input", {})
    inp.update({"url": [STANDBY_PROXY_URL], "secondary-url": [],
                "require-chain-id": True, "require-feed-version": True})
    return cfg
