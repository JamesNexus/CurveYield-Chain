"""Synthetic tests only; no real coordinator, signer, or endpoint."""
import json
from pathlib import Path
import importlib.util
spec=importlib.util.spec_from_file_location("ha",Path(__file__).with_name("native-ha-roles-v1.py"))
ha=importlib.util.module_from_spec(spec);spec.loader.exec_module(ha)
base={"node":{"sequencer":False,"delayed-sequencer":{"enable":False},"batch-poster":{"enable":False},"staker":{"enable":False}},"execution":{"sequencer":{"enable":False},"forwarding-target":"null"},"persistent":{"chain":"/node-specific-database"}}
def build(role="backup",endpoint="https://primary.invalid/rpc",peer="https://backup.invalid/rpc",uri="rediss://coord.invalid:1234",health="127.0.0.1:8460",cfg=base):
    return ha.candidate_role(cfg,role,endpoint,peer,uri,health)
b=build();p=build("primary","https://backup.invalid/rpc","https://primary.invalid/rpc")
assert b["node"]["seq-coordinator"]["enable"] and p["node"]["seq-coordinator"]["redis-url"]==b["node"]["seq-coordinator"]["redis-url"]
assert b["node"]["seq-coordinator"]["my-url"]!=p["node"]["seq-coordinator"]["my-url"]
assert b["node"]["sequencer"] and b["execution"]["sequencer"]["enable"]
assert b["node"]["batch-poster"]["enable"] is False and b["node"]["staker"]["enable"] is False
assert b["persistent"]==base["persistent"] and not base["node"]["sequencer"]
for kwargs in ({"peer":"https://primary.invalid/rpc"},{"uri":"redis://insecure.invalid"},{"health":"0.0.0.0:8460"},{"endpoint":"http://primary.invalid"},{"role":"unknown"},{"cfg":{**base,"node":{**base["node"],"staker":{"enable":True}}}}):
    try:build(**kwargs)
    except ValueError:pass
    else:raise AssertionError("unsafe fixture unexpectedly accepted")
print("PASS: candidate native role configs, distinct origins, TLS coordinator, loopback health, independent storage and no backup parent signing")
