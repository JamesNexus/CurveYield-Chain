"""Synthetic enrollment tests only. No Redis, GitHub, or external calls."""
import json,base64
from pathlib import Path
import importlib.util
spec=importlib.util.spec_from_file_location("enrollment",Path(__file__).with_name("native-ha-enrollment-v1.py"))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
genesis={"hash":"synthetic","stateRoot":"synthetic"}
class Redis:
    def __init__(self):self.data={"coordinator.priorities":",".join(m.PAIR).encode(),"coordinator.chosen":m.PRIMARY_ORIGIN.encode()}
    def get(self,k):return self.data.get(k)
    def set(self,k,v,nx=False):
        if nx and k in self.data:return False
        self.data[k]=v.encode();return True
r=Redis(); receipts={}
def record(name,value):
    receipts[name]={"repository":m.PRIMARY_REPO,"run":"10","campaign":"10","data":{**value,"configSha":"a"*40}}
def api(*args):
    if "/actions/runs/" in args[0]:return {"id":10,"head_branch":"mainnet-transaction-journal-v1","head_sha":"a"*40}
    return {"content":base64.b64encode(json.dumps(receipts["mainnet-native-ha-enrolled"]).encode()).decode()}
def fails(f):
    try:f()
    except (ValueError,KeyError):return
    raise AssertionError("invalid enrollment accepted")
fails(lambda:m.verify_existing(r,genesis,api))
proof=m.enroll_primary(r,genesis,api,record,lambda:True,"10","10","a"*40)
assert m.verify_existing(r,genesis,api)==proof
r.data.pop("coordinator.chosen")
assert m.verify_existing(r,genesis,api)==proof # primary down, no native chosen yet
r.data["coordinator.chosen"]=m.BACKUP_ORIGIN.encode()
assert m.verify_existing(r,genesis,api)==proof # backup already elected
r.data["coordinator.chosen"]=b"unknown";fails(lambda:m.verify_existing(r,genesis,api))
r.data.pop("coordinator.chosen");r.data["coordinator.priorities"]=b"wrong";fails(lambda:m.verify_existing(r,genesis,api))
r.data["coordinator.priorities"]=",".join(m.PAIR).encode();r.data.pop(m.MARKER);fails(lambda:m.verify_existing(r,genesis,api))
fails(lambda:m.enroll_primary(r,genesis,api,record,lambda:False,"10","10","a"*40))
print("PASS: initial primary enrollment, absent primary restart, existing backup leader, wrong priority/leader, missing coordinator marker and refusal to enroll without initial authority.")
