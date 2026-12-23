import importlib.util
from pathlib import Path
spec=importlib.util.spec_from_file_location("tenure",Path(__file__).with_name("native-journal-tenure-v1.py"))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
events=[];role=[False]
class Journal:
    admitting=False
    def recover(self,seconds):events.append("recover");assert seconds==68
    def start(self):
        events.append("start");self.admitting=True
        return lambda:events.append("stop")
def make(authority):
    assert authority();events.append("fresh");return Journal()
t=m.Tenure(lambda:role[0],make)
assert t.tick()=="standby" and not events
role[0]=True
assert t.tick()=="chosen_ready" and events==["fresh","recover","start"]
assert t.tick()=="chosen_ready" and len(events)==3
role[0]=False
assert t.tick()=="standby" and events[-1]=="stop"
role[0]=True
assert t.tick()=="chosen_ready" and events.count("fresh")==2
role[0]=False;t.tick()
class LosesRole(Journal):
    def recover(self,seconds):role[0]=False
role[0]=True
t=m.Tenure(lambda:role[0],lambda a:LosesRole())
assert t.tick()=="standby" and t.stop_gateway is None
class Broken(Journal):
    def recover(self,seconds):raise OSError("synthetic")
role[0]=True
t=m.Tenure(lambda:role[0],lambda a:Broken())
assert t.tick()=="reconciliation_failed" and not t.stop_gateway
print("PASS: standby, first promotion, no duplicate start, demotion, fresh repromotion, authority loss and failed reconciliation")

t=m.Tenure(lambda:True,lambda a:(_ for _ in ()).throw(OSError()))
assert t.tick()=="reconciliation_failed" and not t.stop_gateway
