"""Tests of shared canonical journal authority guard; no real network, git push or signed transactions."""
import ast, pathlib, types
p=pathlib.Path(__file__).with_name("mainnet-journal-v1.py")
tree=ast.parse(p.read_text())
klass=next(x for x in tree.body if isinstance(x,ast.ClassDef) and x.name=="Journal")
module=ast.Module(body=[x for x in tree.body if isinstance(x,ast.ClassDef) and x.name in ("JournalError","Journal")],type_ignores=[])
calls=[]
def git(args,cwd=None,*a,**kw):
    calls.append((args,cwd))
    if args==["remote","get-url","origin"]: return "https://github.com/curveyield3/CurveYield-Chain.git"
    raise StopIteration("test stopped before actual git read")
ns={"pathlib":pathlib,"git":git,"BRANCH":"mainnet-transactions-v1","threading":__import__("threading")}
exec(compile(module,str(p),"exec"),ns)
Journal,JournalError=ns["Journal"],ns["JournalError"]
def reject(f):
    try:f()
    except JournalError:return
    raise AssertionError("expected journal refusal")
j=object.__new__(Journal);j.read_only=False;j.admitting=True;j.writer_authorized=lambda:False;j.pending_update={"sequence":1}
reject(j.require_writer_authority);assert not j.admitting
reject(lambda:j.persist({}));reject(j.flush);reject(lambda:j.rpc({"method":"eth_sendRawTransaction"}));reject(lambda:j.recover())
assert not calls
j.admitting=True;j.writer_authorized=lambda:(_ for _ in ()).throw(RuntimeError())
reject(j.require_writer_authority);assert not j.admitting
j.writer_authorized=lambda:True;j.require_writer_authority()
j.read_only=True;reject(j.require_writer_authority)
reject(lambda:Journal("local","/tmp",canonical_checkout="/tmp/canonical"))
reject(lambda:Journal("local","/tmp",canonical_remote="https://unrelated.invalid/chain.git",read_only=True))
assert not calls
try:Journal("local","/tmp",canonical_checkout="/tmp/canonical",writer_authorized=lambda:False)
except StopIteration:pass
assert calls[0][0]==["remote","get-url","origin"] and calls[1][0][-2:]==["origin","refs/heads/mainnet-transactions-v1"] and calls[1][1]==pathlib.Path("/tmp/canonical").resolve()
print("PASS: canonical checkout required, no standby writes/replay/push, loss/error of native authority fails closed, correct canonical fetch target.")

import importlib.util
spec=importlib.util.spec_from_file_location("authority",p.with_name("native-writer-authority-v1.py"))
authority=importlib.util.module_from_spec(spec);spec.loader.exec_module(authority)
class Response:
    def __init__(self,status):self.status=status
    def __enter__(self):return self
    def __exit__(self,*a):pass
def opener(status):
    return types.SimpleNamespace(open=lambda *a,**k:Response(status))
authority.urllib.request.build_opener=lambda *a:opener(200)
assert authority.chosen_locally()
authority.urllib.request.build_opener=lambda *a:opener(503)
assert not authority.chosen_locally()
authority.urllib.request.build_opener=lambda *a:(_ for _ in ()).throw(OSError())
assert not authority.chosen_locally() and not authority.chosen_locally(1234)
print("PASS: chosen-health probe fails closed for non-selected, unavailable or unexpected port.")
