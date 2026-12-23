"""Offline role health and authority cases; no RPC or journal writes."""
import ast,pathlib
for name in ("current",):
    path=pathlib.Path(__file__).with_name("mainnet-journal-v1.py")
    tree=ast.parse(path.read_text())
    classes=ast.Module(body=[n for n in tree.body if isinstance(n,ast.ClassDef) and n.name in ("Journal","JournalError")],type_ignores=[])
    ns={"CHAIN":7333}
    exec(compile(classes,str(path),"exec"),ns)
    j=object.__new__(ns["Journal"])
    j.read_only=False
    j.admitting=True
    j.writer_authorized=lambda:True
    assert j.ha_status()=={"chainId":7333,"chosen":True,"journalReady":True}
    j.admitting=False
    assert j.ha_status()["journalReady"] is False
    j.admitting=True;j.writer_authorized=lambda:False
    assert j.ha_status()["chosen"] is False
    try:j.require_writer_authority()
    except ns["JournalError"]:pass
    else:raise AssertionError("unchosen writer accepted")
    assert not j.admitting
    j.writer_authorized=lambda:(_ for _ in ()).throw(OSError())
    assert j.ha_status()["chosen"] is False
    j.writer_authorized=None
    assert not j.ha_status()["chosen"]
    print("PASS",name,"chosen, unreconciled, demotion, probe failure, legacy.")
