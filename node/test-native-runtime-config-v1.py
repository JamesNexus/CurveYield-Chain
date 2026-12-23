"""Offline runtime configuration regression with mocked Docker, no real keys or network."""
import ast,copy,hashlib,json,pathlib,tempfile,types,importlib.util
from pathlib import Path
root=Path(__file__).parent
spec=importlib.util.spec_from_file_location("roles",root/"native-ha-roles-v1.py")
roles=importlib.util.module_from_spec(spec);spec.loader.exec_module(roles)
base={"node":{"sequencer":False,"delayed-sequencer":{"enable":False},"batch-poster":{"enable":False,"data-poster":{}},"staker":{"enable":False}},"execution":{"sequencer":{"enable":False}},"persistent":{},"chain":{},"http":{}}
def exercise(name,backup=False):
    path=root/"mainnet-handoff-v3.py"
    fn=next(x for x in ast.parse(path.read_text()).body if isinstance(x,ast.FunctionDef) and x.name=="runtime")
    with tempfile.TemporaryDirectory() as temp:
        st=Path(temp);bin=st/"nitro-genesis-fixed";bin.write_bytes(b"synthetic")
        env={"CURVEYIELD_NATIVE_HA_MODE":"1","SEQUENCER_LIST":"rediss://example.invalid","NODE_PRODUCTION_SIGNER":"synthetic-poster","MAINNET_VALIDATOR_KEY":"synthetic-validator"}
        if backup:
            env.pop("NODE_PRODUCTION_SIGNER");env.pop("MAINNET_VALIDATOR_KEY")
        h=types.SimpleNamespace(DB=st/"db",NODE="mock-nitro",shell=lambda *a:None)
        ns={"heartbeat_stage":lambda *a:None,"copy":copy,"BASE":base,"STATE":st,"json":json,"os":types.SimpleNamespace(environ=env),"HERE":root,"h":h,"info":{},"c":{"infrastructure":{"hosting":{"productionRuntime":{"validatorGenesisFix":{"artifact":{"binarySha256":hashlib.sha256(b"synthetic").hexdigest()}}}}}},
            "NITRO_IMAGE":"pinned-mock","subprocess":types.SimpleNamespace(run=lambda *a,**kw:types.SimpleNamespace(returncode=0),DEVNULL=None),
            "hashlib":hashlib,"load_module":lambda *a:roles,"Account":types.SimpleNamespace(from_key=lambda k:types.SimpleNamespace(address=k)),
            "poster":"synthetic-poster","validator":"synthetic-validator","BACKUP_OBSERVER":False,"BACKUP_HA":backup}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),str(path),"exec"),ns)
        f=ns["runtime"]
        if backup:
            f(coordinated_backup=True)
            x=json.loads((st/"observer.json").read_text())
            assert x["node"]["sequencer"] and x["node"]["seq-coordinator"]["enable"] and x["node"]["seq-coordinator"]["my-url"].startswith("https://backup-origin.")
            assert not x["node"]["batch-poster"]["enable"] and not x["node"]["staker"]["enable"]
            assert "parent-chain-wallet" not in x["node"]["batch-poster"]
            try:f(active=True)
            except SystemExit:pass
            else:raise AssertionError("backup parent signer role accepted")
        else:
            f(active=True)
            x=json.loads((st/"active.json").read_text())
            assert x["node"]["sequencer"] and x["node"]["seq-coordinator"]["enable"]
            assert not x["node"]["batch-poster"]["enable"]
            f(active=True,flush=True)
            x=json.loads((st/"active.json").read_text())
            assert not x["node"]["sequencer"] and not x["execution"]["sequencer"]["enable"] and not x["node"]["delayed-sequencer"]["enable"]
            assert x["node"]["batch-poster"]["enable"] and x["node"]["seq-coordinator"]["my-url"].endswith("/batch-poster")
            assert x["node"]["batch-poster"]["data-poster"]["max-tip-cap-gwei"]==0.0001
        print("PASS",name,"runtime config isolation")
import sys
assert sys.argv[1] in ("primary","backup")
exercise(sys.argv[1],sys.argv[1]=="backup")
