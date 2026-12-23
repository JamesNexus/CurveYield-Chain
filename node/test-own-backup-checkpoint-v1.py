import ast,hashlib,json,os,pathlib,tempfile,types
p=pathlib.Path(__file__).with_name("mainnet-backup-ha-v1.py")
names={"verify_qualified_own","capture_own_qualified_checkpoint"}
tree=ast.parse(p.read_text());fn=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
blob=b"synthetic snapshot";sha="a"*40;genesis={"hash":"g"};block={"number":152,"hash":"h","stateRoot":"r"}
manifest={"version":1,"run":"100","configSha":sha,"chainId":7333,"parentChainId":42161,"genesis":genesis,"block":block,"sha256":hashlib.sha256(blob).hexdigest(),"bytes":len(blob)}
def case(observed=152,new_block=block):
    with tempfile.TemporaryDirectory() as temp:
        root=pathlib.Path(temp);cp={"observedLatest":observed,"block":block,"parentBatchCount":28}
        helper=types.SimpleNamespace(file_digest=lambda a:hashlib.sha256(a.read_bytes()).hexdigest())
        def capture():
            helper.SNAP.mkdir();(helper.SNAP/"snapshot.tar.gz").write_bytes(blob)
            return {**manifest,"block":new_block}
        h=types.SimpleNamespace(canonical=lambda:cp,E=root,h=helper,capture_cycle_snapshot=capture,RUN="100")
        ns={"h":h,"os":types.SimpleNamespace(environ={"GITHUB_SHA":sha}),"json":json}
        exec(compile(ast.Module(body=fn,type_ignores=[]),str(p),"exec"),ns)
        ok=ns["capture_own_qualified_checkpoint"]()
        dest=root/"backup-ha-qualified-snapshot"
        if ok:
            receipt=json.loads((dest/"qualification.json").read_text());archive=dest/"snapshot.tar.gz"
            verify=ns["verify_qualified_own"]
            assert verify(manifest,receipt,archive,"100",sha,genesis)
            assert not verify(manifest,{**receipt,"parentSigningAuthority":True},archive,"100",sha,genesis)
            assert not verify(manifest,receipt,archive,"999",sha,genesis)
            archive.write_bytes(b"corrupt")
            assert not verify(manifest,receipt,archive,"100",sha,genesis)
        else:assert not (dest/"qualification.json").exists()
        return ok
assert case() and not case(153) and not case(new_block={"number":153,"hash":"different"})
print("PASS: own published clean checkpoint qualifies, corrupt/mismatched/signed/unpublished or moving states rejected.")
