import ast,pathlib
source=pathlib.Path(__file__).with_name("mainnet-backup-ha-v1.py")
fn=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="verify_native_catchup")
ns={};exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source),"exec"),ns);f=ns["verify_native_catchup"]
block={"number":152,"hash":"synthetic_canonical","stateRoot":"synthetic_root"};manifest={"block":block};receipt={"parentBatchCount":28}
f(manifest,receipt,{"block":{"number":200},"parentBatchCount":30},lambda n:block,lambda n:27)
f(manifest,receipt,{"block":block,"parentBatchCount":28},lambda n:block,lambda n:27)
for native,ref,batch in [({"block":{"number":151},"parentBatchCount":28},block,27),({"block":{"number":200},"parentBatchCount":27},block,26),({"block":{"number":200},"parentBatchCount":30},{**block,"hash":"wrong"},27),({"block":{"number":200},"parentBatchCount":30},block,30)]:
    try:f(manifest,receipt,native,lambda n:ref,lambda n:batch)
    except SystemExit:pass
    else:raise AssertionError("invalid canonical catch-up accepted")
print("PASS: verified older local checkpoint can catch up; wrong root, regressed head or batch and unpublished anchor refused.")
