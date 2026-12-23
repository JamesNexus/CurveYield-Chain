import ast, pathlib, types, unittest
p=pathlib.Path(__file__).with_name("testnet-handoff-v11.py")
node=next(x for x in ast.parse(p.read_text()).body if isinstance(x,ast.Assert) and "CAMPAIGN" in ast.unparse(x))
code=compile(ast.Module(body=[node],type_ignores=[]),"<scoped import guard>","exec")
class Guard(unittest.TestCase):
    def query(self,repo,mode,branch,name="imported",campaign="123"):
        ns={"REPO":repo,"DRIVER_REPO":"driver","NODE_REPO":"node","CAMPAIGN":campaign,"os":types.SimpleNamespace(environ={"BACKUP_HA_CANDIDATE":mode,"GITHUB_REF_NAME":branch}),"__name__":name}
        exec(code,ns)
    def test_authorized_candidate_import(self):self.query("JamesNexus/CurveYield-Chain","1","full-backup-ha-candidate-20261223")
    def test_wrong_scope(self):
        for args in [("other","1","full-backup-ha-candidate-20261223"),("JamesNexus/CurveYield-Chain","0","full-backup-ha-candidate-20261223"),("JamesNexus/CurveYield-Chain","1","other"),("JamesNexus/CurveYield-Chain","1","full-backup-ha-candidate-20261223","__main__"),("JamesNexus/CurveYield-Chain","1","full-backup-ha-candidate-20261223","imported","invalid")]:
            with self.assertRaises(AssertionError):self.query(*args)
if __name__=="__main__":unittest.main()
