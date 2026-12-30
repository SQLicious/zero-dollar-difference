"""Local compatibility harness for the lab. SQLite and mock models only."""
import sqlite3, json, contextlib,io
from pathlib import Path
if not __debug__:
    raise RuntimeError("Run without -O so the checks execute.")
source=(Path(__file__).parents[1]/"notebooks"/"01_investigation_lab.py").read_text(encoding="utf8")
db=sqlite3.connect(":memory:")
db.row_factory=sqlite3.Row
class Row(dict):
    def asDict(self): return dict(self)
class FakeSpark:
    def sql(self,query,args=None):
        if "ai_query" in query:
            msg=args["request"]
            assert not any(('"'+k+'"') in msg for k in ("required","bad","variant","contract","scenario","grid_failures","fixture_version"))
            if not replies: raise RuntimeError()
            self.rows=[Row(reply=replies.pop(0))]
        else:
            self.rows=[Row(r) for r in db.execute(query)]
        return self
    def collect(self):return self.rows
    def first(self):return self.rows[0]
class Widgets:
    def dropdown(self,*args):pass
    def get(self,k):return {"mode":mode,"scenario":str(case),"save":"no","model":"system.ai.gpt-oss-20b"}[k]
class DB:
    widgets=Widgets()
def exercise(m,c,answers):
    global mode,case,replies
    mode,case,replies=m,c,answers
    env={"spark":FakeSpark(),"dbutils":DB()}
    with contextlib.redirect_stdout(io.StringIO()) as out:
        exec(source,env)
    if mode=="baseline":print(out.getvalue())
    return env.get("results",[None])[0]
exercise("baseline",1,[])
exercise("ping",1,['{"ok":true}'])
probe='{"action":"probe","area":"East","day":15}'
hold='{"action":"finish","call":"HOLD","evidence":[901],"summary":"Handover error"}'
go='{"action":"finish","call":"PASS_IN_SCOPE","evidence":[101],"summary":"Clear."}'
ask='{"action":"ask","question":"Who owns open orders?"}'
for c,reps,expected,disp in [
    (2,[probe,hold],"HOLD","BLOCK_FOR_DEFECT"),
    (1,[go],"PASS_IN_SCOPE","BLOCK_FOR_DEFECT"),
    (4,[ask],"ASK","OWNER_CLARIFICATION_REQUIRED"),
    (3,[go],"PASS_IN_SCOPE","READY_FOR_HUMAN_REVIEW"),
    (5,[probe,probe],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,[hold],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,['hello'],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,[],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,[probe.replace('15','26')],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,[probe.replace('15',str(i)) for i in range(1,5)],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR"),
    (5,['{"action":"sql"}'],"INCOMPLETE","REVIEW_DISAGREEMENT_OR_ERROR")]:
    r=exercise("agent",c,reps)
    assert r['agent']['recommendation']==expected and r['disposition']==disp, r
    print("OK",c,expected,disp)

