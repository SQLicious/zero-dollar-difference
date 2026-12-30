"""Case 6 of The $0 Difference. Run with python tests/case_06_approved_mid_review.py.
Synthetic sequential event simulation. No network, Databricks, or database calls.
The guarded write is a behavioral specification for a future atomic SQL update.
"""
def simulate(events, guarded):
    order = dict(status="OPEN", owner="Asha", version=1, usd=25000)
    rehearsal = None
    effects = []
    outcomes = []
    for event in events:
        if event == "read":
            rehearsal = order.copy()
        elif event == "approve":
            assert order["status"]=="OPEN"
            order.update(status="APPROVED", version=order["version"]+1)
        elif event == "apply":
            assert rehearsal is not None
            if rehearsal["status"]!="OPEN":
                outcomes.append("SKIP_CLOSED")
            elif guarded and (order["version"]!=rehearsal["version"] or order["status"]!="OPEN"):
                outcomes.append("NO_WRITE_RECHECK")
            else:
                # Both implementations preserve the total. Only the guarded version
                # checks that the approval state still matches the rehearsal.
                effects.append((order["status"],"Ben"))
                order.update(owner="Ben",version=order["version"]+1)
                outcomes.append("TRANSFER")
        else:
            raise ValueError(event)
    assert order["usd"]==25000
    defects=[]
    if any(state!="OPEN" for state,_ in effects):
        defects.append("transferred a closed order")
    if len(effects)>1:
        defects.append("duplicate transfer event")
    return (order["status"],order["owner"],len(effects)), outcomes, defects

cases = [
    ("clean transfer", ["read","apply"], ("OPEN","Ben",1)),
    ("closed before rehearsal", ["approve","read","apply"], ("APPROVED","Asha",0)),
    ("approval during review", ["read","approve","apply"], ("APPROVED","Asha",0)),
    ("delivery retry", ["read","apply","apply"], ("OPEN","Ben",1)),
]
if __name__=="__main__":
    for guarded in (False,True):
        print("Guarded transfer" if guarded else "Snapshot-only transfer")
        passed=0
        for name,events,expected in cases:
            actual,outcomes,defects=simulate(events,guarded)
            ok = actual == expected and not defects
            passed+=int(ok)
            print(" PASS" if ok else " FAIL",name,actual,outcomes,defects)
        print(f"{passed}/{len(cases)} scenarios matched the fictional policy.")
        assert passed == (4 if guarded else 2)
