import sys; sys.path.insert(0,__file__.rsplit("/",1)[0])
from m import *
name,minus,d,ev,b=sys.argv[1],sys.argv[2],int(sys.argv[3]),set(sys.argv[4].split("|")),sys.argv[5].split("|")
m=Model(OWED-{minus},ev,b).run(d,1500)
f={k:len(v) for k,v in m.faults.items() if k not in ("s083 Q1","s019 W4","s019 W5")}
print(name,"|",d,"|","|".join(b),"|",m.states,"%.0fs"%m.time,"all" if m.done else "CUT",f)
for k in f: print("  ",name,k,"|"," > ".join(min((m.path(q,m.prev,nm) for q,nm in m.faults[k][:200]),key=len)))
