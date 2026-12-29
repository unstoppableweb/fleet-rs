""
import sys; sys.path.insert(0,__file__.rsplit("/",1)[0])
from m import *
S="s114"; W="s026 "; LA="s088"; LS="s039"
N_=[("W5",W+"W5",[O,A,LS,O,A,LA],4),("s085",W+"W5",[O,A,LS,O,J,G,LA],5),("s044",W+"W5",[O,A,LS,O,N,LA],4),
("s100",W+"W4",[O,A,LA,O,S],4),("s007",W+"W4",[O,A,LA,O,J,S],5),
("s018",W+"W4",[O,A,LA,O,P,R],5),("s091",W+"W4",[O,A,LA,O,A,P,R],6)]
for n,f,st,d in N_:
    if d>5 and "s123" not in sys.argv: print(n,"| needs",d,"s087"); continue
    for r,name in ((C57,"s082"),(OWED,"s115"),(NEW,"new")):
        m=Model(r,set(st)&{O,A,N,J,G,P,R,H,S}).run(d,1500,(f,st))
        print(n,"|",name,"|",m.states,"|","s128 "+" > ".join(m.hit) if m.hit else "s105" if m.done else "CUT")
if "s123" in sys.argv:
    for r,name in ((STOPS,"s023"),(NEW,"new")):
        m=Model(r,{O,A,P,R}).run(6,1500,("s009 5a",[O,A,LA,O,A,P,R]))
        print("zz |",name,"|",m.states,"|","s128 "+" > ".join(m.hit) if m.hit else "s105" if m.done else "CUT")
