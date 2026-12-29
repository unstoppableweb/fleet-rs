""
import sys,resource,collections; sys.path.insert(0,__file__.rsplit("/",1)[0])
from m import *
import m as W
name,d=sys.argv[1],int(sys.argv[2]); b=sys.argv[3].split("|") if len(sys.argv)>3 and sys.argv[3] else None; only=set(sys.argv[4].split("|")) if len(sys.argv)>4 else None
m=Model({"s131":C57,"s134":OWED,"one":ONE,"s125":STOPS,"s122":KEEPS,"new":NEW}[name],only,b).run(d,1500)
back=collections.defaultdict(list); good=[]; states={k[0] for k in m.prev}
for x in states:
    nxt=[y for _,y in m.steps(x) if y!=x]; m.bad.clear()
    if not m.alive(x) or not nxt: good.append(x); continue
    for y in nxt: back[y].append(x)
seen=set(good); todo=list(good)
while todo:
    for p in back.get(todo.pop(),()):
        if p not in seen: seen.add(p); todo.append(p)
bad=[k for k in m.prev if k[0] not in seen]
print(name,d,"|".join(b or ["all"]),"s119",len(m.prev),"all" if m.done else "CUT","%dMB"%(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>>(20 if sys.platform=="s116" else 10)),"s066",len(bad))
if bad: print("  ",min((" > ".join(m.path(k,m.prev,"")) for k in bad[:400]),key=len))
