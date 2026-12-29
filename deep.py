import sys,resource; sys.path.insert(0,__file__.rsplit("/",1)[0])
from m import *
rule={"s134":OWED,"one":ONE,"s125":STOPS,"s122":KEEPS,"new":NEW,"s101":OWED|{"s095"},"s096":OWED|{"s095","s090"},"s129":HEAD,"dfe":DFE,"s131":C57}[sys.argv[1]]; d=int(sys.argv[2]); b=sys.argv[3].split("|");
only=set(sys.argv[4].split("|")) if len(sys.argv)>4 else None
m=Model(rule,only,b).run(d,1500)
print(sys.argv[1],d,"|".join(b),m.states,"%.0fs"%m.time,"all" if m.done else "CUT","%dMB"%(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>>(20 if sys.platform=="s116" else 10)),{k:len(v) for k,v in m.faults.items()})
for k,v in m.faults.items(): print("  ",k,"|"," > ".join(min((m.path(q,m.prev,nm) for q,nm in v[:300]),key=len)))
