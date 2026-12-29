""
import sys, collections, time
from typing import NamedTuple, Optional, Tuple

class Hour(NamedTuple):
    ph: str; over: bool; timer: bool; proof: Tuple[int, int]; ep: int
class St(NamedTuple):

    w: Optional[Hour] = Hour("A", False, True, (1, 1), 1); ans: int = 0; saved: int = 0; turnf: bool = True; comp: bool = True
    owed: bool = False; looking: bool = False; ep: int = 1
    own: Tuple[int, int] = (1, 1); resv: bool = False; rr: int = 0; away: bool = False; pend: str = ""
    settle: Optional[Tuple] = None; ends: Tuple = (); taken: bool = False; held: bool = False

    n: int = 0; clean: bool = False; follow: bool = False; job: bool = False; again: int = 0; judged: bool = False
    late: int = 0; told: int = 0; gone: bool = False

    key: Tuple[int, int] = (1, 1); mark: bool = False; res: bool = False; fence: bool = False

    slot: str = "L"; life: int = 1; turn: bool = False; close: int = 0; hook: Optional[Tuple] = None

    op: Optional[Tuple[str, int, bool]] = None; undo: int = 0; abort: bool = False; title: bool = False
    chk: Tuple = (); looks: Tuple = (); go: Tuple = (); endev: Tuple = ()

class Model:
    def __init__(s, rule, only=None, begin=None): s.r = rule; s.bad = []; s.only = only; s.begin = begin
    def on(s, line): return line in s.r
    def alive(s, x): return not x.ends and not x.taken
    def then(s, x, *task): return x._replace(go=tuple(sorted(x.go + (task,), key=repr)))

    def look(s, x, i): return x._replace(looks=tuple(sorted(x.looks + ((i, 0),))))
    def check(s, x): return x._replace(chk=x.chk + (("s104", x.w.proof, None, False, x.w.ep),))
    def expired(s, x, ep, met=False):
        if x.w and x.w.ep == ep and x.w.ph == "A" and not x.settle and s.alive(x): x = s.check(x._replace(w=x.w._replace(ph="C", proof=x.own)))
        return s.then(x, "s085") if met else x
    def notify(s, x):
        if x.w.ph == "D": return x._replace(w=x.w._replace(ph="C")), True
        return (x._replace(w=x.w._replace(ph="G")), False) if x.w.ph == "C" else (x, False)
    def question(s, x):
        if s.on("s103"): return s.ask(x)
        if x.pend or not x.w or not s.alive(x): return x
        x, got = s.notify(x)
        if not got: return x
        x = x._replace(w=x.w._replace(ph="A"))
        return s.look(x, x.ans) if x.w.over and x.ans else s.then(x, "s087", x.w.ep, False)
    def ask(s, x):
        if not s.alive(x): return x
        if x.owed and not x.looking: x = s.look(x, x.ans)._replace(looking=True)
        if x.settle or x.pend: return x
        w = x.w
        if not w or not w.over: return x
        if w.ph == "C": x = x._replace(w=w._replace(ph="G"))
        return s.check(x._replace(w=w._replace(ph="C", proof=x.own))) if w.ph in "AD" and not x.owed else x
    def notice(s, x, line): return s.then(x, "s085") if line in s.r else x
    def is_open(s, x):
        w = x.w
        if not w: return s.on("s068") and x.settle is not None
        p = (w.proof[0], x.own[1]) if w.ph == "A" and x.own[1] == x.own[0] == x.rr else w.proof
        return p == x.own and x.comp and x.turnf
    def holds(s, x): return s.is_open(x) and x.life == x.own[1]
    def own_end(s, x, i, answered):
        x = x._replace(ans=i if answered and x.turnf else 0, again=0, judged=False, told=i)
        if s.on("s103"):
            if not s.alive(x): return x, False
            w = x.w
            if w and s.is_open(x) and x.life == x.own[1]: x = x._replace(w=w._replace(proof=x.own))
            return s.ask(x._replace(owed=x.ans > 0, looking=False)), False
        if answered: x = s.look(x, i)
        if not s.alive(x): return x, False
        w = x.w; opened = s.is_open(x)
        if s.on("s073"):
            if w:
                if w.over or w.ph != "A": w = w._replace(over=x.ans > 0, ph=w.ph if w.ph in "CG" else "A" if x.ans else "D")
                if opened and x.life == x.own[1]: w = w._replace(proof=x.own)
            return x._replace(w=w), True
        if not w or x.life != x.own[1]: return x, False
        if opened: w = w._replace(proof=x.own); x = x._replace(w=w)
        if w.proof != x.own: return x, False
        if s.on("s102"):
            if w.over and w.ph == "A" or w.ph == "D": x = x._replace(w=w._replace(over=answered, ph="A" if answered else "D"))
        elif answered and w.ph == "D": return x, False
        x, got = s.notify(x)
        return (s.check(x) if got else x), False
    def reconcile(s, x):
        if s.on("s103") and s.on("s072"): x = s.ask(x)
        if x.away or x.settle or x.pend or x.w or x.resv or not x.comp or not s.alive(x): return x
        return x._replace(comp=False, settle=(x.n, x.saved, x.own, "s095" if x.judged else "W5" if x.told != x.n else "", False))
    def finish(s, x, kind): return x._replace(ends=x.ends + (kind,), w=None, settle=None, held=False, owed=False)
    def drop(s, x): return x._replace(w=None) if "s039" not in s.r and x.w and x.w.ph in "CGD" else x
    def new_hour(s, x): return x._replace(ep=x.ep + 1, w=Hour("A", False, True, x.own, x.ep + 1))
    def leave(s, x, i, store, native):
        w = x.w; ep = x.chk[i][4]; x = x._replace(chk=x.chk[:i] + x.chk[i + 1:])
        if not w or w.ph == "A" or w.ep != ep: return x
        if s.on("s103"):
            met = w.ph == "G"; x = x._replace(w=w._replace(ph="D") if store else None)
            return s.ask(x) if met else x
        if w.ph == "G" and s.on("s073"): x = x._replace(w=w._replace(ph="D") if store else None); return s.then(x, "s085")
        if w.ph == "G" and (s.on("s101") or w.proof == x.own): return s.check(x._replace(w=w._replace(ph="C", proof=x.own)))
        return x._replace(w=w._replace(ph="D") if store and (s.on("s101") or native) else None)

    def steps(s, x):
        o = []; live = x.slot in "LZ"; add = lambda n, y: o.append((n, y)); busy = any(c[0] == "s098" for c in x.chk)
        for i, (st, proof, seen, refused, ep) in enumerate(x.chk):
            put = lambda *c: x._replace(chk=x.chk[:i] + x.chk[i + 1:] + (c,)); rest = x._replace(chk=x.chk[:i] + x.chk[i + 1:])
            if st == "s104": add("s036", put("s097", proof, x.slot == "N", refused, ep)); continue
            if st == "s097": add("s069", put("act", proof, (seen and x.slot in "NO", x.key, x.mark, x.res, x.fence), refused, ep)); continue
            good = x.key == proof and not (x.mark or x.res or x.fence)
            again = put("s104", proof, None, True, ep)
            if st == "s098":
                add(*(("s035", s.timeout(rest, True)) if good else ("s027", again))); continue
            cold, key, mark, res, fence = seen; mine = live and x.life == proof[1]
            ready = not mark and not res and key == proof and not fence and not refused
            if ready and mine:
                if x.hook or x.slot == "Z" or busy: continue
                met = s.on("s025") and x.w and x.w.ph == "G"
                add(*(("s014", again) if x.turn or met else ("s026", put("s098", proof, None, refused, ep))))
            elif ready and cold and x.slot == "N":
                add(*(("s011", s.timeout(rest, False)) if good else ("s027", again)))
            else: add("s061", s.leave(x, i, s.alive(x), mine and (fence or refused or res)))
        for i, (idx, st) in enumerate(x.looks):
            rest = x.looks[:i] + x.looks[i + 1:]; to = lambda k: x._replace(looks=tuple(sorted(rest + ((idx, k),))))
            if st == 0:
                if x.slot not in "OZ" or not (s.on("s102") or s.on("s103")): add("s070", to(1))
            elif st == 1:
                if not (live and (x.hook or busy)): add("s030", to(2))
            else: add("s071", s.acts(x._replace(looks=rest), idx))
        for i, t in enumerate(x.go):
            y = x._replace(go=x.go[:i] + x.go[i + 1:])
            if t[0] == "s085": add("s075", s.question(y))
            elif t[0] == "s087": add("s060", s.expired(y, t[1], t[2]))
            elif t[0] == "s094": s.claims(y, add)
            else: add("s015", s.back(y))
        if x.settle: s.stores(x, add)
        if x.hook and not x.close and not busy:
            if x.hook[0] == "2": add("s075", s.question(x._replace(hook=None)))
            else:
                y, second = s.own_end(x._replace(hook=None), *x.hook); add("s024", y._replace(hook=("2",)) if second else y)
        if x.close == 1 and not busy: add("s057", s.closed(x))
        if x.close == 2: add("s064", s.notice(s.drop(x._replace(slot="N", close=0, life=0)), "s077"))
        if x.endev:
            kind, meant = x.endev; y = x._replace(endev=())
            if x.pend != kind: add("s012", y)
            else: y = y._replace(pend=""); add("s012", s.finish(y, kind) if s.alive(y) and not y.settle else y)
        if x.abort: add("s008", s.notice(x._replace(abort=False, mark=False), "s034"))
        if x.undo == 1 and not (x.mark or x.fence or x.op): add("s009", x._replace(undo=2, key=(x.key[0] + 1, x.key[1]), res=False))
        if x.undo == 2: add("s021", s.undone(x))
        if x.title: add("s062", s.notice(x._replace(title=False, slot="N"), "s076"))
        if x.op: s.opens(x, add)
        return o
    def acts(s, x, idx):
        live = x.slot in "LZ"; w = x.w; inside = x.slot in "OZ" or x.away
        if s.on("s103"): return s.decides(x, idx, live, inside)
        if not s.alive(x): return x
        if live and not x.turn and not x.settle and x.ans == idx and x.comp:
            free = not w or w.ph == "A" or w.ph == "D" and "s102" not in s.r
            if free and x.job: x = s.new_hour(x)._replace(again=x.again + (w is not None and not w.timer), saved=idx, judged=True) if w else x
            elif not x.job:
                x = s.reconcile(x._replace(w=None if free else w, saved=idx))
                if not x.settle: x = x._replace(w=w)
        if live and x.turn or x.ans != idx or x.settle or not x.w: return x
        if "s102" not in s.r: x, got = s.notify(x); return s.check(x) if got else x
        return s.then(x, "s087", x.w.ep, inside and s.on("s073")) if x.w.over else x
    def decides(s, x, idx, live, inside):
        if not s.alive(x) or not x.looking or x.ans != idx: return x
        x = x._replace(owed=False, looking=False); again = True
        if live and not x.turn and not inside and not x.settle and x.comp:
            w = x.w; free = w if w and w.ph in "AD" else None; again = w is not None and not free
            x = x._replace(saved=idx, w=None if free else w)
            if not x.job: x = s.reconcile(x)
            elif free: x = s.new_hour(x)._replace(judged=True, again=x.again + (not free.timer))
            if not x.settle: x = x._replace(w=x.w or free); again = again or not x.job
        if again and not inside and not (live and x.turn) and not (x.resv and s.on("s054")): x = s.ask(x)
        return x._replace(owed=True) if again else x
    def stores(s, x, add):
        n, a, key, early, verdict = x.settle
        if not verdict and (x.key != key or x.mark or x.res) or x.n != n and x.gone:
            if not (x.mark or x.res or x.fence or x.undo): add("s001", x._replace(settle=(x.n, a, x.key, early if x.n == n else "W4", False), own=x.key))
        elif x.n != n and not verdict: add("s004", x._replace(settle=(n, a, key, early, True)))
        elif x.n != n:
            y = s.new_hour(x._replace(settle=None, comp=x.turnf, saved=0))
            if s.on("s103"): y = s.ask(y)
            elif x.slot == "L" and not x.turn and y.ans: y = s.look(y, y.ans)
            add("s049", y)
        else: add("s058", s.finish(x, "s047" if early == "s095" else "s081" if a == x.n else ("s019 " + early).strip()))
    def closed(s, x):
        cut = x.pend or ("s078" if x.turn else "")
        y = s.drop(x._replace(close=2, turn=False, fence=False, job=False, follow=False, held=False, pend=""))
        if cut: return y._replace(gone=cut == "s089", pend=cut if s.alive(x) else "", endev=(cut, True), hook=None)
        if not x.hook: return y
        if x.hook[0] == "2": return s.then(y._replace(hook=None), "s085")
        z, second = s.own_end(y._replace(hook=None), *x.hook); return s.then(z, "s085") if second else z
    def undone(s, x):
        old = x.own; x = s.then(x._replace(undo=0), "s105")
        if not s.alive(x): return x
        x = x._replace(own=x.key); w = x.w; same = w and w.proof == old
        if same and (s.on("s073") or s.on("s103") or s.on("s037") or w.ph == "A" or old[1] == x.own[1]): w = w._replace(proof=x.own); x = x._replace(w=w)
        else: same = False
        if s.on("s073"): return s.notice(x, "s037")
        if s.on("s103"): return s.ask(x) if s.on("s037") else x
        if same: x, got = s.notify(x); return s.check(x) if got else x
        return x
    def claims(s, x, add):
        if x.own != x.key or x.mark or x.fence or x.settle: add("s016", s.then(x, "s105")); return
        if x.op or x.title or x.close: return
        y = x._replace(res=True, key=(x.key[0] + 1, x.key[1]))
        if x.gone: add("s000", y._replace(op=("s088", 9, False))); return
        add("s032", y._replace(op=("s088", 6, False)) if x.slot == "L" else y._replace(slot="O", away=True, turnf=x.comp, pend="", op=("s088", 1, True)))
    def back(s, x):
        x = x._replace(resv=False)
        return s.reconcile(x)
    def opens(s, x, add):
        kind, st, here = x.op; to = lambda y, k: y._replace(op=(kind, k, here))
        fail = lambda mark: s.notice(x._replace(op=(kind, 9, here), abort=x.abort or mark, slot="N"), "s076")
        if st == 1: add("s033", to(x._replace(key=(x.key[0] + 1, x.key[1]), mark=True), 2))
        elif st == 2:
            y = x._replace(rr=x.key[0])
            if x.own == (x.key[0] - 1, x.key[1]) and s.alive(x):
                y = y._replace(own=x.key)
                if x.w and s.is_open(x): y = y._replace(w=x.w._replace(proof=x.key))
            add("s020", to(y, 3))
        elif st == 3: add("s005", fail(True)); add("s041", to(x._replace(key=(x.key[0], x.key[0]), mark=False, gone=False), 4))
        elif st == 4: add("s007", s.notice(to(x._replace(own=x.key) if x.own[0] == x.key[0] else x, 5), "s034"))
        elif st == 5: add("s029", fail(False)); add("s050", to(x._replace(slot="L", life=x.key[1]), 6))
        elif st == 6 and kind == "s088":
            if not x.turn and not x.hook: add("s031", x._replace(op=None, taken=True, w=None, away=False, owed=False))
            add("s040", to(x._replace(undo=1), 7))
        elif st in (6, 7): add("s042", s.notice(to(x, 8 if st == 6 else 9), "s079"))
        else:
            y = x._replace(op=None, undo=1 if kind == "s088" and not x.undo and x.resv and st == 9 and not any(t[0] == "s105" for t in x.go) else x.undo)
            if here and x.away:
                y = s.reconcile(y._replace(away=False)); y = s.notice(y, "s074")
            add("s063", y)
    def timeout(s, x, live):
        if live and x.clean: s.bad.append("s083 5a" if not x.turnf else "s083 Q1" if x.late == x.n else "s083")
        return s.finish(x, "s082")

    def events(s, x):
        o = []; add = lambda n, y: o.append((n, y)); idle = not x.op and not x.title and not x.close; busy = any(c[0] == "s098" for c in x.chk)
        if x.w and x.w.timer:
            y = x._replace(w=x.w._replace(timer=False))
            if s.on("s103"):
                y = y._replace(w=y.w._replace(over=True)); add(H, s.ask(y._replace(owed=False, looking=False, late=y.ans) if y.looking and "s013" not in s.r else y))
            else: add(H, s.expired(y, x.w.ep))
        if x.slot in "LZ" and x.close != 2 and not x.hook and not busy:
            if not x.turn: add(O, x._replace(turn=True, fence=True, n=x.n + 1, clean=False, follow=False, held=False))
            else:
                e = x._replace(turn=False, fence=False)
                add(A, e._replace(hook=(x.n, True), clean=not x.job)); add(N, e._replace(hook=(x.n, False)))
                if not x.close and not x.job: add(J, e._replace(hook=(x.n, True), job=True, follow=True, held=s.holds(x)))
        if x.job and not x.close: add(G, x._replace(job=False))
        if x.close == 1 and not x.pend and not busy: add(F, s.notice(x._replace(slot="L", close=0), "s046"))
        if x.slot == "L" and idle:
            if x.follow and not x.job and not x.held and not x.turn and s.alive(x): s.bad.append("s023")
            add(P, x._replace(slot="Z", close=1)); add("s090", x._replace(slot="Z", close=1, pend="s089"))
            if not (x.turn or x.hook or x.resv or x.undo or x.settle) and x.own == x.key:
                add(M, s.then(x._replace(resv=True), "s094"))
        if x.slot == "N" and idle and not x.mark and not x.undo and x.endev[:1] != ("s089",):
            add(T, x._replace(slot="O", title=True))
            y = x._replace(slot="O", away=True, turnf=x.comp)
            add(R, y._replace(op=("s093", 1, True)))
            if not (x.settle or x.resv) and x.own == x.key and s.alive(x):
                add(MO, s.then(x._replace(resv=True), "s094"))
                add(PL, x._replace(slot="O", op=("s096", 1, False)))
        if x.op and x.op[0] == "s093" and x.op[2] and x.op[1] < 8: add(L, s.notice(s.reconcile(x._replace(op=(x.op[0], x.op[1], False), away=False)), "s074"))
        return o

    def run(s, depth, seconds, want=None):
        ""
        steps = want[1] if want else ()
        first = (St(), depth, 0); prev = {first: None}; todo = collections.deque([first]); s.faults = collections.OrderedDict(); s.hit = None; t = time.time(); s.done = True
        while todo and not s.hit:
            k = todo.popleft(); x, left, i = k
            if len(prev) % 4096 < 9 and time.time() - t > seconds: s.done = False; break
            on = lambda name: i + (i < len(steps) and steps[i] == name)
            def note(kind, name=""):
                if want:
                    if kind == want[0] and on(name) == len(steps): s.hit = s.path(k, prev, name)
                else: s.faults.setdefault(kind, []).append((k, name))
            if len(x.ends) > 1: note("s086")
            if x.again > 1: note("s048"); continue
            for e in ("s019", "s019 W4", "s019 W5", "s047"):
                if e in x.ends: note(e)
            if not s.alive(x) and not x.settle: continue
            nxt = [(n, y, left) for n, y in s.steps(x)]
            if not nxt and s.alive(x) and not x.turn:
                if not (x.w and x.w.timer): note("s092")
                elif x.clean and x.slot == "L" and not x.job: note("s006" + (" 5a" if not x.turnf else ""))
            for b in s.bad: note(b, "s035")
            s.bad.clear()
            if left:
                for n, y in s.events(x):
                    if (not s.only or n in s.only) and (depth - left >= len(s.begin or ()) or n == s.begin[depth - left]): nxt.append((n, y, left - 1))
                for b in s.bad:
                    if not s.only or P in s.only: note(b, P)
                s.bad.clear()
            for n, y, l in nxt:
                kk = (y, l, on(n))
                if kk not in prev: prev[kk] = (k, n); todo.append(kk)
        s.states = len(prev); s.time = time.time() - t; s.prev = prev; return s
    def path(s, k, prev, name):
        path = [name] if name else []
        while prev[k]: k, n = prev[k]; path.append(n)
        return path[::-1]
O, A, N, J, G, P, R, H, L, T = "s052", "s065", "s053", "s038", "s067", "s055", "s084", "s059", "s056", "s044"
F = "s066"
M, MO, PL = "s080", "s051", "s045"
H63 = frozenset(); C57 = frozenset({"s102"})
X59 = C57 | {"s101", "s068", "s039", "s077", "s074", "s076", "s034", "s037"}
DFE = X59 - {"s074"} | {"s073", "s079", "s025"}
HEAD = frozenset({"s103", "s068", "s039", "s077", "s076", "s079", "s034", "s037", "s025", "s072", "s054"})
OWED = HEAD | {"s046"}
