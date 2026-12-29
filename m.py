""
import sys, collections, time
from typing import NamedTuple, Optional, Tuple

class Hour(NamedTuple):
    ph: str; over: bool; timer: bool; proof: Tuple[int, int]; ep: int
class End(NamedTuple):

    since: int; ans: int; key: Tuple[int, int]; early: str = ""; heard: bool = False; kind: str = "s104"; done: str = ""
class St(NamedTuple):

    w: Optional[Hour] = Hour("A", False, True, (1, 1), 1); ans: int = 0; saved: int = 0; turnf: bool = True; comp: bool = True
    owed: bool = False; looking: bool = False; ep: int = 1
    own: Tuple[int, int] = (1, 1); resv: bool = False; rr: int = 0; away: bool = False; pend: str = ""
    settle: Optional[End] = None; fin: str = ""; since: int = -1; ends: Tuple = (); taken: bool = False; held: bool = False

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

    def look(s, x, i): return x._replace(looks=tuple(sorted(x.looks + ((i, 0, 0),))))
    def check(s, x): return x._replace(chk=x.chk + (("s135", x.w.proof, None, False, x.w.ep),))
    def expired(s, x, ep, met=False):
        if x.w and x.w.ep == ep and x.w.ph == "A" and not x.settle and s.alive(x): x = s.check(x._replace(w=x.w._replace(ph="C", proof=x.own)))
        return s.then(x, "s109") if met else x
    def notify(s, x):
        if x.w.ph == "D": return x._replace(w=x.w._replace(ph="C")), True
        return (x._replace(w=x.w._replace(ph="G")), False) if x.w.ph == "C" else (x, False)
    def question(s, x):
        if s.on("s134"): return s.ask(x)
        if x.pend or not x.w or not s.alive(x): return x
        x, got = s.notify(x)
        if not got: return x
        x = x._replace(w=x.w._replace(ph="A"))
        return s.look(x, x.ans) if x.w.over and x.ans else s.then(x, "s111", x.w.ep, False)
    def ask(s, x):
        if not s.alive(x): return x
        if x.owed and not x.looking: x = s.look(x, x.ans)._replace(looking=True)
        if x.settle or x.pend: return x
        w = x.w
        if not w or not w.over: return x
        if w.ph == "C": x = x._replace(w=w._replace(ph="G"))
        return s.check(x._replace(w=w._replace(ph="C", proof=x.own))) if w.ph in "AD" and not x.owed else x
    def notice(s, x, line): return s.then(x, "s109") if line in s.r else x
    def is_open(s, x):
        w = x.w
        if not w: return s.on("s081") and x.settle is not None
        p = (w.proof[0], x.own[1]) if w.ph == "A" and x.own[1] == x.own[0] == x.rr else w.proof
        return p == x.own and x.comp and x.turnf
    def holds(s, x): return s.is_open(x) and x.life == x.own[1]
    def own_end(s, x, i, answered):
        x = x._replace(ans=i if answered and x.turnf else 0, again=0, judged=False, told=i)
        if s.on("s134"):
            if not s.alive(x): return x, False
            w = x.w
            if w and s.is_open(x) and x.life == x.own[1]: x = x._replace(w=w._replace(proof=x.own))
            return s.ask(x._replace(owed=x.ans > 0, looking=False)), False
        if answered: x = s.look(x, i)
        if not s.alive(x): return x, False
        w = x.w; opened = s.is_open(x)
        if s.on("s092"):
            if w:
                if w.over or w.ph != "A": w = w._replace(over=x.ans > 0, ph=w.ph if w.ph in "CG" else "A" if x.ans else "D")
                if opened and x.life == x.own[1]: w = w._replace(proof=x.own)
            return x._replace(w=w), True
        if not w or x.life != x.own[1]: return x, False
        if opened: w = w._replace(proof=x.own); x = x._replace(w=w)
        if w.proof != x.own: return x, False
        if s.on("s133"):
            if w.over and w.ph == "A" or w.ph == "D": x = x._replace(w=w._replace(over=answered, ph="A" if answered else "D"))
        elif answered and w.ph == "D": return x, False
        x, got = s.notify(x)
        return (s.check(x) if got else x), False
    def reconcile(s, x):
        if s.on("s134") and s.on("s089"): x = s.ask(x)
        if x.away or x.settle or x.pend or x.w or x.resv or not x.comp or not s.alive(x): return x
        return x._replace(comp=False, settle=End(x.since if x.since >= 0 else x.n, x.saved, x.own, "s121" if x.judged else "W5" if x.told != x.n else ""))
    def finish(s, x, kind):
        if x.fin != kind: s.bad.append("s001")
        return x._replace(ends=x.ends + (kind,), w=None, settle=None, held=False, owed=False)
    def drop(s, x): return x._replace(w=None) if "s049" not in s.r and x.w and x.w.ph in "CGD" else x
    def new_hour(s, x): return x._replace(ep=x.ep + 1, w=Hour("A", False, True, x.own, x.ep + 1))
    def leave(s, x, i, store, native):
        w = x.w; ep = x.chk[i][4]; x = x._replace(chk=x.chk[:i] + x.chk[i + 1:])
        if not w or w.ph == "A" or w.ep != ep: return x
        if s.on("s134"):
            met = w.ph == "G"; x = x._replace(w=w._replace(ph="D") if store else None)
            return s.ask(x) if met else x
        if w.ph == "G" and s.on("s092"): x = x._replace(w=w._replace(ph="D") if store else None); return s.then(x, "s109")
        if w.ph == "G" and (s.on("s132") or w.proof == x.own): return s.check(x._replace(w=w._replace(ph="C", proof=x.own)))
        return x._replace(w=w._replace(ph="D") if store and (s.on("s132") or native) else None)

    def steps(s, x):
        o = []; live = x.slot in "LZ"; add = lambda n, y: o.append((n, y)); busy = any(c[0] == "s127" for c in x.chk)
        for i, (st, proof, seen, refused, ep) in enumerate(x.chk):
            put = lambda *c: x._replace(chk=x.chk[:i] + x.chk[i + 1:] + (c,)); rest = x._replace(chk=x.chk[:i] + x.chk[i + 1:])
            if st == "s135": add("s046", put("s126", proof, x.slot == "N", refused, ep)); continue
            if st == "s126": add("s083", put("act", proof, (seen and x.slot in "NO", x.key, x.mark, x.res, x.fence), refused, ep)); continue
            good = x.key == proof and not (x.mark or x.res or x.fence) and (not x.fin or s.on("s095"))
            again = put("s135", proof, None, True, ep)
            if st == "s127":
                add(*(("s045", s.timeout(rest, True, ep)) if good else ("s035", again))); continue
            cold, key, mark, res, fence = seen; mine = live and x.life == proof[1]
            ready = not mark and not res and key == proof and not fence and not refused
            if ready and mine:
                if x.hook or x.slot == "Z" or busy: continue
                met = s.on("s033") and x.w and x.w.ph == "G"
                add(*(("s020", again) if x.turn or met else ("s034", put("s127", proof, None, refused, ep))))
            elif ready and cold and x.slot == "N":
                add(*(("s016", s.timeout(rest, False, ep)) if good else ("s035", again)))
            else: add("s074", s.leave(x, i, s.alive(x), mine and (fence or refused or res)))
        for i, (idx, st, word) in enumerate(x.looks):
            rest = x.looks[:i] + x.looks[i + 1:]; to = lambda k, n=0: x._replace(looks=tuple(sorted(rest + ((idx, k, n),))))
            if st == 0:
                if x.slot not in "OZ" or not (s.on("s133") or s.on("s134")): add("s086", to(1))
            elif st == 1:
                if not (live and (x.hook or busy)): add("s039", to(2, x.n - x.turn if s.on("s069") else 0))
            else: add("s088", s.acts(x._replace(looks=rest), idx, word))
        for i, t in enumerate(x.go):
            y = x._replace(go=x.go[:i] + x.go[i + 1:])
            if t[0] == "s109": add("s094", s.question(y))
            elif t[0] == "s111": add("s073", s.expired(y, t[1], t[2]))
            elif t[0] == "s120": s.claims(y, add)
            elif t[0] == "s130": add("s004", s.hour(y, t[1]))
            else: add("s021", s.back(y))
        if x.settle: s.stores(x, add)
        if x.hook and not x.close and not busy:
            if x.hook[0] == "2": add("s094", s.question(x._replace(hook=None)))
            else:
                y, second = s.own_end(x._replace(hook=None), *x.hook); add("s031", y._replace(hook=("2",)) if second else y)
        if x.close == 1 and not busy: add("s070", s.closed(x))
        if x.close == 2: add("s077", s.notice(s.drop(x._replace(slot="N", close=0, life=0)), "s098"))
        if x.endev:
            kind, meant = x.endev; y = x._replace(endev=())
            if x.pend != kind: add("s017", y)
            else: y = y._replace(pend=""); add("s017", y._replace(settle=End(x.n, 0, x.own, "", False, kind)) if s.alive(y) and not y.settle else y)
        if x.abort: add("s012", s.notice(x._replace(abort=False, mark=False), "s043"))
        if x.undo == 1 and not (x.mark or x.fence or x.op): add("s013", x._replace(undo=2, key=(x.key[0] + 1, x.key[1]), res=False))
        if x.undo == 2: add("s028", s.undone(x))
        if x.title: add("s075", s.notice(x._replace(title=False, slot="N"), "s097"))
        if x.op: s.opens(x, add)
        return o
    def acts(s, x, idx, word):
        live = x.slot in "LZ"; w = x.w; inside = x.slot in "OZ" or x.away
        if s.on("s134"): return s.decides(x, idx, word, live, inside)
        if not s.alive(x): return x
        if live and not x.turn and not x.settle and x.ans == idx and x.comp:
            free = not w or w.ph == "A" or w.ph == "D" and "s133" not in s.r
            if free and x.job: x = s.new_hour(x)._replace(again=x.again + (w is not None and not w.timer), saved=idx, judged=True) if w else x
            elif not x.job:
                x = s.reconcile(x._replace(w=None if free else w, saved=idx))
                if not x.settle: x = x._replace(w=w)
        if live and x.turn or x.ans != idx or x.settle or not x.w: return x
        if "s133" not in s.r: x, got = s.notify(x); return s.check(x) if got else x
        return s.then(x, "s111", x.w.ep, inside and s.on("s092")) if x.w.over else x
    def decides(s, x, idx, word, live, inside):
        if not s.alive(x) or not x.looking or x.ans != idx: return x
        x = x._replace(owed=False, looking=False); again = True
        if live and not x.turn and not inside and not x.settle and x.comp:
            w = x.w; free = w if w and w.ph in "AD" else None; again = w is not None and not free
            x = x._replace(saved=idx, since=word if s.on("s069") else -1, w=None if free else w)
            if not x.job: x = s.reconcile(x)
            elif free: x = s.new_hour(x)._replace(judged=True, again=x.again + (not free.timer))
            if not x.settle: x = x._replace(w=x.w or free); again = again or not x.job
        if again and not inside and not (live and x.turn) and not (x.resv and s.on("s065")): x = s.ask(x)
        return x._replace(owed=True) if again else x
    def stores(s, x, add):
        e = x.settle; to = lambda **k: x._replace(settle=e._replace(**k)); blocked = x.mark or x.res or x.fence or x.undo; one = s.on("s069")
        if e.done: add("s084", s.finish(x, e.done))
        elif x.fin and not s.on("s095"): add("s010", to(kind="s106", done=x.fin))
        elif e.heard and x.gone and s.on("s015"): add("s032", x._replace(settle=End(x.n, 0, x.own, "", False, "s113")))
        elif not e.heard and (x.key != e.key or x.mark or x.res) or e.heard and x.gone or e.kind != "s104" and x.fence:
            if not blocked: add("s002", to(since=e.since if one else x.n, key=x.key, early=e.early if x.n == e.since else "W4", heard=False))
        elif e.kind == "s104" and x.n != e.since and not e.heard: add("s006", to(heard=True))
        elif e.heard:
            y = s.new_hour(x._replace(settle=None, comp=x.turnf, saved=0, since=-1))
            if s.on("s134"): y = s.ask(y)
            elif x.slot == "L" and not x.turn and y.ans: y = s.look(y, y.ans)
            add("s060", y)
        else:
            k = e.kind if e.kind != "s104" else "s058" if e.early == "s121" else "s104" if e.ans == x.n else ("s026 " + e.early).strip()
            add("s071", x._replace(fin=x.fin or k, settle=e._replace(done=k)))
    def closed(s, x):
        cut = x.pend or ("s099" if x.turn else "")
        y = s.drop(x._replace(close=2, turn=False, fence=False, job=False, follow=False, held=False, pend=""))
        if cut and s.on("s038"): y = y._replace(owed=False, looking=False)
        if cut: return y._replace(gone=cut == "s113", pend=cut if s.alive(x) else "", endev=(cut, True), hook=None)
        if not x.hook: return y
        if x.hook[0] == "2": return s.then(y._replace(hook=None), "s109")
        z, second = s.own_end(y._replace(hook=None), *x.hook); return s.then(z, "s109") if second else z
    def undone(s, x):
        old = x.own; x = s.then(x._replace(undo=0), "s136")
        if not s.alive(x): return x
        x = x._replace(own=x.key); w = x.w; same = w and w.proof == old
        if same and (s.on("s092") or s.on("s134") or s.on("s047") or w.ph == "A" or old[1] == x.own[1]): w = w._replace(proof=x.own); x = x._replace(w=w)
        else: same = False
        if s.on("s092"): return s.notice(x, "s047")
        if s.on("s134"): return s.ask(x) if s.on("s047") else x
        if same: x, got = s.notify(x); return s.check(x) if got else x
        return x
    def claims(s, x, add):
        if x.own != x.key or x.mark or x.fence or x.settle: add("s022", s.then(x, "s136")); return
        if x.op or x.title or x.close: return
        y = x._replace(res=True, key=(x.key[0] + 1, x.key[1]))
        if x.gone: add("s000", y._replace(op=("s112", 9, False))); return
        add("s041", y._replace(op=("s112", 6, False)) if x.slot == "L" else y._replace(slot="O", away=True, turnf=x.comp, pend="", op=("s112", 1, True)))
    def back(s, x):
        x = x._replace(resv=False)
        return s.reconcile(x)
    def opens(s, x, add):
        kind, st, here = x.op; to = lambda y, k: y._replace(op=(kind, k, here))
        fail = lambda mark: s.notice(x._replace(op=(kind, 9, here), abort=x.abort or mark, slot="N"), "s097")
        if st == 1: add("s042", to(x._replace(key=(x.key[0] + 1, x.key[1]), mark=True), 2))
        elif st == 2:
            y = x._replace(rr=x.key[0])
            if x.own == (x.key[0] - 1, x.key[1]) and s.alive(x):
                y = y._replace(own=x.key)
                if x.w and s.is_open(x): y = y._replace(w=x.w._replace(proof=x.key))
            add("s027", to(y, 3))
        elif st == 3: add("s008", fail(True)); add("s051", to(x._replace(key=(x.key[0], x.key[0]), mark=False, gone=False), 4))
        elif st == 4: add("s011", s.notice(to(x._replace(own=x.key) if x.own[0] == x.key[0] else x, 5), "s043"))
        elif st == 5: add("s037", fail(False)); add("s061", to(x._replace(slot="L", life=x.key[1]), 6))
        elif st == 6 and kind == "s112":
            if not x.turn and not x.hook: add("s040", x._replace(op=None, taken=True, w=None, away=False, owed=False))
            add("s050", to(x._replace(undo=1), 7))
        elif st in (6, 7): add("s052", s.notice(to(x, 8 if st == 6 else 9), "s102"))
        else:
            y = x._replace(op=None, undo=1 if kind == "s112" and not x.undo and x.resv and st == 9 and not any(t[0] == "s136" for t in x.go) else x.undo)
            if here and x.away:
                y = s.reconcile(y._replace(away=False)); y = s.notice(y, "s093")
            add("s076", y)
    def timeout(s, x, live, ep):
        if live and x.clean: s.bad.append("s107 5a" if not x.turnf else "s107 Q1" if x.late == x.n else "s107")
        x = x._replace(fin="s106")
        return s.hour(x, ep) if live else s.then(x, "s130", ep)
    def hour(s, x, ep):
        return x._replace(settle=End(0, 0, x.key, "", False, "s106", "s106")) if (s.alive(x) or s.on("s090")) and not x.settle and x.ep == ep else x

    def events(s, x):
        o = []; add = lambda n, y: o.append((n, y)); idle = not x.op and not x.title and not x.close; busy = any(c[0] == "s127" for c in x.chk)
        if x.w and x.w.timer:
            y = x._replace(w=x.w._replace(timer=False))
            if s.on("s134"):
                y = y._replace(w=y.w._replace(over=True)); add(H, s.ask(y._replace(owed=False, looking=False, late=y.ans) if y.looking and "s019" not in s.r else y))
            else: add(H, s.expired(y, x.w.ep))
        if x.slot in "LZ" and x.close != 2 and not x.hook and not busy:
            if not x.turn: add(O, x._replace(turn=True, fence=True, n=x.n + 1, clean=False, follow=False, held=False))
            else:
                e = x._replace(turn=False, fence=False)
                add(A, e._replace(hook=(x.n, True), clean=not x.job)); add(N, e._replace(hook=(x.n, False)))
                if not x.close and not x.job: add(J, e._replace(hook=(x.n, True), job=True, follow=True, held=s.holds(x)))
        if x.job and not x.close: add(G, x._replace(job=False))
        if x.close == 1 and not x.pend and not busy: add(F, s.notice(x._replace(slot="L", close=0), "s057"))
        if x.slot == "L" and idle:
            if x.follow and not x.job and not x.held and not x.turn and s.alive(x): s.bad.append("s030")
            add(P, x._replace(slot="Z", close=1)); add("s114", x._replace(slot="Z", close=1, pend="s113"))
            if not (x.hook or x.resv or x.undo or x.settle or x.pend) and x.own == x.key and s.alive(x):
                add(M, s.then(x._replace(resv=True), "s120"))
        if x.slot == "N" and idle and not x.mark and not x.undo and x.endev[:1] != ("s113",):
            add(T, x._replace(slot="O", title=True))
            if x.gone and x.settle: return o
            y = x._replace(slot="O", away=True, turnf=x.comp or s.on("s056") and x.settle is not None and x.turnf)
            add(R, y._replace(op=("s118", 1, True)))
            if not (x.settle or x.resv or x.pend) and x.own == x.key and s.alive(x):
                add(MO, s.then(x._replace(resv=True), "s120"))
                add(PL, x._replace(slot="O", op=("s124", 1, False)))
        if x.op and x.op[0] == "s118" and x.op[2] and x.op[1] < 8: add(L, s.notice(s.reconcile(x._replace(op=(x.op[0], x.op[1], False), away=False)), "s093"))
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
            if len(x.ends) > 1: note("s110")
            if x.again > 1: note("s059"); continue
            for e in ("s026", "s026 W4", "s026 W5", "s058"):
                if e in x.ends: note(e)
            if not s.alive(x) and not (x.settle or x.chk or x.endev or any(g[0] == "s130" for g in x.go)): continue
            nxt = [(n, y, left) for n, y in s.steps(x) if y != x]
            if not nxt and s.alive(x) and not x.turn:
                if not (x.w and x.w.timer): note("s117")
                elif x.clean and x.slot == "L" and not x.job: note("s009" + (" 5a" if not x.turnf else ""))
            for b in s.bad: note(b, "s045")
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
O, A, N, J, G, P, R, H, L, T = "s063", "s078", "s064", "s048", "s080", "s067", "s108", "s072", "s068", "s054"
F = "s079"
M, MO, PL = "s103", "s062", "s055"
H63 = frozenset(); C57 = frozenset({"s133"})
X59 = C57 | {"s132", "s081", "s049", "s098", "s093", "s097", "s043", "s047"}
DFE = X59 - {"s093"} | {"s092", "s102", "s033"}
HEAD = frozenset({"s134", "s081", "s049", "s098", "s097", "s102", "s043", "s047", "s033", "s089", "s065"})
OWED = HEAD | {"s057"}
ONE = OWED | {"s069"}
STOPS = ONE | {"s015"}
KEEPS = STOPS | {"s056"}
NEW = KEEPS | {"s038"}
