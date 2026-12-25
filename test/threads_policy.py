#!/usr/bin/env python3
"""Functional battery for the experimental THREADS policy (--threads N).

    bin/dreads --port 17701 --threads 4 &
    python3 test/threads_policy.py 17701     # exit 0 = every check passed

FLUSHES the server it talks to. Prints one line per check.
"""
import socket,sys,time,threading
port=int(sys.argv[1]); fails=0
def enc(*a): return b"*%d\r\n"%len(a)+b"".join(b"$%d\r\n%s\r\n"%(len(x),x) for x in [y if isinstance(y,bytes) else str(y).encode() for y in a])
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",port)); s.s.settimeout(8); s.f=s.s.makefile("rb")
    def send(s,*a): s.s.sendall(enc(*a))
    def rd(s):
        l=s.f.readline(); t,v=l[:1],l[1:-2]
        if not l: raise EOFError
        if t==b":": return int(v)
        if t==b"+": return v.decode()
        if t==b"-": return "ERR:"+v.decode()
        if t==b"$":
            n=int(v)
            if n<0: return None
            d=s.f.read(n+2)[:-2]; return d.decode()
        if t==b"*": return None if int(v)<0 else [s.rd() for _ in range(int(v))]
        raise Exception(l)
    def c(s,*a): s.send(*a); return s.rd()
def ck(n,got,want):
    global fails
    ok = want(got) if callable(want) else got==want
    if not ok: fails+=1
    print(("ok   " if ok else "FAIL ")+n+("" if ok else "  got=%r"%(got,)),flush=True)
def par(fs):
    ts=[threading.Thread(target=f,daemon=True) for f in fs]; [t.start() for t in ts]; [t.join(25) for t in ts]
    return not any(t.is_alive() for t in ts)
a=C(); a.c("FLUSHALL")
ks=["k%d"%i for i in range(40)]
ck("mset",a.c("MSET",*sum([[k,"v"+k] for k in ks],[])),"OK")
ck("mget",a.c("MGET",*ks,"nope"),["v"+k for k in ks]+[None])
ck("exists",a.c("EXISTS",*ks,"nope","k1"),41); ck("touch",a.c("TOUCH",*ks),40)
ck("dbsize",a.c("DBSIZE"),40); ck("del",a.c("DEL",*ks[:20],"nope"),20); ck("unlink",a.c("UNLINK",*ks),20); ck("dbsize0",a.c("DBSIZE"),0)
a.c("LPUSH","wt","x"); ck("mget wrongtype",a.c("MGET","wt","a","b"),[None]*3)
ck("mset odd",a.c("MSET","a","1","b"),lambda r:str(r).startswith("ERR:")); ck("sinter crossslot",a.c("SINTER","a","b","c"),lambda r:"CROSSSLOT" in str(r))
# blocking, many times, across threads
bad=0
for i in range(60):
    b=C(); p=C(); b.send("BLPOP","q%d"%i,"5"); time.sleep(0.004 if i%2 else 0); p.c("RPUSH","q%d"%i,"m%d"%i)
    t=time.time(); r=b.rd()
    if r!=["q%d"%i,"m%d"%i] or time.time()-t>0.5: bad+=1
    b.s.close(); p.s.close()
ck("blpop woken x60",bad,0)
w=[C() for _ in range(8)]
def blocked():
    r=a.c("INFO","clients"); r=r if isinstance(r,str) else r.decode()
    return int(r.split("blocked_clients:")[1].split()[0])
n0=blocked(); seen=[]
for i,x in enumerate(w):  # each in line before the next one comes, however busy the machine
    x.send("BLPOP","fifo","5"); end=time.time()+3
    while blocked()<n0+i+1 and time.time()<end: time.sleep(.002)
    seen.append(blocked()-n0)
ck("blpop in line",seen,list(range(1,9)))
p=C()
for i in range(8): p.c("RPUSH","fifo",i)
ck("blpop fifo",[x.rd() for x in w],[["fifo",str(i)] for i in range(8)])
b=C(); b.send("BZPOPMIN","z","5"); time.sleep(.05); a.c("ZADD","z","1","m"); ck("bzpopmin",b.rd(),["z","m","1"])
b.send("BLMOVE","{t}s","{t}d","LEFT","RIGHT","5"); time.sleep(.05); a.c("RPUSH","{t}s","mv"); ck("blmove",b.rd(),"mv"); ck("blmove dst",a.c("LRANGE","{t}d",0,-1),["mv"])
rs=[C() for _ in range(6)]
for x in rs: x.send("XREAD","BLOCK","5000","STREAMS","st","$")
time.sleep(.1); a.c("XADD","st","1-1","f","v"); ck("xread fanout",[x.rd() for x in rs],[[["st",[["1-1",["f","v"]]]]]]*6)
t=time.time(); ck("blpop timeout",b.c("BLPOP","none","0.3"),None); ck("timeout time",time.time()-t,lambda d:.25<d<.7)
b.send("BLPOP","none","0"); time.sleep(.1)
i_=C(); i_.c("CLIENT","ID"); d=C(); did=d.c("CLIENT","ID"); d.send("BLPOP","unb","0"); time.sleep(.1)
ck("client unblock",a.c("CLIENT","UNBLOCK",did),1); ck("unblocked nil",d.rd(),None)
b.s.shutdown(2); time.sleep(.3); a.c("RPUSH","none","kept"); ck("dead waiter does not eat",a.c("LLEN","none"),1)
# producers/consumers
N=1500; got=[]; lk=threading.Lock()
def prod(i):
    def f():
        c=C()
        for j in range(N): c.c("RPUSH","work","%d-%d"%(i,j))
    return f
def cons():
    c=C()
    while True:
        r=c.c("BLPOP","work","1")
        if r is None: return
        with lk: got.append(r[1])
ck("prod/cons finished",par([prod(i) for i in range(4)]+[cons]*6),True); ck("prod/cons exact",(len(got),len(set(got))),(4*N,4*N))
# pubsub
subs=[C() for _ in range(10)]; ps=C()
for x in subs: x.c("SUBSCRIBE","ch")
ps.c("PSUBSCRIBE","c*"); ck("publish count",a.c("PUBLISH","ch","m1"),11); ck("all got",[x.rd() for x in subs],[["message","ch","m1"]]*10); ck("pattern",ps.rd(),["pmessage","c*","ch","m1"])
ck("numsub",a.c("PUBSUB","NUMSUB","ch"),["ch",10]); ck("numpat",a.c("PUBSUB","NUMPAT"),1); ck("channels",a.c("PUBSUB","CHANNELS"),["ch"])
for j in range(300): a.send("PUBLISH","ch",j)
ck("publish burst",set(a.rd() for _ in range(300)),{11}); ck("order kept",all([x.rd()[2] for _ in range(300)]==[str(j) for j in range(300)] for x in subs),True)
a.c("CONFIG","SET","notify-keyspace-events","KEA"); ev=[C() for _ in range(5)]
for x in ev: x.c("SUBSCRIBE","__keyevent@0__:set")
for i in range(20): a.c("SET","nk%d"%i,1)
ck("keyspace events",all(sorted(x.rd()[2] for _ in range(20))==sorted("nk%d"%i for i in range(20)) for x in ev),True); a.c("CONFIG","SET","notify-keyspace-events","")
# watch
bad=0
for i in range(40):
    w1=C(); o=C(); k="wk%d"%i; w1.c("WATCH",k); o.c("SET",k,"x"); w1.c("MULTI"); w1.c("SET",k,"mine"); bad+= w1.c("EXEC") is not None
ck("watch aborts x40",bad,0); w1=C(); w1.c("WATCH","free"); w1.c("MULTI"); w1.c("SET","free",1); ck("watch clean runs",w1.c("EXEC"),["OK"])
a.c("SET","cas",0); wins=[0]*6
def cas(i):
    def f():
        c=C()
        while wins[i]<150:
            c.c("WATCH","cas"); v=int(c.c("GET","cas")); c.c("MULTI"); c.c("SET","cas",v+1)
            if c.c("EXEC"): wins[i]+=1
    return f
ck("cas finished",par([cas(i) for i in range(6)]),True); ck("cas exact",a.c("GET","cas"),"900")
# mset/mget atomicity over partitions
mk=["at%d"%i for i in range(12)]; torn=[0]; stop=[0]; a.c("MSET",*sum([[k,"0"] for k in mk],[]))
def wr(i):
    def f():
        c=C()
        for j in range(1200): c.c("MSET",*sum([[k,"%d-%d"%(i,j)] for k in (mk if i%2 else mk[::-1])],[]))
    return f
def rdr():
    c=C()
    for _ in range(1500):
        if len(set(c.c("MGET",*mk)))!=1: torn[0]+=1
ck("mset/mget finished",par([wr(i) for i in range(4)]+[rdr]*3),True); ck("no torn mget",torn[0],0)
a.c("FLUSHALL")
for i in range(100): a.c("SET","i%d"%i,i)
info=a.c("INFO"); ck("info keys",[l for l in info.split("\r\n") if l.startswith("db0")],lambda r:len(r)==1 and "keys=100," in r[0])
ck("commandstats sane",[l for l in info.split("\r\n") if l.startswith("cmdstat_set:")],lambda r:len(r)==1)
cur="0"; seen=set()
while True:
    cur,x=a.c("SCAN",cur,"COUNT",50); seen|=set(x)
    if cur=="0": break
ck("scan",len(seen),100); ck("keys",len(a.c("KEYS","*")),100)
ck("eval refused",a.c("EVAL","return 1",0),lambda r:"not supported" in str(r)); ck("ft refused",a.c("FT.SEARCH","i","x"),lambda r:"not supported" in str(r))
ck("multi mixed",(a.c("MULTI"),a.c("SET","x1",1),a.c("MGET","x1","i5"),a.c("BLPOP","nil",0),a.c("EXEC"))[-1],["OK",["1","5"],None])
ck("expire",(a.c("SET","e",1,"PX",60),time.sleep(.15),a.c("GET","e"))[-1],None); ck("ping",a.c("PING"),"PONG")
print("FAILS",fails)
sys.exit(1 if fails else 0)
