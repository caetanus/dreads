#!/usr/bin/env python3
"""What the stream groups have pending is the same on every raft node, also on one rebuilt
from a snapshot and on one that replays its log.

    python3 test/raft_streams.py BIN SCRATCH [PORT] [SHARDS]

Claims depend on how long an entry has been waiting: each node must see the time of the log.
Uses PORT..PORT+2 and +100.
"""
import sys, os, time
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_tx.py")).read().split("def state(")[0])
PORT=int(sys.argv[3]) if len(sys.argv)>3 else 22300; SH=sys.argv[4] if len(sys.argv)>4 else "4"; ports=[PORT,PORT+1,PORT+2]
def up(i):
    d=os.path.join(BASE,"rstr-%d"%ports[i]); os.makedirs(d,exist_ok=True)
    peers=",".join("%d@127.0.0.1:%d"%(j+1,q+100) for j,q in enumerate(ports) if j!=i)
    return subprocess.Popen([BIN,"--port",str(ports[i]),"--shards",SH,"--dir",d,"--raft-node-id",str(i+1),"--raft-port",str(ports[i]+100),"--raft-peers",peers],stdout=open(d+"/log","a"),stderr=subprocess.STDOUT)
for p in ports: shutil.rmtree(os.path.join(BASE,"rstr-%d"%p),ignore_errors=True)
ps=[up(i) for i in range(3)]; K=range(12)
def work(c,lo):
    for k in K:
        s="s%d"%k
        for i in range(lo,lo+20): c("XADD",s,"%d-1"%i,"f",i)
        c("XGROUP","CREATE",s,"g","0"); c("XREADGROUP","GROUP","g","a","COUNT",15,"STREAMS",s,">")
    time.sleep(.12)
    for k in K:  # some of these find entries old enough, some do not
        s="s%d"%k
        c("XREADGROUP","GROUP","g","b","COUNT",3,"STREAMS",s,">"); c("XCLAIM",s,"g","c",100,*["%d-1"%i for i in range(lo,lo+20,2)])
        c("XAUTOCLAIM",s,"g","d",100+k,0,"COUNT",4); c("XACK",s,"g","%d-1"%(lo+3)); c("XDEL",s,"%d-1"%(lo+5),"%d-1"%(lo+6)); c("XACKDEL",s,"g",("KEEPREF","DELREF","ACKED")[k%3],"IDS",2,"%d-1"%(lo+4),"%d-1"%(lo+5)); c("XDELEX",s,("KEEPREF","DELREF","ACKED")[k%3],"IDS",2,"%d-1"%(lo+7),"%d-1"%(lo+3))
def state(p):
    c=C(p); out=[]
    for k in K:
        s="s%d"%k; t=time.time()*1000
        out.append(([(e[0],e[1],e[3],t-int(str(e[2]).strip("b:'"))) for e in c("XPENDING",s,"g","-","+",999)],c("XINFO","GROUPS",s),c("XRANGE",s,"-","+")))
    return out
def differ(what):
    s=[state(p) for p in ports]; n=0
    for a in s[1:]:
        for x,y in zip(s[0],a): n+= x[1:]!=y[1:] or [e[:3] for e in x[0]]!=[e[:3] for e in y[0]] or any(abs(e[3]-f[3])>60 for e,f in zip(x[0],y[0]))
    empty=not all(x[0] for x in s[0]); print("FAIL" if n or empty else "ok  ",SH,"shard(s),",what+": %d of %d streams differ%s"%(n,2*len(K),", none pending" if empty else "")); return n or empty
try:
    lead=leader(ports); work(C(lead),1); time.sleep(.5); rc=differ("as applied")
    v=[i for i in range(3) if ports[i]!=lead]
    C(ports[v[0]])("RAFT","COMPACT"); time.sleep(.5)
    for i in v:  # one comes back from its snapshot, one from its log; one at a time
        ps[i].kill(); ps[i].wait(); ps[i]=up(i); leader(ports); time.sleep(1)
    rc|=differ("from snapshot and from log"); work(C(leader(ports)),100); time.sleep(.6); rc|=differ("after more claims")
finally:
    [p.kill() for p in ps]
sys.exit(rc)
