#!/usr/bin/env python3
"""SPOP takes the same members on every raft node, also on one rebuilt from a snapshot.

    python3 test/raft_spop.py BIN SCRATCH [PORT] [SHARDS]

Its sets hold the same members in another order. Uses PORT..PORT+2 and +100.
"""
import sys, os, time, signal
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_tx.py")).read().split("def state(")[0])
PORT=int(sys.argv[3]) if len(sys.argv)>3 else 20980; SH=sys.argv[4] if len(sys.argv)>4 else "4"; ports=[PORT,PORT+1,PORT+2]
def up(i):
    d=os.path.join(BASE,"spop-%d"%ports[i]); os.makedirs(d,exist_ok=True)
    peers=",".join("%d@127.0.0.1:%d"%(j+1,q+100) for j,q in enumerate(ports) if j!=i)
    return subprocess.Popen([BIN,"--port",str(ports[i]),"--shards",SH,"--dir",d,"--raft-node-id",str(i+1),"--raft-port",str(ports[i]+100),"--raft-peers",peers],stdout=open(d+"/log","a"),stderr=subprocess.STDOUT)
for p in ports: shutil.rmtree(os.path.join(BASE,"spop-%d"%p),ignore_errors=True)
ps=[up(i) for i in range(3)]
try:
    lead=leader(ports); c=C(lead)
    for k in range(20):
        c("SADD","s%d"%k,*["m%d"%i for i in range(200)]); c("SADD","i%d"%k,*range(200)); c("SREM","s%d"%k,*["m%d"%i for i in range(0,200,3)])
    time.sleep(.5); v=[i for i in range(3) if ports[i]!=lead][0]
    C(ports[v])("RAFT","COMPACT"); time.sleep(.5); ps[v].kill(); ps[v].wait(); ps[v]=up(v); leader(ports); time.sleep(1)
    lead=leader(ports); c=C(lead)
    for k in range(20): c("SPOP","s%d"%k); c("SPOP","i%d"%k,5)
    time.sleep(1)
    s=[[(sorted(C(p)("SMEMBERS",a+str(k)))) for a in "si" for k in range(20)] for p in ports]
    bad=[sum(a!=b for a,b in zip(s[v],s[i])) for i in range(3) if i!=v]
    print("FAIL" if any(bad) else "ok  ",SH,"shard(s): sets that differ from the rebuilt node's:",bad,"of 40")
    rc=any(bad)
finally:
    [p.kill() for p in ps]
sys.exit(rc)
