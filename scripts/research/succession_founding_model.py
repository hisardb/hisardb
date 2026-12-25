"""Model of the founding of a range (ADR 0014 decision 4, M2B-01): can two different sets of voters start?

IDs and confirmations may arrive at any later time, and a disk can be lost at any point; its voter then has a new ID.
Written by the independent review. Usage: succession_founding_model.py LOST_DISKS
See docs/research/2026-12-25-membership-change.md.
"""
import sys
from collections import deque
LOSS=int(sys.argv[1]); relay=len(sys.argv)>2
# node: (inc, fixed set or None, started); drawn = all IDs so far; conf = {(id, set)} ever sent; ran = sets under which a voter ever started
init=(((0,None,False),)*3, frozenset(), frozenset(), 0)
def nxt(s):
    nodes,conf,ran,l=s
    for i,(inc,fx,st) in enumerate(nodes):
        def put(v,c=conf,r=ran,q=l): n=list(nodes); n[i]=v; return (tuple(n),c,r,q)
        if fx is None:
            j,k=[x for x in range(3) if x!=i]
            for a in range(nodes[j][0]+1):
                for b in range(nodes[k][0]+1):
                    S=[0]*3; S[i]=inc; S[j]=a; S[k]=b; yield f"{i}.{inc} fixes {S}", put((inc,tuple(S),False))
        else:
            if ((i,inc),fx) not in conf: yield f"{i}.{inc} confirms {fx}", put((inc,fx,st),conf|{((i,inc),fx)})
            if not st:
                full=all(((x,fx[x]),fx) in conf for x in range(3) if x!=i)
                if full: yield f"{i}.{inc} STARTS {fx}", put((inc,fx,True),conf,ran|{(fx,i)})
        if l<LOSS: yield f"{i}.{inc} LOSES ITS DISK", put((inc+1,None,False),conf,ran,l+1)
seen={init:None}; q=deque([init]); two=None; half=None; serve=None
def path(s):
    r=[]
    while seen[s]: s,w=seen[s]; r.append(w)
    return r[::-1]
def closure(s):  # no more losses: which voters can run at the end under one set
    best=0; vis={s}; st=[s]
    while st:
        x=st.pop(); best=max(best,max([sum(1 for n in x[0] if n[2] and n[1]==f) for f in {n[1] for n in x[0]}]))
        if best>=2: return best
        for w,t in nxt(x):
            if 'LOSES' in w or t in vis: continue
            vis.add(t); st.append(t)
    return best
while q:
    s=q.popleft()
    sets={f for f,_ in s[2]}
    if len(sets)>1 and two is None:
        two=path(s)
        lost={w[0] for w in two if 'LOSES' in w}; print("two sets started, disks lost of nodes",sorted(lost),two)
    if len(sets)>1:
        p=path(s); assert {w[0] for w in p if 'LOSES' in w}=={'0','1','2'},p
    if half is None and s[2] and closure(s)<2: half=path(s)
    if serve is None and {i for f,i in s[2] if f==(0,0,0)}>={0,1} and s[0][0][2] and s[0][1][2] and s[0][2][0]>0: serve=path(s)
    for w,t in nxt(s):
        if t not in seen: seen[t]=(s,w); q.append(t)
print("losses",LOSS,"states",len(seen)); print("started but can never get two running:",half); print("two run, the third is empty and cannot finish:",serve)
