import json,sys
B=sys.argv[1:] or ['HEAD','PARKED','E','M','N']; D={}
for b in B:
    for l in open('probe/out/%s.txt'%b):
        if '{' in l:
            br=l.split()[1]; D[b,br]=json.loads(l[l.index('{'):l.rindex('}')+1])
        elif l.strip(): print(b,l.strip()[:300])
for br in ('chromium','firefox'): print(br,[(b,D[b,br]['sha']) for b in B if (b,br) in D])
K=D[B[0],'chromium'].keys()
for k in K:
    if k=='sha': continue
    print(k)
    for b in B:
        c=D[b,'chromium'].get(k); f=D.get((b,'firefox'),{}).get(k); print('   %-7s %s%s'%(b,c,'' if c==f else '   FIREFOX '+str(f)))
