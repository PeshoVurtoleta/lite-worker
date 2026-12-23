import re,sys,collections
# readings with no number / all readings, per job, and per cell. n readings = n-1 with none, + 1 if verdict inconclusive
job=collections.defaultdict(lambda:[0,0]); cell=collections.defaultdict(lambda:[0,0]); per=[]
for f in sys.argv[1:]:
    for L in open(f,encoding='utf8',errors='replace'):
        p=L.split('\t')
        if len(p)<3: continue
        j=p[0].replace('test (','').replace('-latest, node',' ').strip(')'); t=p[2]
        m=re.search(r'(M9 L9 [a-z /]+|M9 GC box under L9.s gate|T6 (?:transfer|shared)|T3 T6-real\(shared\)|T9 T6 [\w /]+control): .*?B/op.*?verdict=(\S+).*? n=([\d/]+)',t)
        if not m: continue
        for i,(v,n) in enumerate(zip(m[2].split('/'),m[3].split('/'))):
            n=int(n); none=n-1+(v=='inconclusive')
            for d,k in((job,j),(cell,(m[1],i))): d[k][0]+=none; d[k][1]+=n
            if none: per.append((f[:11],j,m[1],i,n,v))
for k,v in sorted(job.items()): print(k,*v)
print()
for k,v in sorted(cell.items()):
    if v[0]: print(k,*v)
print()
for x in per: print(*x)
