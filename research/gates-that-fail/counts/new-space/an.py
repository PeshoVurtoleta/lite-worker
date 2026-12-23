import gzip,re,sys,collections
for f in sys.argv[1:]:
    iso=collections.OrderedDict()
    for l in gzip.open(f,'rt'):
        m=re.match(r'\[(\d+):(0x\w+)\]\s+(\d+) ms: (Scavenge|Mark-Compact|Minor Mark-Sweep)[^\d]*([\d.]+) \(([\d.]+)\) -> ([\d.]+) \(([\d.]+)\)',l)
        if m: iso.setdefault(m[2],[]).append((int(m[3]),m[4],float(m[5]),float(m[6]),float(m[7]),float(m[8]),'testing' in l or 'old space requested' in l))
    main=next(iter(iso)) ; g=iso[main]
    # runs of scavenges by step size (heap before - after of previous)
    out=[];prev=None
    for t,k,b,bt,a,at,forced in g:
        s='F' if forced else k[0]
        step=None if prev is None else round(b-prev,1)
        out.append((t,s,step,bt,a)); prev=a
    print('==',f,'isolates',len(iso),'main GCs',len(g)); 
    last=None;c=0
    for t,s,step,bt,a in out:
        key=(s,step if s!='F' else None,)
        if key==last: c+=1; continue
        if last: print(f'   x{c}',end='')
        print(f'\n {t}ms {s} alloc-since-last={step} committed={bt} live={a}',end=''); last=key;c=1
    print(f'   x{c}')
