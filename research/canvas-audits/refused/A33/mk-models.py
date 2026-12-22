# models M (brief), N (late flag + per-message mark + replay rules) from 7fd47700; count-checked replacements
import hashlib,sys
src=open('frozen/Worker-7fd47700.js').read()
def rep(s,a,b):
    assert s.count(a)==1,(s.count(a),a); return s.replace(a,b)
FIT="  // A message always writes (that clears), the replay only a new size.\n  function fit(d) { if (d !== kept || canvas.width !== d.w || canvas.height !== d.h) { canvas.width = d.w; canvas.height = d.h; } }\n"
def main(s,u):
    s=rep(s,"h: Math.max(1, (r.height * dpr) | 0), dpr };","h: Math.max(1, (r.height * dpr) | 0), dpr, z: 0 };")
    return rep(s,"dpr: d0.dpr, hold: false }","dpr: d0.dpr, hold: false, z: 0"+(", u: 0" if u else "")+" }")
M=main(rep(src,FIT,"  function fit() { if (!kept.z) { kept.z = 1; canvas.width = kept.w; canvas.height = kept.h; } }\n"),0)
N=main(rep(src,FIT,"  function fit(d) { if (d !== kept ? !late || !kept.z : fresh || !kept.z && (canvas.width !== d.w || canvas.height !== d.h)) { kept.z = 1; canvas.width = d.w; canvas.height = d.h; } }\n"),1)
N=rep(N,"held = false, dead = false;","held = false, dead = false, late = !!kept.canvas, fresh = false;")
N=rep(N,"    held = !!d.hold || (!canvas && held);","    fresh = !kept.u; kept.u = 1;\n    held = !!d.hold || (!canvas && held);")
N=rep(N,"if (kept.canvas) Promise","if (late) Promise")
for n,s in (('M',M),('N',N)):
    b=s.encode(); print(n,hashlib.sha256(b).hexdigest()[:8],len(b)); open('probe/builds/%s.js'%n,'wb').write(b)
