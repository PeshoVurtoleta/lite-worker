import hashlib
src=open('F/frozen/Worker-ca947a41.js').read()
def rep(s,a,b):
    assert s.count(a)==1,(s.count(a),a); return s.replace(a,b)
CATCH=("catch (e) { free.push(buf); throw e; }","catch (e) { if (buf.byteLength !== 0) free.push(buf); throw e; }")
HELLO=("        known = free.length;\n","        for (var h = free.length - 1; h >= 0; h--) if (free[h].byteLength === 0) free.splice(h, 1);\n        known = free.length;\n")
EVICT=("      if (free.length < count) free.push(ab); // returned to pool\n","      if (free.length < count) { free.push(ab); return; }\n      for (var j = 0; j < count; j++) if (free[j].byteLength === 0) { free[j] = ab; return; }\n")
SKIP=("        var buf = free.pop();\n","        var buf = free.pop();\n        while (buf.byteLength === 0) { if (free.length === 0) return false; buf = free.pop(); }\n")
# retry-purge = PLAN.md E1-E5, literal
E1=("    // and cycle back. `free` = buffers currently owned and writable.\n","    // and cycle back. `free` = buffers currently owned and writable (but see purge).\n")
E2=("    var known = count;     // buffers accounted for; === count means no question is open\n","""    var known = count;     // buffers accounted for; === count means no question is open

    // Two producers of one size on this transport (one replacing the other) pool the same
    // returned buffers. One that the other has sent since then is detached here: drop it.
    var purge = function () {
      var n = 0;
      for (var r = 0; r < free.length; r++) if (free[r].byteLength !== 0) free[n++] = free[r];
      return (free.length = n);
    };
""")
E3=("      if (free.length < count) free.push(ab); // returned to pool\n","      if (free.length < count || purge() < count) free.push(ab); // returned to pool\n")
E4=("        known = free.length;\n","        known = purge();\n")
E5=("""      produce: function (fill) {
        if (disposed || free.length === 0) return false;
        var buf = free.pop();
        try { fill(makeView(buf), buf); }
        catch (e) { free.push(buf); throw e; } // keep the pool intact on user error
""","""      produce: function produce(fill) {
        if (disposed || free.length === 0) return false;
        var buf = free.pop(), v = null;
        try { v = makeView(buf); fill(v, buf); }
        catch (e) {
          if (buf.byteLength !== 0) free.push(buf);  // keep the pool intact on user error
          else if (v === null) return produce(fill); // another producer has sent it: take the next one
          throw e;
        }
""")
V={'catch':[CATCH],'catch-hello':[CATCH,HELLO],'catch-evict':[CATCH,EVICT],'catch-hello-evict':[CATCH,HELLO,EVICT],
 'hello-evict':[HELLO,EVICT],'skip':[SKIP],'skip-hello':[SKIP,HELLO],'skip-evict':[SKIP,EVICT],'skip-hello-evict':[SKIP,HELLO,EVICT],'retry-purge':[E1,E2,E3,E4,E5]}
for n,rs in V.items():
    s=src
    for a,b in rs: s=rep(s,a,b)
    open('F/var/Worker-%s.js'%n,'w').write(s); print(n,len(s),hashlib.sha256(s.encode()).hexdigest()[:8])
