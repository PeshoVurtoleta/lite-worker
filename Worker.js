/**
 * @zakkster/lite-worker
 * Zero-GC per-frame worker channel. Inline worker core (v1.0.0).
 *
 * Two transports on one Worker:
 *   - raw:  send()/onRaw()  -> transferable ArrayBuffers, no envelope, zero
 *           allocation in steady state. This is the 60fps hot path.
 *   - typed: post()/call()/on() -> {t,i,d} envelope for control-plane messages
 *           (init/config/request-response). Allocates only for call() bookkeeping.
 *
 * Credit: the ring of mpmc() is Dmitry Vyukov's bounded MPMC queue; his notice is below.
 *
 * @license MIT
 * @copyright Zahary Shinikchiev
 */

/*!
 * The ring of mpmc() follows Dmitry Vyukov's bounded MPMC queue: put() his enqueue(), the
 * claim step his dequeue(). His page, and the page of his license, as archived:
 * https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
 * https://web.archive.org/web/20150308122228/https://www.1024cores.net/home/code-license
 *
 * Copyright (c) 2010-2011 Dmitry Vyukov. All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are
 * permitted provided that the following conditions are met:
 *
 *    1. Redistributions of source code must retain the above copyright notice, this list
 *       of conditions and the following disclaimer.
 *
 *    2. Redistributions in binary form must reproduce the above copyright notice, this
 *       list of conditions and the following disclaimer in the documentation and/or other
 *       materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY DMITRY VYUKOV "AS IS" AND ANY EXPRESS OR IMPLIED
 * WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL DMITRY VYUKOV OR
 * CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
 * SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
 * ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING
 * NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF
 * ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 * The views and conclusions contained in the software and documentation are those of the
 * authors and should not be interpreted as representing official policies, either
 * expressed or implied, of Dmitry Vyukov.
 */

/** Package version. Kept in three-place sync with package.json and CHANGELOG.md. */
export const VERSION = "1.7.0";

// Reused across every handle: an empty transfer list. postMessage reads it
// synchronously, so a shared frozen instance is safe and allocates nothing.
const NO_TRANSFER = Object.freeze([]);

// ---------------------------------------------------------------------------
// Worker-side runtime. Serialized verbatim into the Blob. Runs inside the
// worker global scope. Defines `__ctx` and hands it to the user module fn.
// Mirrors the main-side transport: same raw/envelope discrimination, same
// scratch-object reuse so the sim thread also stays allocation-free per tick.
// ---------------------------------------------------------------------------
const WORKER_RUNTIME = `"use strict";
var __h = new Map();          // type -> Set(handler)
var __raw = new Set();        // raw buffer handlers
var __tx = { t: "", i: 0, d: null };   // scratch push/reply-less envelope
var __rp = { i: 0, d: null };          // scratch reply envelope
var __ep = { i: 0, e: null };          // scratch error-reply envelope
var __t1 = [ null ];                    // reused single-slot transfer list
var __t0 = [];                         // reused empty transfer list

function __xfer(buf, transfer) {
  if (transfer !== undefined) return transfer;
  var ab = buf instanceof ArrayBuffer ? buf
         : (ArrayBuffer.isView(buf) ? buf.buffer : null);
  // Shared memory cannot be transferred. The tag also tells it for a buffer of another realm.
  if (ab && (ab instanceof ArrayBuffer || ab[Symbol.toStringTag] !== "SharedArrayBuffer")) { __t1[0] = ab; return __t1; }
  return __t0;
}

function __post(type, data, transfer) {
  __tx.t = type; __tx.i = 0; __tx.d = data;
  try { self.postMessage(__tx, transfer || []); } finally { __tx.d = null; }
}
function __send(buf, transfer) {
  var t = __xfer(buf, transfer);
  try { self.postMessage(buf, t); } finally { __t1[0] = null; }
}
function __reply(id, data, transfer) {
  __rp.i = id; __rp.d = data;
  // No list: the reply is copied, so the worker keeps its own array.
  try { self.postMessage(__rp, transfer || []); } finally { __rp.d = null; }
}
// Anything can be thrown: a getter or String() that throws must not get out of here.
function __read(e, k, or) {
  try { var v = e && e[k]; return (v && String(v)) || or; } catch (x) { return or; }
}
function __text(e) {
  try { return __read(e, "message", "") || String(e); } catch (x) { return "lite-worker: the thrown value has no text"; }
}
function __replyErr(id, err) {
  __ep.i = id;
  __ep.e = {
    name: __read(err, "name", "Error"),
    message: __text(err),
    stack: __read(err, "stack", "")
  };
  try { self.postMessage(__ep); } finally { __ep.e = null; }
}

function __fail(e) { __post("error", { message: __text(e) }); }
function __on(type, fn) {
  var s = __h.get(type); if (!s) { s = new Set(); __h.set(type, s); } s.add(fn);
  return function () { s.delete(fn); };
}
function __off(type, fn) { var s = __h.get(type); if (s) s.delete(fn); }
function __onRaw(fn) { __raw.add(fn); return function () { __raw.delete(fn); }; }
function __offRaw(fn) { __raw.delete(fn); }

var __ctx = {
  on: __on, off: __off,
  onRaw: __onRaw, offRaw: __offRaw,
  post: __post, send: __send,
  close: function () { self.close(); }
};

self.onmessage = function (ev) {
  var data = ev.data;
  if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
    var left = __raw.size;              // R1: at most as many calls as handlers at the start (Q-E5-1); one added during the dispatch runs only in the place of an unvisited one removed in it
    __raw.forEach(function (fn) { if (left-- > 0) fn(data); });
    return;
  }
  var type = data.t;
  var id = data.i | 0;
  var s = __h.get(type);
  if (!s || s.size === 0) {
    if (id > 0) __replyErr(id, new Error("lite-worker: no handler for '" + type + "'"));
    return;
  }
  var left = s.size;                    // R1: as above, one count for either branch
  if (id > 0) {
    // open: handlers not finished yet, plus 1 for the loop. keeps: one of them may call reply() later.
    var replied = false, keeps = false, open = 1;
    var reply = function (rd, tr) { if (replied) return; replied = true; try { __reply(id, rd, tr); } catch (e) { __replyErr(id, e); } };
    var fail = function (e) { if (!replied) { replied = true; __replyErr(id, e); } };
    var close = function () { if (--open === 0 && !keeps) reply(undefined); };
    s.forEach(function (fn) {
      if (left-- < 1) return;
      var ended = false;                  // a broken thenable can call back twice
      var end = function () { if (!ended) { ended = true; close(); } };
      open++;
      try {
        var r = fn(data.d, reply);
        if (fn.length > 1) keeps = true;
        if (r && typeof r.then === "function") {
          r.then(
            function (v) { if (v !== undefined) reply(v); end(); },
            function (e) { fail(e); end(); }
          );
          return;
        }
        if (r !== undefined) reply(r);
      } catch (e) { fail(e); }
      end();
    });
    close();
  } else {
    s.forEach(function (fn) {
      if (left-- < 1) return;
      try {
        var r = fn(data.d, undefined);
        // A then() of the promise's own (a lazy promise) is not called: that would start its work.
        if (r instanceof Promise && r.then === Promise.prototype.then) {
          // Thrown again, so the worker still gets an unhandledrejection.
          r.then(undefined, function (e) { try { __fail(e); } finally { throw e; } });
        }
      } catch (e) { __fail(e); }
    });
  }
};
`;

// ---------------------------------------------------------------------------
// frameChannel: a bounded, latest-wins, ping-pong frame channel over the raw
// transport. One pool of pre-allocated ArrayBuffers cycles producer->consumer
// and back via ownership transfer -- no per-frame data allocation, no structured
// clone of objects, and a fixed pool per producer. A ring producer replaced while
// its consumer is kept also takes in the old one's buffers. Buffers lost with a
// consumer are replaced once another one, kept or new, answers (needs post() and on()).
//
// Direction carries meaning, so no envelope/tag is needed: a raw buffer arriving
// at the consumer is a fresh frame; a raw buffer arriving at the producer is a
// recycled buffer returning to the pool.
//
// SELF-CONTAINED. This function is serialized verbatim into the worker runtime
// via .toString(), so it MUST NOT reference anything from module scope -- only
// its arguments and globals (ArrayBuffer, Float32Array, Uint8Array).
//
// `transport` is anything with { send(buffer, transfer?), onRaw(fn) -> off } --
// both the main-side WorkerHandle and the worker-side ctx satisfy that shape.
// ---------------------------------------------------------------------------
function makeFrameChannel(transport, layout, options) {
  var opts = options || {};
  var role = opts.role;
  if (role !== "producer" && role !== "consumer") {
    throw new Error("lite-worker: frameChannel needs options.role 'producer' or 'consumer'");
  }
  var count = opts.count | 0;
  if (count < 2) count = 2;

  // Normalize layout -> { kind, stride, capacity, byteLength }.
  var kind = "f32", stride = 0, capacity = 0, byteLength = 0;
  if (typeof layout === "number") {
    stride = layout | 0;
    capacity = opts.capacity | 0;
    if (stride <= 0 || capacity <= 0) {
      throw new Error("lite-worker: frameChannel(stride) needs a positive stride and options.capacity");
    }
    byteLength = capacity * stride * 4;
  } else if (layout && typeof layout === "object" && typeof layout.bytes === "number") {
    kind = "bytes";
    byteLength = layout.bytes | 0;
    if (byteLength <= 0) throw new Error("lite-worker: frameChannel({bytes}) needs a positive byte length");
  } else if (layout && typeof layout === "object") {
    stride = layout.stride | 0;
    capacity = (layout.capacity | 0) || (opts.capacity | 0);
    if (stride <= 0 || capacity <= 0) {
      throw new Error("lite-worker: frameChannel({stride,capacity}) needs positive stride and capacity");
    }
    byteLength = capacity * stride * 4;
  } else {
    throw new Error("lite-worker: frameChannel(layout) must be a stride number, {stride,capacity}, or {bytes}");
  }

  function makeView(buf, byteOffset) {
    return kind === "bytes"
      ? new Uint8Array(buf, byteOffset || 0, byteLength)
      : new Float32Array(buf, byteOffset || 0, byteLength >> 2);
  }

  // --- mode: "auto" (default) | "shared" (SAB; alias "sab") | "transfer" ----
  // The shared path needs SharedArrayBuffer, which browsers gate behind
  // cross-origin isolation (COOP/COEP). `crossOriginIsolated` is a boolean in
  // browsers and undefined in Node, so a non-boolean means "no COI concept
  // here, allow it"; an explicit false means the page didn't opt in.
  var wanted = opts.mode || "auto";
  if (wanted === "sab") wanted = "shared";
  if (wanted !== "auto" && wanted !== "shared" && wanted !== "transfer") {
    throw new Error("lite-worker: frameChannel options.mode must be 'auto', 'shared', or 'transfer'");
  }
  var coi = (typeof crossOriginIsolated === "boolean") ? crossOriginIsolated : true;
  var canShare = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined" && coi;
  // The handshake that hands the SAB across rides the typed plane, so a bare
  // { send, onRaw } transport can't negotiate one.
  var canTalk = typeof transport.post === "function" && typeof transport.on === "function";
  if (wanted === "shared" && !canShare) {
    throw new Error(
      "lite-worker: frameChannel mode 'shared' needs SharedArrayBuffer" +
      (typeof SharedArrayBuffer === "undefined" ? " (unavailable here)" : " under cross-origin isolation (COOP/COEP)")
    );
  }
  if (wanted === "shared" && !canTalk) {
    throw new Error("lite-worker: frameChannel mode 'shared' needs a transport with post()/on() to hand over the buffer");
  }
  var useShared = wanted !== "transfer" && canShare && canTalk;

  // Shared-memory layout: a 4-slot Int32 header followed by `count` frame slots.
  //   [0] SEQ    seqlock -- even = stable, odd = a publish is in progress
  //   [1] PUB    index of the slot holding the newest published frame
  //   [2] FRAMES total frames published (lets a consumer spot missed frames).
  //              Wraps: a difference and a shown count take `>>> 0`
  //   [3] LIFE   bits, set only by Atomics.or and only on cold paths:
  //              1 ENDED (the producer is gone), 2 TAKEN (a consumer attached),
  //              4 MOVED (its consumers go over to another producer),
  //              8 REFUSED (by a "transfer" consumer; never cleared), 16 RESENT (with
  //              ENDED: the producer sends its newest frame again, on the ring)
  var HDR_I32 = 4, HDR_BYTES = 16, SEQ = 0, PUB = 1, FRAMES = 2, LIFE = 3;
  var hdr = null, slots = null, sab = null;

  function attachShared(buffer, n) {
    // Views first: if one does not fit this throws and the channel is unchanged.
    var h = new Int32Array(buffer, 0, HDR_I32), v = [];
    for (var s = 0; s < n; s++) v.push(makeView(buffer, HDR_BYTES + s * byteLength));
    sab = buffer; slots = v; hdr = h; count = n;
  }

  var disposed = false;
  var off = null;

  if (role === "producer") {
    if (useShared) {
      // Allocate the shared region and hand it across. After this there is ZERO
      // postMessage traffic on the data path: a publish is five atomics.
      attachShared(new SharedArrayBuffer(HDR_BYTES + count * byteLength), count);
      var meta = { sab: sab, stride: stride, capacity: capacity, kind: kind, count: count, byteLength: byteLength };
      // own: the memory while it is ours. hdr: null while produce() may not publish there.
      var own = hdr, ring = null, sent = 0, filling = false, args = [null, sab];

      // Out here: a closure inside produce() would allocate on every call.
      var back = function () {
        if (own !== null && (Atomics.load(own, LIFE) & 2)) hdr = own;
        return hdr !== null;
      };
      var onRing = function (fill) {
        if (ring === null || !ring.produce(fill)) return false;
        sent = (sent + 1) | 0;
        return true;
      };
      var copy = function (from) { return function (to) { to.set(from); }; };

      // The bye makes our consumers say hello to the other producers.
      var letGo = function (bits) {
        Atomics.or(own, LIFE, bits);
        own = hdr = slots = sab = meta = args = null;
        try { offHello(); } finally {
          try { transport.post("lw:fc:sab", { sab: null }); } catch (e) { /* ENDED is set */ }
        }
      };
      // The pool first: if it cannot be built, we are still shared and the next hello tries again.
      var toRing = function () {
        var r = makeRing(), last = slots[Atomics.load(own, PUB)];
        sent = Atomics.load(own, FRAMES);
        ring = r;
        try { letGo(sent !== 0 ? 17 : 1); } finally { if (sent !== 0) ring.produce(copy(last)); }
      };

      // A consumer built after our offer says hello and we offer again, so construction
      // order doesn't matter. A hello with data answers a ring producer: not for us.
      var offHello = transport.on("lw:fc:hello", function (d) {
        if (d || meta === null) return;
        var life = Atomics.load(own, LIFE);
        if (life & 8) {
          if (!(life & 2)) hdr = null;   // nobody reads: no publish until one has TAKEN it
          if (wanted !== "shared") { toRing(); return; }
        }
        transport.post("lw:fc:sab", meta);
      });

      var quit = function () {
        if (ring) ring.dispose();
        else if (!disposed) { disposed = true; letGo(1); }
      };

      // Last: the answer can come inside this post().
      try { transport.post("lw:fc:sab", meta); }
      catch (e) { try { quit(); } finally { throw e; } }

      return {
        role: "producer",
        get mode() { return ring ? "transfer" : "shared"; },
        get shared() { return !ring; },
        kind: kind, stride: stride, capacity: capacity, byteLength: byteLength, count: count,
        // Write the next slot and publish it with a seqlock: bump SEQ odd,
        // swing PUB, count FRAMES, bump SEQ even. A readInto() that observes an
        // odd SEQ or a changed SEQ knows it raced and retries; the same even SEQ
        // at both ends means PUB and FRAMES belong together. fill() can take
        // the memory away (a hello, a dispose()): hdr is checked again.
        // A produce() inside fill() would take the slot that fill() is writing, so it
        // returns false. The check is first: fill() may have moved us to the ring.
        produce: function (fill) {
          if (filling) return false;
          if (hdr === null && !back()) return onRing(fill);
          var w = (Atomics.load(hdr, PUB) + 1) % count, v = slots[w];
          filling = true; args[0] = v;
          // Not fill(v, sab): V8 would inline it into the try block, where its loops run slower.
          try { Reflect.apply(fill, undefined, args); } finally { filling = false; }
          if (hdr === null && !back()) return onRing(copy(v));
          Atomics.add(hdr, SEQ, 1);      // -> odd: publish in progress
          Atomics.store(hdr, PUB, w);
          Atomics.add(hdr, FRAMES, 1);
          Atomics.add(hdr, SEQ, 1);      // -> even: stable
          return true;                    // shared memory never starves
        },
        get free() { return ring ? ring.free : count; },
        get published() { return (disposed ? 0 : ring ? sent : Atomics.load(own, FRAMES)) >>> 0; },
        dispose: quit
      };
    }
    return makeRing();
  }

  function makeRing() {
    // The producer owns every buffer to begin with; they flow to the consumer
    // and cycle back. `free` = buffers currently owned and writable (but see purge).
    var free = [];
    for (var i = 0; i < count; i++) free.push(new ArrayBuffer(byteLength));

    // Buffers sent to a consumer that is gone never come back. So on a hello we
    // send a mark behind the frames already sent. Messages keep their order: when
    // the answer is here, each of those frames has come back (`known`), is held by
    // the consumer (`held`), or is lost, and only the lost ones are replaced.
    var mark = 0;          // id of the last question; random, so no other producer's answer fits
    var known = count;     // buffers accounted for; === count means no question is open

    // Two producers of one size on this transport (one replacing the other) pool the same
    // returned buffers. One that the other has sent since then is detached here: drop it.
    var purge = function () {
      var n = 0;
      for (var r = 0; r < free.length; r++) if (free[r].byteLength !== 0) free[n++] = free[r];
      return (free.length = n);
    };

    off = transport.onRaw(function (buf) {
      if (disposed) return;
      var ab = buf instanceof ArrayBuffer ? buf : (buf && buf.buffer) || null;
      if (!ab || ab.byteLength !== byteLength) return;
      if (known < count) known++;
      if (free.length < count || purge() < count) free.push(ab); // returned to pool
    });
    var offAsk = canTalk ? transport.on("lw:fc:hello", function (d) {
      if (disposed) return;
      if (!d) {
        known = purge();
        if (known === count) return;
        mark = Math.random();
        transport.post("lw:fc:sab", { sab: null, mark: mark, byteLength: byteLength });
      } else if (known < count && d.mark === mark && d.byteLength === byteLength) {
        var lost = count - known - (d.held ? 1 : 0);
        known = count;     // first: the same answer twice adds nothing
        while (lost-- > 0) free.push(new ArrayBuffer(byteLength));
      }
    }) : null;

    return {
      role: "producer", mode: "transfer", shared: false,
      kind: kind, stride: stride, capacity: capacity, byteLength: byteLength, count: count,
      // Fill the next free buffer via fill(view, buffer) and transfer it to the
      // consumer. Returns false when no buffer is free -- the frame is dropped and
      // the caller's simulation simply advances to the next tick. Latest-wins.
      produce: function produce(fill) {
        if (disposed || free.length === 0) return false;
        var buf = free.pop(), v = null;
        try { v = makeView(buf); fill(v, buf); }
        catch (e) {
          if (disposed) throw e;
          if (buf.byteLength !== 0) free.push(buf);  // keep the pool intact on user error
          else if (v === null) return produce(fill); // another producer has sent it: take the next one
          throw e;
        }
        if (disposed) return false;   // by fill()
        transport.send(buf); // auto-transfers the ArrayBuffer
        return true;
      },
      get free() { return free.length; },
      dispose: function () {
        if (disposed) return;
        disposed = true;
        free.length = 0;
        try { if (off) off(); } finally { if (offAsk) offAsk(); }
      }
    };
  }

  // consumer: hold the freshest frame as `display`; supersede + recycle older
  // frames the instant a newer one arrives, so nothing queues. Two consumers on one
  // transport hold the same buffer: the first to recycle it detaches it for both.
  var display = null;
  var view = null;           // cached view over `display`, rebuilt only on swap
  var readSinceSwap = true;
  var dropped = 0;
  var received = 0;          // transfer mode: raw frames arrived (onRaw swaps)
  var onFrame = typeof opts.onFrame === "function" ? opts.onFrame : null;
  var lastFrame = null;      // shared mode: last FRAMES counter observed
  var base = 0;              // shared mode: last frame accounted for (FRAMES at the attach, then the last read)
  var torn = 0;              // shared mode: reads that lost the seqlock race
  var fence = null;          // shared mode: this consumer's own word, see readInto()

  // A consumer starts on the ring and upgrades in place if the producer hands over a
  // SharedArrayBuffer, so construction order doesn't matter. Mode "transfer" listens
  // too, to refuse that memory and to let a ring producer replace lost buffers.
  var offSab = null;
  if (canTalk) {
    offSab = transport.on("lw:fc:sab", function (m) {
      if (disposed || !m) return;
      if (!m.sab) {
        if (hdr) {
          if (!(Atomics.load(hdr, LIFE) & 1)) return;   // ours lives: not for us
          listen();
        }
        // A bye: if ours ended, ask the live ones for their offers again. Never answer a mark
        // with that plain hello: it would bring the next mark, without end.
        if (m.mark === undefined) {
          if (hdr) transport.post("lw:fc:hello", null);
        } else if (m.byteLength === byteLength) {
          transport.post("lw:fc:hello", { mark: m.mark, held: display === null || display.byteLength === 0 ? 0 : 1, byteLength: byteLength });
        }
        return;
      }
      // Fail closed: the typed plane is shared, so a spoofed message could carry a plain
      // ArrayBuffer as `sab`. Only a real SharedArrayBuffer earns the upgrade.
      // `count` is the producer's.
      var n = m.count | 0;
      if (typeof SharedArrayBuffer === "undefined" || !(m.sab instanceof SharedArrayBuffer)) return;
      if (m.byteLength !== byteLength || n < 2) return; // layout mismatch: stay as we are
      if (wanted === "transfer") {
        // Once per memory. Bit first: it speaks for a worker that dies before its hello.
        if (!(Atomics.or(new Int32Array(m.sab, 0, HDR_I32), LIFE, 8) & 9)) transport.post("lw:fc:hello", null);
        return;
      }
      var was = hdr, word = fence;
      if (was !== null) {
        // Offers carry no channel name. So we move only when our producer has ended, to one that has
        // not (our own memory offered again has) and that no consumer has TAKEN. Once another consumer
        // of our memory has moved (MOVED), a TAKEN one will do too: any, we cannot tell which it took.
        var own = Atomics.load(was, LIFE);
        if (!(own & 1)) return;
        var life = Atomics.load(new Int32Array(m.sab, 0, HDR_I32), LIFE);
        if ((life & 1) || ((life & 2) && !(own & 4))) return;
      }
      // First: if this throws, the consumer is unchanged (on the ring, at the first attach). Word at byte
      // 128 of 256: nothing else can share its 128-byte line, however the block is aligned.
      if (word === null) word = new Int32Array(new SharedArrayBuffer(256), 128, 1);
      attachShared(m.sab, n);
      if (was !== null) {
        // `dropped` goes on over a move: it takes in what we did not read of the old memory.
        var left = (Atomics.load(was, FRAMES) - base) >>> 0;
        if (left > 0) dropped += left;
        Atomics.or(was, LIFE, 4);
      }
      var ended = Atomics.or(hdr, LIFE, 2) & 1;
      fence = word; lastFrame = null; base = Atomics.load(hdr, FRAMES);
      if (was === null && display !== null && !readSinceSwap) dropped++;
      display = null; view = null;
      if (ended) listen();
      else { var o = off; off = null; if (o) o(); }
    });
  }

  // On the raw stream, unless our memory's producer lives.
  function listen() { if (off === null) off = transport.onRaw(take); }
  function take(buf) {
    var life = hdr ? Atomics.load(hdr, LIFE) : 1;
    if (disposed || !(life & 1)) return;
    var ab = buf instanceof ArrayBuffer ? buf : (buf && buf.buffer) || null;
    if (!ab || ab.byteLength !== byteLength) return;
    if (hdr) {
      // Ours ended and a ring producer sends: follow it. RESENT: its newest frame is not lost.
      var left = ((Atomics.load(hdr, FRAMES) - base) >>> 0) - ((life >> 4) & 1);
      if (left > 0) dropped += left;
      hdr = null; slots = null; sab = null;
    }
    received++;                        // one raw frame arrived (post-guard, pre-swap)
    if (display !== null) {
      if (!readSinceSwap) dropped++;   // previous frame never read before supersede
      // Recycle the old display, unless another consumer or the user has sent it: it is detached then.
      if (display.byteLength !== 0) transport.send(display);
    }
    display = ab;
    view = makeView(ab);
    readSinceSwap = false;
    if (onFrame) { readSinceSwap = true; onFrame(view, ab); }
  }

  listen();   // first: a frame can come inside the hello's post()
  if (canTalk) {
    try { transport.post("lw:fc:hello", null); } // in case the producer already sent it
    catch (e) {
      disposed = true;
      try { if (off) off(); } finally { try { offSab(); } finally { throw e; } }
    }
  }

  // On a WorkerHandle: terminate() calls this, because a dead worker cannot set ENDED itself.
  var ends = transport.__lwFc;
  function end() { if (hdr) { Atomics.or(hdr, LIFE, 1); listen(); } }
  if (ends) ends.add(end);

  return {
    role: "consumer",
    get mode() { return hdr ? "shared" : "transfer"; },
    get shared() { return !!hdr; },
    kind: kind, stride: stride, capacity: capacity, byteLength: byteLength,
    get count() { return count; },
    // The newest frame as a live view, or null before the first one. Allocates nothing.
    // Shared: the slot held a complete frame when PUB was loaded. After that nothing protects it, on any
    // CPU: the producer may refill it at any time, also while you read it, and `hasNew` does not say so.
    // Transfer: yours until the next frame arrives (a message); then it is sent back, and a real
    // transport detaches the view. To keep or compare a frame, use readInto().
    read: function () {
      if (hdr) {
        // An odd SEQ only bumps `torn`: no wait, no retry. PUB names a slot that was complete when stored.
        // Between the producer's PUB and FRAMES we give the new frame under the old number, so the next
        // read() gives it again. Loading PUB before FRAMES would skip a frame instead.
        var s0 = Atomics.load(hdr, SEQ);
        if (s0 & 1) { torn++; s0 = Atomics.load(hdr, SEQ); }
        var f = Atomics.load(hdr, FRAMES);
        if (f === 0) return null;
        var d = (f - base) >>> 0;
        if (d > 1) dropped += d - 1;
        base = lastFrame = f;
        return slots[Atomics.load(hdr, PUB)];
      }
      if (display === null) return null;
      readSinceSwap = true;
      return view;
    },
    // Copies the newest frame into `dst`, re-checks SEQ, retries (4 tries) if a publish landed during the
    // copy. false: nothing published yet, every try lost the race, or the held ring frame was sent back.
    // Shared mode is tear-free by ARM's rules (x86: its load order) and V8's code, NOT by the JS spec: the
    // copy races with the fill. The store to `fence` keeps the copy's loads before the SEQ re-check.
    // test/torture/frame-tear.mjs matches that store and the re-check by text.
    readInto: function (dst) {
      if (!hdr) {
        if (display === null || display.byteLength === 0) return false;   // detached: see take()
        dst.set(view); readSinceSwap = true; return true;
      }
      for (var attempt = 0; attempt < 4; attempt++) {
        var s0 = Atomics.load(hdr, SEQ);
        if (s0 & 1) continue;                       // publish in progress
        var f = Atomics.load(hdr, FRAMES);
        if (f === 0) return false;
        dst.set(slots[Atomics.load(hdr, PUB)]);
        Atomics.store(fence, 0, 0);
        if (Atomics.load(hdr, SEQ) === s0) {        // nothing published mid-copy
          var d = (f - base) >>> 0;
          if (d > 1) dropped += d - 1;
          base = lastFrame = f;
          return true;
        }
        torn++;
      }
      return false;
    },
    get hasNew() {
      if (hdr) return Atomics.load(hdr, FRAMES) !== (lastFrame === null ? 0 : lastFrame);
      return display !== null && display.byteLength !== 0 && !readSinceSwap;
    },
    /** Frames this consumer never saw. Shared mode counts from the attach, and goes on at the next producer. */
    get dropped() { return dropped; },
    /** Shared mode only: readInto() tries a publish landed in, plus read() calls that met one in progress. */
    get torn() { return torn; },
    // Consumer telemetry. transfer: frames arrived on the ring (arrival-driven).
    // shared: frames observed as of the last read (read-driven, NOT publish-driven --
    // it only advances when you read, so it is not a delivery/drift counter). 0
    // before any activity, never null. It starts again at the next producer.
    get received() { return hdr ? lastFrame >>> 0 : received; },
    // shared: FRAMES seq value at the last read (-1 before the first read of this producer).
    // transfer: mirrors `received` (-1 before the first arrival).
    get lastFrame() { return hdr ? (lastFrame === null ? -1 : lastFrame >>> 0) : (received === 0 ? -1 : received); },
    dispose: function () {
      if (disposed) return;
      disposed = true;
      if (ends) ends.delete(end);
      var o = off, os = offSab, ask = canTalk && display !== null;
      off = null; offSab = null; display = null; view = null;
      hdr = null; slots = null; sab = null; fence = null;
      try { if (o) o(); } finally {
        try { if (os) os(); } finally {
          // The buffer we held is lost, unless another consumer holds it too. Ask last, as a new consumer does: one that is still here answers the mark.
          if (ask) try { transport.post("lw:fc:hello", null); } catch (e) { /* the next consumer asks */ }
        }
      }
    }
  };
}

// ---------------------------------------------------------------------------
// mailbox: a lossless, bounded, single-producer / single-consumer lane over a
// SharedArrayBuffer. Leslie Lamport's SPSC ring (1983): positions only, the
// producer owns TAIL, the consumer owns HEAD, no CAS. Paul Adenot's ringbuf.js
// is the reference SAB SPSC ring for the web. Records are W words of the
// lane's type (Int32 or Float64); push() returns a Smi outcome instead of
// dropping (FULL is a result, never a silent drop or an unbounded buffer).
// A slab lane (layout.slotWords) has pushSlab() in place of push(): a record is
// `words` fixed elements plus a payload of 0 to slotWords elements, which goes
// to the slot of the same position in a slab region after the ring. pushSlab()
// follows every rule given below for push(); it adds code 3 (a bad length).
//
// SELF-CONTAINED, like makeFrameChannel: serialized verbatim into the worker
// runtime via .toString(), so it references only its arguments and globals
// (SharedArrayBuffer, crossOriginIsolated, Atomics, Int32Array, Float64Array,
// Object, Math, Map, Error, queueMicrotask, Promise, MessageChannel,
// setTimeout). MessageChannel and setTimeout serve watch() only, each where
// present: a deferred pass takes the first of them that works (defer()).
//
// LAYOUT (Int32 word index; one lane per SAB in this release; a breaking change
// if it moves -- the torture drives it directly):
//   consumer line   [0] HEAD     next position to read (consumer-only writes)
//   producer line  [32] TAIL     next position to write; the store publishes
//                  [33] FBN      fallback records the producer sent before
//                                the switch (below): 0 at construction, stored
//                                once at the switch, before the first TAIL
//                                store. Read by the consumer: fbGate(), held()
//                                (`pending`), seal() (its copy), and pass(),
//                                which, unless its drain() threw, does not arm
//                                while fewer than FBN fallback records are
//                                delivered
//                  [34] HEADC    the producer's copy of HEAD: re-read from
//                                word 0 when TAIL - HEADC shows no free slot
//                                (at 30 bits also when only TAIL has wrapped),
//                                stored only when there is room
//   cold line      [64] GEN      the producer's generation, a positive Int32: 1
//                                until a producer ends on this transport, then
//                                +1 for each one that ended
//                  [65] STATE    0 live, 1 retired (both ends store 1, below)
//                  [66] CAP      capacity in records, a power of two
//                  [67] W        words per ring record: `words`, + 1 on a
//                                slab lane (the last one is the length)
//                  [68] TYPE     0 i32, 1 f64
//                  [69] SLOTS    slab slots: CAP on a slab lane (0: no slab)
//                  [70] SLOT_BYTES  bytes per slab slot: exactly slotWords *
//                                elt, not rounded (0: no slab)
//                  [71] WRAP     how positions wrap. Bit 0: the producer can
//                                wrap at 2^30, stored at construction. Bit 1:
//                                so can the consumer that attached, stored
//                                before its ack. 3: at 2^30. Else at 2^32: an
//                                end up to 1.7.0 does not know this word
//                  [72] ARMED    1 while a watched consumer sleeps on TAIL; only
//                                the consumer writes it. arm() stores 1 before
//                                its wait. 0 comes from onWake() (the last wake
//                                that was out), settle() (the watch or this SAB
//                                ends), rewait() (more records came since the
//                                pass read TAIL) and an arm() that throws. On a
//                                lane that is not watched drain() writes
//                                nothing here. push() and pushSlab() load it
//                                after each TAIL store
//   payload        byte 384: CAP * W elements of TYPE; record at position p
//                  is elements [(p & (CAP - 1)) * W, + W) of the payload view.
//   slab           a slab lane only, after the payload (stride, below): CAP
//                  slots of slotWords elements of TYPE; the slot of position p
//                  is elements [(p & (CAP - 1)) * slotWords, + len) of the slab
//                  view, len = the last word of p's ring record. The slot
//                  follows from HEAD, so the record carries no slot number.
// Positions wrap: 2^30 - 1 is followed by 0, so each is a small integer also
// where those have 31 bits. With an end up to 1.7.0 they are Int32 and wrap at
// 2^32 (2^31 - 1 is followed by -2^31). Word 71 settles which, before the first
// TAIL store: the consumer reads it in serve(), the producer in attach(), once
// per SAB. Corrupt by then, it can split the two: drain() fails closed when
// TAIL passes 2^30 - 1, and at most CAP accepted records are not delivered. So
// can a consumer whose thread dies before the producer has handled its ack,
// when one of another release attaches after it.
// They are compared by difference, never with <. Empty is TAIL === HEAD. The
// distance is (TAIL - HEAD) & pmask, or-ed with the bits of either word that no
// position has (& ~pmask): with a word out of range it is never in [0, CAP].
// push() takes (TAIL - HEADC) >>> 0 first and the distance to HEAD itself only
// when that is not below CAP, so it can see a corrupt word only then: below CAP
// there is room, CAP is full, anything else is corrupt. drain() fails closed
// outside [0, CAP].
// STATE is 0 from the producer's construction and goes to 1 once, for good. The
// producer stores 1 when it gives up its SAB: dispose(), a nak, a bye that ends
// the lane, a construction that failed, a corrupt position found at FULL,
// terminate() on main; each time it then wakes a consumer that sleeps on TAIL
// (drop()). A consumer that attached stores 1 when it ends: dispose(), a
// fail-closed stop, terminate() on main, a construction that failed after
// attaching. It also stores 1 when it lets go of this SAB to serve a newer
// producer. One that ends before it attached has no SAB and stores nothing.
// push() reads STATE only when the ring is full: 1 there means the consumer
// takes no more records, so push() returns RETIRED, not FULL. With a free slot
// it learns of that end from the bye, when one comes (lw:mb:bye, below). The
// producer's `pending` reads STATE too, and so does a producer of generation 2
// or later when a hello arrives (lw:mb:sab, below). The consumer reads it in
// three places. serve(), on an offer it can read as a SAB: a retired one gets
// no answer, and the next producer's offer is handled as usual. pass(), before
// its drain(): after a 1 it does not arm on that SAB. arm(), after its wait is
// in: a 1 (the producer ended since pass() looked) ends that wait, and one more
// pass runs. None of them stops a delivery or ends the watch: drain() does not
// read STATE, so the consumer still delivers what a retired producer had
// published.
// roundUp128(x) = (x + 127) & ~127. elt = 4 (i32) or 8 (f64).
//   SLOTS = 0:  stride = 384 + roundUp128(CAP * W * elt) + 128 (trailing gap)
//   SLOTS > 0:  slab base S = 384 + roundUp128(CAP * W * elt) + 128;
//               stride = S + roundUp128(CAP * SLOT_BYTES) + 128.
// Limits: CAP * W * elt <= 2^30 bytes; on a slab lane also CAP * (W + slotWords)
// * elt <= 2^30, the ring and the slab together. Slot 0 starts on a multiple of
// 128 and a lane has one TYPE, so an f64 slot is always 8-aligned.
// The three header lines and the payload start 128 B apart, so HEAD, TAIL and
// ARMED never share a line or an adjacent-line prefetch pair, whatever the SAB
// base alignment. FBN and HEADC share TAIL's line: the producer writes all three.
//
// Modes: "auto" (default) shares where SharedArrayBuffer + cross-origin
// isolation exist and falls back otherwise; "shared" throws at construction
// without them; "transfer" never uses a SAB. Every mode rides the typed plane
// (reserved "lw:mb:*"; message fields are exactly these):
//   lw:mb:sab   { id, gen, sab }   producer -> consumer, the offer: posted at
//               construction (sab null on a producer without a SAB) and
//               re-posted on every lw:mb:hello with its id until the answer. A
//               producer of generation 2 or later whose SAB a consumer has
//               already retired re-posts it with sab null: a retired SAB gets
//               no answer, and that producer cannot send before it has one.
//               A repeat whose post() threw is posted again by push() while the
//               window is closed: it has never opened, or a bye closed it. That
//               push() accepts nothing.
//   lw:mb:hello { id }             consumer -> producer, at construction.
//   lw:mb:ack   { id, gen, delivered, attached }  consumer -> producer, gen =
//               the producer it is for: the attaching answer (delivered = the
//               fallback records of that producer delivered before the offer
//               was handled, attached true), then one per fallback pass that
//               completes (none when onRecord throws or the lane dies inside
//               it, none after terminate() on the consumer's handle; delivered
//               = the cumulative count of that producer's fallback records
//               delivered, an Int32 that wraps at 2^32; attached =
//               the consumer holds the SAB views). When the post() of an answer
//               (this ack, or a nak why 1 to 6) threw, the next drain() posts
//               an ack in its place, with or without records to deliver. It
//               opens the window all the same, but after a nak it does not say
//               that the offer was refused: the producer stays on the fallback
//               and keeps its configured mode.
//   lw:mb:nak   { id, gen, why }   consumer -> producer, the refusal, gen = the
//               offer it answers. why 1 to 6: Verdict, below. why 5 is a wrong
//               generation, so it also answers a gen that is not a positive
//               Int32 (sent back as it came); the consumer then stays as it was.
//               why 7: the consumer has failed closed and will never take a
//               record, so the producer retires and push() returns RETIRED. It
//               goes to a generation above 1; an offer of generation 1 gets no
//               answer from such a consumer.
//   lw:mb:rec   { id, gen, v }     producer -> consumer, one fallback record
//               (v a fresh Int32Array / Float64Array of W elements). gen tells
//               a consumer that has seen no offer whose records these are; it
//               is not read otherwise.
//               Slab lane: { id, gen, w, s, r }, w = words, s = slotWords, r a
//               fresh typed array of words + len elements (the fixed words,
//               then the payload; no length word). The field name is the lane
//               kind: a record of the other kind has no typed array under the
//               consumer's field, so it fails the consumer closed, as does a w
//               or s unlike its own or an r shorter than words or longer than
//               words + slotWords.
//   lw:mb:bye   { id, gen }        consumer -> producer: this consumer has ended.
//               gen = the producer it served, 0 when it never learned one; the
//               producer ignores a gen that is neither 0 nor its own.
//               At once: from dispose() or a constructor that throws, when this
//               consumer had attached or received a record of that producer; from
//               a fail-closed stop, but a producer whose offer waits then gets
//               the nak why 7 in its place.
//               One microtask later: from dispose() or a constructor that
//               throws, when it had done neither, and only if no other consumer
//               has the id by then. A transport closed before that loses it.
//               Never: from a consumer that terminate() on its handle ended,
//               from the dispose() after a fail-closed stop, from a dispose()
//               while a newer producer's offer waits, from a constructor whose
//               listeners did not all go in. One whose post() threw is not
//               repeated.
//               A producer still on the fallback that has never tried to post a
//               lw:mb:rec closes its window and waits for the next consumer.
//               Any other one retires: its SAB is retired, or the next consumer
//               would miss records whose credit never comes back. A lane that
//               push() answers with REJECTED ignores it.
// Credit: the producer's window is 0 until its consumer is known to listen, then
// opens to CAP. For generation 1 the first hello, ack or nak opens it. A hello
// has no gen, and a later producer may share its consumer with an earlier one
// whose records still fill the fallback ring: its window opens only on its own
// answer, an ack or a nak with its gen (why 7 opens nothing). A bye that does
// not end the lane closes the window again, to 0. The next hello then opens it,
// for a later generation too once that one has its verdict; without one it
// waits for its own answer as before. Each lw:mb:rec spends one before its
// post(), since the ack for it can come back inside that post(); a post() that
// throws gives it back. Each ack returns the difference between its `delivered`
// and the last count the producer accepted (a wrapping Int32 subtraction); a
// `delivered` that is not an Int32, or a difference outside [0, CAP - window],
// credits nothing and its `attached` is ignored, but the ack still opens the
// window; a count the producer already accepted adds 0 when re-posted (an ack
// whose post() threw before sending is credited in full by its re-post). push()
// returns FULL at window 0, so the consumer's CAP-record fallback ring cannot
// overflow. Before the switch, and on a "transfer" lane, every push() takes
// the fallback. The count rests on the post() of a lw:mb:rec throwing only when
// it did not send: after one that sends and then throws, accepted records can be
// lost (decisions/0002, Amendment F5 / F8).
// Verdict (consumer, latched once per generation: a copy of an offer it has
// answered, or of one that waits, and any offer of a lower generation are
// ignored): an offer this end cannot read as a SAB (mode "transfer", no SAB /
// COI, not a real SharedArrayBuffer) -> nak why 6; a real one whose STATE is not
// 0 -> no answer; one whose byteLength, SLOTS, SLOT_BYTES (why 1), CAP (2), W
// (3) or TYPE (4) do not match its own layout, or whose GEN is not msg.gen (5)
// -> nak with that why (fail closed); else it attaches and acks. If that throws
// (no memory or stack for a view), the error goes on to the transport or the
// caller of drain(), nothing is attached, and the next drain() acks with attached
// false: that producer runs on the fallback, in mode "shared" too, unless a second
// copy of its offer was on the way and attaches. SLOTS is CAP on a slab lane, so
// two slab ends that differ in capacity get why 1, and so do a fixed end and a
// slab end. Two slab layouts with equal strides are told apart by SLOT_BYTES
// (why 1) or by TYPE (why 4: i32 x 2 against f64 x 1).
// Switch: on its attached ack the producer stores FBN (the records it sent on the
// fallback), and from then on it pushes to the SAB. An attached ack that comes
// inside the post() of a lw:mb:rec waits until the outermost such post() has
// ended: until then push() stays on the fallback and a post() that throws still
// takes its record out of the count. The consumer's drain() delivers the
// fallback ring first and reads the SAB only once it has delivered exactly FBN
// fallback records (more -> fail closed). After terminate() on its handle no
// missing one can arrive: with fewer than FBN received, the SAB records behind
// them are dropped and the consumer detaches. A lw:mb:rec after the switch, a
// malformed one or one past CAP pending fails the consumer closed.
// A nak why 1 to 6: the producer retires its SAB (STATE 1, dropped); "shared" ->
// push() returns REJECTED, "auto" -> settles "transfer" on the fallback. The
// consumer reports mode "transfer" from then on, in every configured mode, and
// keeps delivering the fallback (lossless); with a newer producer the mode
// follows that one's answer.
// Replacement: when a producer has ended, another one with its id can follow on
// the same transport while the consumer stays; its generation is higher. The
// consumer first delivers the old producer's records, the fallback ring and then
// its SAB. Until then the new offer waits, and the new producer's push() returns
// FULL. The drain() that delivers the last old record lets go of the old SAB,
// starts the counts again from 0 and answers; with no record left the offer is
// answered on arrival. The latest offer wins: a newer one takes the place of the
// one that waits, whose producer never had a window and so sent no record.
// Records behind a gap are dropped: with the new offer here, the ring empty and
// fewer than FBN of the old fallback records received, the missing ones were
// lost on the way (the transport must deliver messages in order: a late one
// would count as lost). If the old SAB holds records behind them, the consumer
// fails closed and the new producer gets nak why 7; if not, the new producer is
// served and nothing reports the loss. The generation counter has no wrap
// handling: it runs out after 2^31 - 1 ended producers on one transport.
// ---------------------------------------------------------------------------
function makeMailbox(transport, layout, options) {
  var P = "lite-worker: mailbox";
  function plain(o, what, known) {
    var pr = o !== null && typeof o === "object" ? Object.getPrototypeOf(o) : undefined;
    if ((pr !== Object.prototype && pr !== null) || Object.getOwnPropertySymbols(o).length !== 0) {
      throw new Error(P + " " + what + " must be a plain object");
    }
    var ks = Object.getOwnPropertyNames(o);
    for (var i = 0; i < ks.length; i++) {
      if (known.indexOf(ks[i]) >= 0) continue;
      var best = "", bd = 3;
      for (var j = 0; j < known.length; j++) {
        var a = ks[i].toLowerCase(), b = known[j].toLowerCase(), row = [];
        for (var x = 0; x <= b.length; x++) row.push(x);
        for (var y = 1; y <= a.length; y++) {
          var diag = row[0]; row[0] = y;
          for (var z = 1; z <= b.length; z++) {
            var up = row[z];
            row[z] = Math.min(up + 1, row[z - 1] + 1, diag + (a[y - 1] === b[z - 1] ? 0 : 1));
            diag = up;
          }
        }
        if (row[b.length] < bd) { bd = row[b.length]; best = known[j]; }
      }
      throw new Error(P + " " + what + " has unknown key '" + ks[i] + "'" +
        (best ? " (did you mean '" + best + "'?)" : ""));
    }
    // Only own keys are read: a key inherited from a polluted prototype throws.
    for (var q = 0; q < known.length; q++) {
      if (!Object.prototype.hasOwnProperty.call(o, known[q]) && known[q] in o) {
        throw new Error(P + " " + what + "." + known[q] + " is inherited (only own keys are read)");
      }
    }
  }

  // --- cold validation: every throw fires before the first state write -----
  plain(options, "options", ["role", "mode", "id", "onRecord", "wake"]);
  plain(layout, "layout", ["capacity", "words", "type", "slotWords"]);
  var role = options.role;
  if (role !== "producer" && role !== "consumer") {
    throw new Error(P + " needs options.role 'producer' or 'consumer'");
  }
  var mode = options.mode === undefined ? "auto" : options.mode;
  if (mode !== "auto" && mode !== "shared" && mode !== "transfer") {
    throw new Error(P + " options.mode must be 'auto', 'shared' or 'transfer'");
  }
  var id = options.id === undefined ? 0 : options.id;
  // id <= 2^30 - 1 keeps the id a Smi on every engine (31-bit Smi included).
  if (typeof id !== "number" || (id | 0) !== id || id < 0 || id > 0x3FFFFFFF) {
    throw new Error(P + " options.id must be an integer in [0, 2^30 - 1]");
  }
  var onRecord = options.onRecord;
  if (role === "consumer" && typeof onRecord !== "function") {
    throw new Error(P + " consumer needs options.onRecord(view, offset)");
  }
  if (role === "producer" && onRecord !== undefined) {
    throw new Error(P + " options.onRecord is consumer-only");
  }
  var wake = options.wake === undefined ? "auto" : options.wake;
  if (wake !== "auto" && wake !== "manual") throw new Error(P + " options.wake must be 'auto' or 'manual'");
  if (role === "producer" && options.wake !== undefined) throw new Error(P + " options.wake is consumer-only");
  // slotWords makes a slab lane: an integer >= 1. words may then be 0, and
  // defaults to 0; -0 is taken as 0 (the `words` getter returns it as given).
  // Every end reports slotWords; a fixed lane reports 0, which is not valid as
  // input. There is no `slots` option: the slab has CAP slots.
  var cap = layout.capacity, slab = layout.slotWords !== undefined, slotW = slab ? layout.slotWords : 0;
  var uw = slab && layout.words === undefined ? 0 : layout.words;
  if (slab) {
    if (typeof slotW !== "number" || (slotW | 0) !== slotW || slotW < 1) throw new Error(P + " layout.slotWords must be an integer >= 1");
    if (typeof uw !== "number" || (uw | 0) !== uw || uw < 0) throw new Error(P + " layout.words must be an integer >= 0 on a slab lane");
  }
  var w = slab ? uw + 1 : uw;
  if (typeof cap !== "number" || (cap | 0) !== cap || cap < 1 || cap > 0x10000000 || (cap & (cap - 1)) !== 0) {
    throw new Error(P + " layout.capacity must be a power of two in [1, 2^28]");
  }
  if (typeof w !== "number" || (w | 0) !== w || w < 1) {
    throw new Error(P + " layout.words must be an integer >= 1");
  }
  var type = layout.type === undefined ? "i32" : layout.type;
  if (type !== "i32" && type !== "f64") throw new Error(P + " layout.type must be 'i32' or 'f64'");
  var tcode = type === "f64" ? 1 : 0, elt = tcode === 1 ? 8 : 4;
  if (cap * w * elt > 0x40000000) throw new Error(P + " payload CAP * words * " + elt + " exceeds 2^30 bytes");
  var stride = 384 + ((cap * w * elt + 127) & ~127) + 128;
  var slots = slab ? cap : 0, slotB = slotW * elt, slabAt = stride, sv = null;
  if (slab) {
    if (cap * (w + slotW) * elt > 0x40000000) throw new Error(P + " payload plus slab exceeds 2^30 bytes");
    stride += ((cap * slotB + 127) & ~127) + 128;
  }
  function slabView(b) { return tcode === 1 ? new Float64Array(b, slabAt, cap * slotW) : new Int32Array(b, slabAt, cap * slotW); }
  var coi = (typeof crossOriginIsolated === "boolean") ? crossOriginIsolated : true;
  var canShare = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined" && coi;
  if (mode === "shared" && !canShare) {
    throw new Error(
      P + " mode 'shared' needs SharedArrayBuffer" +
      (typeof SharedArrayBuffer === "undefined" ? " (unavailable here)" : " under cross-origin isolation (COOP/COEP)")
    );
  }
  // Every mode rides the typed plane: the handshake, the fallback records, the
  // credit acks and the bye are all post()/on() messages.
  if (!transport || typeof transport.post !== "function" || typeof transport.on !== "function") {
    throw new Error(P + " needs a transport with post()/on() (the handshake and the fallback ride the typed plane)");
  }
  // One live lane per (id, role) per transport: a producer id N and a consumer
  // id N (the two directions) may share a transport. The hidden registry is
  // transport.__lwMb = { producer: Map, consumer: Map, gen }, id -> the lane's
  // retire function (null while the lane is being constructed). terminate() calls
  // them. gen is 1 + the producers that have ended on this transport, whatever
  // their id, one whose construction failed included: each new producer takes it
  // as its generation, so a later one on the same id always carries a higher
  // number.
  var hold = transport.__lwMb;
  if (hold === undefined && !Object.isExtensible(transport)) {
    throw new Error(P + " needs an extensible transport (it keeps a hidden lane-id registry)");
  }
  if (hold !== undefined && hold[role].has(id)) {
    throw new Error(P + " " + role + " id " + id + " is already live on this transport (dispose() it first)");
  }
  // This end may use a SAB: "transfer" never does; "auto" only where it can.
  var share = mode !== "transfer" && canShare;
  var sabLen = typeof SharedArrayBuffer !== "undefined"
    ? Object.getOwnPropertyDescriptor(SharedArrayBuffer.prototype, "byteLength").get : null;
  var sab = role === "producer" && share ? new SharedArrayBuffer(stride) : null;
  // Consumer: the SAB header copy that seal() fills. Made here, before the first
  // state write: if it cannot be allocated, mailbox() throws and not terminate().
  var hc = role === "consumer" && share ? new Int32Array(96) : null;

  // --- state (first write) -------------------------------------------------
  // From here every throw (a transport.on / post that throws) rolls back the
  // registry entry and any listener it installed before rethrowing.
  if (hold === undefined) {
    hold = { producer: new Map(), consumer: new Map(), gen: 1 };
    // A WorkerHandle pre-declares the slot (no late hidden class).
    var hd = Object.getOwnPropertyDescriptor(transport, "__lwMb");
    if (hd !== undefined && hd.writable === true) transport.__lwMb = hold;
    else Object.defineProperty(transport, "__lwMb", { value: hold, configurable: true });
  }
  var reg = hold[role];
  reg.set(id, null);
  var mask = cap - 1, n = cap * w;
  var i32 = null, pv = null;
  // Position wrap: -1 = 32 bits, 0x3FFFFFFF = 30 bits (word 71).
  var pmask = -1;
  // producer: the consumer's verdict is in, the offer is not repeated any more.
  // consumer: closed to offers for good (dispose(), terminate() on the handle, a
  // construction that failed). An answer does not close it, since a newer producer
  // may follow; nor does a fail-closed stop, which still refuses newer ones.
  var vd = false;
  // Run every off() once, after teardown. rethrow: the first throw reaches the
  // caller after all have run; otherwise every throw is dropped.
  function offAll(a, b, c, d, rethrow) {
    var fs = [a, b, c, d], err = null, bad = false;
    for (var q = 0; q < 4; q++) {
      if (fs[q] === null) continue;
      try { fs[q](); } catch (e) { if (!bad) { bad = true; err = e; } }
    }
    if (bad && rethrow) throw err;
  }
  function onOff(type, fn) {
    var o = transport.on(type, fn);
    if (typeof o !== "function") throw new Error(P + " transport.on() must return an off() function");
    return o;
  }

  if (role === "producer") {
    // gate: 0 SAB, -1 fallback (before the switch, or "transfer"), 4 RETIRED,
    // 5 REJECTED (a "shared" lane the consumer naked).
    var gate = -1;
    var open = false, credit = 0, fbn = 0, last = 0;
    var gen = hold.gen;
    // The last repeat of the offer did not go out: its post() threw.
    var owed = false;
    if (sab !== null) {
      i32 = new Int32Array(sab, 0, 96);
      pv = tcode === 1 ? new Float64Array(sab, 384, n) : new Int32Array(sab, 384, n);
      Atomics.store(i32, 33, 0);
      Atomics.store(i32, 65, 0);
      Atomics.store(i32, 66, cap);
      Atomics.store(i32, 67, w);
      Atomics.store(i32, 68, tcode);
      Atomics.store(i32, 69, slots);
      Atomics.store(i32, 70, slotB);
      Atomics.store(i32, 71, 1);
      if (slab) sv = slabView(sab);
      Atomics.store(i32, 64, gen);
    }
    var meta = { id: id, gen: gen, sab: sab };
    var offHello = null, offAck = null, offNak = null, offBye = null;
    // A fallback record may have gone out. Set before its post(), which can deliver
    // a bye, and never cleared, a throwing post() included.
    var sent = false;
    // Teardown of the SAB side: a consumer that has not handled the offer yet
    // finds it retired and ignores it; one that attached still delivers what was
    // published. The notify, sent whatever ARMED says, wakes a watched consumer
    // that sleeps on TAIL: it runs one more pass and does not wait on this SAB
    // again. One that is still arming finds STATE 1 after its wait (arm()). The
    // views go too: a listener left by a throwing off() must not pin the SAB.
    var drop = function () {
      if (i32 !== null) { Atomics.store(i32, 65, 1); Atomics.notify(i32, 32, 1); }
      sv = null;
      i32 = null; pv = null; meta.sab = null; sab = null;
    };
    // The window opens to CAP on the first consumer message for this lane: the
    // typed plane drops a record posted before the consumer's listener exists. An
    // ack or nak must carry this lane's gen. A hello has none, so before the
    // verdict it opens gen 1 only: a later producer may share its consumer with
    // an earlier one, whose records can still fill the fallback ring, and waits
    // for its own answer. No answer comes to an offer that did not go out: push()
    // then repeats it (slow). A bye can close the window again, only while no
    // record was sent, so CAP is right the next time too.
    var opened = function () { if (!open) { open = true; credit = cap; } };
    // Repeat the offer, for a consumer that may have missed the first one. The flag
    // is cleared before the post, not after it: that post() can deliver another
    // hello, whose own repeat may throw.
    var offer = function () {
      owed = false;
      try { transport.post("lw:mb:sab", meta); } catch (e) { owed = true; throw e; }
    };
    var fly = 0, att = false;   // rec post()s running; an attaching ack came inside one
    // The switch, once per lane: at the attaching ack, or when the outermost rec
    // post() it came inside ends. fbn is final from here on.
    var attach = function () {
      att = false;
      Atomics.store(i32, 33, fbn);    // FBN before the first TAIL store
      if ((Atomics.load(i32, 71) & 2) !== 0) pmask = 0x3FFFFFFF;
      gate = 0;
      if (mode === "auto") mode = "shared";
    };
    // Cold path of push: gate !== 0. Fallback: one lw:mb:rec per accepted
    // record (a fresh typed array of W elements), credit-bounded: FULL at 0.
    // Once the window is open, credit is always cap - (fbn - last). The copy
    // and post() can both run foreign code that pushes, attaches or ends this
    // lane. pushSlab() comes here too, with the slab arguments: a bad length
    // returns 3 right after the gate test (no repeat of a lost offer, `sent`
    // not set), and the record is words + len elements. Both kinds share the
    // one re-check after the copy, which reads gate AND credit. The fixed copy
    // keeps its old indent inside the `else`: those lines stay byte-equal to
    // the build before the slab.
    var slow = function (src, off, len, m, mo) {
      if (gate !== -1) return gate;
      if (slab && ((len >>> 0) !== len || len > slotW)) return 3;
      // With the window closed (never opened, or closed by a bye), a lost repeat
      // of the offer goes out first; a throw of its post() reaches the caller,
      // and the next push() tries again. With it open there is no repeat here: a
      // consumer made later would attach, while records sent to the one before it
      // are missing.
      if (credit === 0) { if (owed && !open) offer(); return 1; }
      var r = null;
      if (slab) {
        r = tcode === 1 ? new Float64Array(uw + len) : new Int32Array(uw + len);
        for (var q = 0; q < uw; q++) r[q] = m[mo + q];
        for (var j = 0; j < len; j++) r[uw + j] = src[off + j];
      } else {
      var v = tcode === 1 ? new Float64Array(w) : new Int32Array(w);
      for (var k = 0; k < w; k++) v[k] = src[off + k];
      }
      // Reading src ran code that attached or ended the lane, or took the last
      // credit: this record is not sent. After an attach that is a FULL with room in
      // the SAB; it loses nothing, and going on there would read src twice.
      if (gate !== -1 || credit === 0) return gate > 0 ? gate : 1;
      // Counted before post(): the ack for this record can come back inside it.
      sent = true; credit--; fbn = (fbn + 1) | 0; fly++;
      try {
        if (slab) transport.post("lw:mb:rec", { id: id, gen: gen, w: uw, s: slotW, r: r }); else
        transport.post("lw:mb:rec", { id: id, gen: gen, v: v });
      } catch (e) {
        // A throw accepts nothing: undo the count. fbn === last: the consumer has
        // already counted this record, so it did go out. A post() that sends and
        // then throws without that ack is out of contract: the undo is then wrong,
        // and accepted records can be lost.
        if (fbn !== last) { credit++; fbn = (fbn - 1) | 0; }
        throw e;
      } finally { if (--fly === 0 && att && gate === -1) attach(); }
      return 0;
    };
    // Retire the lane: close the gate, mark STATE retired and release the SAB
    // and its views (drop), free the id and move the transport's generation on,
    // then remove the four listeners, each once. rethrow: true = the first
    // throw of an off() reaches the caller (dispose), false = it is swallowed
    // (push: the caller gets the code 4; terminate(); a refusal or a bye from
    // the consumer). A retired lane stays as it is: its id may be in use again.
    var retire = function (rethrow) {
      if (gate === 4) return;
      gate = 4;
      drop();
      reg.delete(id); hold.gen++;
      var oh = offHello, oa = offAck, on = offNak, ob = offBye;
      offHello = null; offAck = null; offNak = null; offBye = null;
      offAll(oh, oa, on, ob, rethrow);
    };
    // Cold path of push: the re-read HEAD leaves no free slot. x = the distance.
    // Exactly CAP: 1 FULL while STATE is 0. STATE 1 means the consumer has
    // ended and takes no more records; any other distance means HEAD or TAIL is
    // corrupt. In both cases no record is written, the lane retires, 4 RETIRED.
    // push reads STATE only here. push() and drain() are kept short so that V8
    // still inlines both into one caller (npm run suite-run shows it).
    // push stores the HEAD copy (word 34) only when there is room: a
    // producer spinning on FULL then never writes to the line that holds TAIL.
    var full = function (x) { if (x === cap && Atomics.load(i32, 65) === 0) return 1; retire(false); return 4; };
    try {
      offHello = onOff("lw:mb:hello", function (m) {
        if (gate > 0 || !m || m.id !== id) return;
        // vd: this lane had its answer and gets no other. Only a bye can have closed
        // the window since, and this hello is the next consumer's.
        if (gen === 1 || vd) opened();
        // STATE 1 here: a consumer attached and then ended. A new one ignores a
        // retired SAB, and this lane would wait for an answer for ever. An offer with
        // no SAB gets one, the refusal. The views stay: the first consumer's ack may
        // still be on its way, and push() then goes to its SAB and ends with RETIRED.
        if (gen !== 1 && i32 !== null && Atomics.load(i32, 65) !== 0) meta.sab = null;
        if (!vd) offer();
      });
      // An ack or nak with another gen is for another producer: ignored.
      offAck = onOff("lw:mb:ack", function (m) {
        if (gate > 0 || !m || m.id !== id || m.gen !== gen) return;
        opened();
        var h = m.delivered;
        if (typeof h !== "number" || (h | 0) !== h) return;
        var d = (h - last) | 0;
        if (d < 0 || d > cap - credit) return;
        credit += d; last = h;
        if (m.attached === true && !vd && i32 !== null) { vd = true; if (fly === 0) attach(); else att = true; }
      });
      offNak = onOff("lw:mb:nak", function (m) {
        if (gate > 0 || !m || m.id !== id || m.gen !== gen) return;
        // The consumer has failed closed: it will never take a record, so the lane
        // ends here, in every mode.
        if (m.why === 7) { retire(false); return; }
        opened();
        if (vd) return;
        vd = true;
        drop();
        if (mode === "shared") gate = 5;
        else mode = "transfer";
      });
      // The consumer has ended (gen 0: it never learned one). On the fallback
      // with no record sent the window only closes, and the next consumer opens
      // it again. Otherwise the lane ends: its SAB is retired, or the next
      // consumer would miss records, and their credit never comes back.
      offBye = onOff("lw:mb:bye", function (m) {
        if (gate > 0 || !m || m.id !== id || (m.gen !== gen && m.gen !== 0)) return;
        if (gate === -1 && !sent) { open = false; credit = 0; return; }
        retire(false);
      });
      transport.post("lw:mb:sab", meta);
    } catch (e) {
      gate = 4;
      drop();
      reg.delete(id); hold.gen++;
      // Teardown first, off() last and once: e wins over a throwing off().
      var oh = offHello, oa = offAck, on = offNak, ob = offBye;
      offHello = null; offAck = null; offNak = null; offBye = null;
      offAll(oh, oa, on, ob, false);
      throw e;
    }

    // A sync transport can deliver that refusal (why 7), or a bye that ends the
    // lane, inside the constructor: the id is then already free and must stay
    // free. One that replays waiting messages inside on() delivers the refusal
    // before on() has returned the nak listener's off(), and before the bye
    // listener is installed: retire() could not run those two, so they run here.
    if (gate === 4) { var ol = offNak, ol2 = offBye; offNak = null; offBye = null; offAll(ol, ol2, null, null, false); }
    if (gate !== 4) reg.set(id, function () { retire(false); });
    // pending, producer: accepted and not yet known delivered. Never too low; lags
    // by one ack on the fallback. null: this end can no longer tell (retired,
    // REJECTED, STATE 1, a corrupt position). null is not zero.
    var unread = function () {
      if (gate > 0) return null;
      var f = (fbn - last) | 0;
      if (gate !== 0) return f;
      if (Atomics.load(i32, 65) !== 0) return null;
      var a = i32[32], b = Atomics.load(i32, 0), d = ((a - b) & pmask | (a | b) & ~pmask) >>> 0;
      return d > cap ? null : f + d;
    };
    if (slab) return {
      role: "producer", id: id,
      capacity: cap, words: uw, slotWords: slotW, type: type, byteLength: stride,
      get mode() { return mode; },
      get attached() { return gate === 0; },
      get pending() { return unread(); },
      // HOT. Copy `words` elements m[mo .. mo + words) and len elements
      // src[off .. off + len) into the next position: the fixed words and len to
      // its ring record, the payload to its slab slot. Then publish with one TAIL
      // store, as push(). Order: gate, length, FULL, copy, publish. len must be an
      // integer in [0, slotWords], else 3 and nothing changes (a BigInt or Symbol
      // len throws TypeError, also with nothing changed). Code 2 is never
      // returned. The local names differ from push()'s on purpose: each line of
      // push() still occurs once in the file.
      pushSlab: function (src, off, len, m, mo) {
        if (gate !== 0) return slow(src, off, len, m, mo);
        if ((len >>> 0) !== len || len > slotW) return 3;
        var at = i32[32];
        if (((at - i32[34]) >>> 0) >= cap) {
          var hd = Atomics.load(i32, 0), gap = ((at - hd) & pmask | (at | hd) & ~pmask) >>> 0;
          if (gap >= cap) return full(gap);
          i32[34] = hd;
        }
        var q = at & mask, r = q * w, e = q * slotW;
        for (var k = 0; k < uw; k++) pv[r + k] = m[mo + k];
        pv[r + uw] = len;
        for (var j = 0; j < len; j++) sv[e + j] = src[off + j];
        Atomics.store(i32, 32, (at + 1) & pmask);
        if (Atomics.load(i32, 72) !== 0) { Atomics.notify(i32, 32, 1); }
        return 0;
      },
      dispose: function () { retire(true); }
    };
    return {
      role: "producer", id: id,
      capacity: cap, words: uw, slotWords: slotW, type: type, byteLength: stride,
      get pending() { return unread(); },
      get mode() { return mode; },
      get attached() { return gate === 0; },
      // HOT. Copy W elements src[off .. off + W) into the next slot and publish
      // with one TAIL store. Returns 0 OK, 1 FULL, 5 REJECTED, or 4 RETIRED:
      // after dispose() or terminate() on the handle, when the re-read HEAD
      // shows that HEAD or TAIL is corrupt, when the ring is full and the
      // consumer has retired the lane, when the consumer answers that it had
      // already failed closed, and once its bye has come. After a bye a
      // REJECTED lane still returns 5, and one on the fallback with no record
      // sent returns FULL until the next consumer is here.
      // With a free slot push() does not read STATE: after the consumer ended
      // it returns OK until the bye comes or the ring is full, so at most CAP
      // records in the SAB are accepted and never delivered. The fallback has
      // no STATE: until the bye comes push() spends its credit there, then
      // returns FULL. Around the switch both can happen: at most 2 x CAP
      // records in all. HEAD is cached in word 34, in the SAB; neither HEAD nor
      // TAIL is ever kept in a JS field. ARMED is loaded after the TAIL store,
      // never reused from before it (a lost wake otherwise). Before the switch,
      // and on a "transfer" lane, it takes slow(). There a push() that finds
      // the window closed may repeat an offer whose post() threw. It accepts
      // nothing: it returns FULL, or throws if that post() throws again.
      push: function (src, off) {
        if (gate !== 0) return slow(src, off);
        var t = i32[32];
        if (((t - i32[34]) >>> 0) >= cap) {
          var h = Atomics.load(i32, 0), d = ((t - h) & pmask | (t | h) & ~pmask) >>> 0;
          if (d >= cap) return full(d);
          i32[34] = h;
        }
        var b = (t & mask) * w;
        for (var k = 0; k < w; k++) pv[b + k] = src[off + k];
        Atomics.store(i32, 32, (t + 1) & pmask);
        if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);
        return 0;
      },
      dispose: function () {
        if (gate === 4) return;
        retire(true);
      }
    };
  }

  var disposed = false, draining = false, dead = false, sw = 0, offSab = null, offRec = null;
  // Fallback ring: CAP records, allocated on the first lw:mb:rec. fbTail counts
  // records received, fbHead records delivered (both Int32, they wrap at 2^32);
  // acked is the count carried by the last fallback-drain ack whose post()
  // returned. While it differs from fbHead (an onRecord throw after some
  // deliveries, a throwing ack post(), or a throw in serve()), drain() runs the
  // fallback pass even with the ring empty, and the first such pass that
  // completes posts the current count (after terminate() it runs but posts
  // nothing). A kill or dispose inside onRecord also leaves it behind; nothing
  // is posted. A new producer starts all three again from 0 (adopt). On a slab
  // lane the ring is a plain array that holds each record's own typed array
  // (words + len elements, as it came); a delivered one's slot is set to null, so
  // the lane keeps no record it has delivered.
  var ring = null, fbHead = 0, fbTail = 0, acked = 0;
  // cg: the gen of the producer being served, 0 while unknown. sg: the highest
  // gen answered or parked; an offer up to it is ignored. nx: an offer that
  // waits until the records of the producer before it are delivered.
  var cg = 0, sg = 0, nx = null;
  // A record's own gen is not compared with cg.
  // sealed: terminate() ran. From then on hc is a private copy of the SAB header
  // (zeros before), and spv holds the payload view while a drain() that was
  // running finishes.
  var sealed = false, spv = null;
  // watch(): one wait machine, cold. A pass runs this lane's own drain() (run),
  // then arms on the SAB: ARMED = 1, TAIL, waitAsync, THEN STATE. pend counts
  // waits not yet woken; wv is the header a waiter sleeps on, null when there is
  // none or it was settled. due: one microtask pass at most is pending (poke).
  // inPass: a pass is running. spent: a failed pass has used its one free retry.
  // posting: fbDrain()'s ack post() is running, so a throw that reaches drain()
  // is the transport's, not onRecord's. own / hop: the self-notify of rewait()
  // may wake at once (Firefox); the pass after it then takes a task of its own
  // (defer()), whose channel closes when the task comes or its post() fails: an
  // open port1 keeps a Node process alive. With watch() never called it makes no
  // Atomics call and queues nothing.
  var canWait = wake !== "manual" && typeof Atomics !== "undefined" && typeof Atomics.waitAsync === "function";
  var watching = false, own = false, hop = false, inPass = false, pend = 0, wv = null, due = false, P0 = Promise.resolve(), posting = false, spent = false, run = null;
  function poke() { if ((watching || inPass) && !due) { due = true; P0.then(soon); } }
  function soon() { due = false; if (watching) pass(); }
  function settle() { if (wv !== null) { var x = wv; wv = null; Atomics.store(x, 72, 0); Atomics.notify(x, 32, 1); } }
  function onWake() {
    --pend;
    if (pend !== 0) return;
    if (wv !== null) { Atomics.store(wv, 72, 0); wv = null; }
    if (watching) { if (own) defer(); else pass(); }
  }
  function wait(hv, q) { wv = hv; pend++; q.value.then(onWake); }
  function notOwn() { own = false; }
  function turn() { hop = false; poke(); }
  function defer() {
    if (hop) return;
    hop = true;
    try {
      var ch = new MessageChannel();
      ch.port1.onmessage = function () { try { ch.port1.close(); } catch (e) { /* the turn must run */ } turn(); };
      ch.port2.postMessage(0);
      return;
    } catch (e) { try { ch.port1.close(); } catch (e2) { /* no channel, or close() threw */ } }
    try { setTimeout(turn, 0); return; } catch (e) {}
    turn();
  }
  function rewait(hv) {
    Atomics.store(hv, 72, 0);
    for (;;) { var q = Atomics.waitAsync(hv, 32, Atomics.load(hv, 32)); if (q.async) { wait(hv, q); break; } }
    Atomics.notify(hv, 32, 1);
    own = true; P0.then(notOwn);
  }
  function arm(hv, h) {
    try {
      Atomics.store(hv, 72, 1);
      if (Atomics.load(hv, 32) !== h) return rewait(hv);
      var q = Atomics.waitAsync(hv, 32, h);
      if (!q.async) return rewait(hv);
      wait(hv, q);
      if (Atomics.load(hv, 65) !== 0) settle();
    } catch (e) { Atomics.store(hv, 72, 0); watching = false; throw e; }
  }
  function pass() {
    if (draining) return;
    var hv = pv !== null && !sealed ? i32 : null, st = hv !== null ? Atomics.load(hv, 65) : 0, was = sealed, ok = false;
    inPass = true;
    try { run(); if (sealed && !was && watching) run(); ok = true; }
    finally {
      inPass = false;
      if (!ok && watching) {
        if (!spent) { spent = true; poke(); }
        else if (pv !== null && !sealed && i32 === hv && wv === null && st === 0) { var tt = Atomics.load(hv, 32); arm(hv, tt); }
      }
    }
    spent = false;
    if (!watching) return;
    if (sealed) { watching = false; return; }
    if (pv === null || i32 !== hv || st !== 0) return;
    if (sw === 0 && ((fbHead - Atomics.load(hv, 33)) | 0) < 0) return;
    if (wv !== null) return;
    arm(hv, Atomics.load(hv, 0));
  }
  // terminate() calls this: take nothing new, keep what already arrived. An
  // offer that waits is dropped without an answer. drain() still delivers the
  // fallback ring, then the SAB records published by now: always a prefix of
  // what push() accepted. It reads positions from hc, so a producer that still
  // runs cannot add to them. The SAB's HEAD then stays where it is (a record in
  // flight moves it once more), so that producer cannot overwrite them either.
  // The id is free at once; the views stay until dispose(), or until a drain()
  // that fails closed. The slab view sv stays as it is: later drains read the
  // slots of those records from it. pv is the stop flag of a running drain(),
  // not sv. A watched lane is woken and delivers what is left by itself: in one
  // last pass, a microtask later, or, when the pass that is running called
  // this, in a second drain() of that pass. Then its watch ends.
  function seal() {
    if (disposed || sealed) return;
    settle();
    poke();
    sealed = true; vd = true;
    nx = null;
    reg.delete(id);
    var os = offSab, orr = offRec; offSab = null; offRec = null;
    if (i32 !== null) {
      // TAIL before FBN. The producer stores FBN before its first TAIL, so a TAIL
      // that shows a record comes with the final FBN; the other order can miss it.
      hc[32] = Atomics.load(i32, 32);
      hc[33] = Atomics.load(i32, 33);
      hc[0] = Atomics.load(i32, 0);
      hc[65] = 1;
      Atomics.store(i32, 65, 1);
      // Called from inside drain(): that drain() still stores HEAD for the record
      // in flight into the SAB, so a swap now would leave the copy one behind and
      // deliver it twice. Clearing pv stops its loop after that record; reseat()
      // swaps when it ends.
      if (draining) { spv = pv; pv = null; } else i32 = hc;
    }
    offAll(os, orr, null, null, false);
  }
  // End of a drain() that was sealed from inside: take the HEAD it reached.
  function reseat() { hc[0] = Atomics.load(i32, 0); i32 = hc; pv = spv; spv = null; }
  // The bye of a consumer that took nothing: one microtask later, and only if no new
  // consumer has the id by then. Sent behind that one's hello, it would close the
  // window the hello opened. No caller is left, so a throw is dropped.
  function later(g) {
    queueMicrotask(function () {
      if (reg.has(id)) return;
      try { transport.post("lw:mb:bye", { id: id, gen: g }); } catch (e) { /* dropped */ }
    });
  }
  // Fail closed: end the watch, mark STATE retired if attached, deliver nothing
  // more, ever (drain returns 0; no record is taken). The id and the listeners
  // go at dispose() or terminate(); until then a later producer is refused with
  // why 7 when its offer comes. One whose offer was waiting is refused right
  // here; with none waiting the producer served gets a bye, unless terminate()
  // ran. Both after the teardown: post() may throw. The throw reaches the
  // caller of drain(), or the transport when a record it delivered ended the
  // lane. When the ring could not be allocated, that error goes out instead.
  function kill() {
    var x = nx;
    watching = false; settle();
    dead = true; nx = null;
    if (i32 !== null) Atomics.store(i32, 65, 1);
    sv = null;
    i32 = null; pv = null; ring = null; spv = null; hc = null;
    if (x !== null) transport.post("lw:mb:nak", { id: id, gen: x.gen, why: 7 });
    // No offer waits: the producer served until now would wait for credit for ever.
    else if (!sealed) transport.post("lw:mb:bye", { id: id, gen: cg });
  }
  // Deliver the fallback ring; a pass that completes then posts one ack with the
  // cumulative delivered count of this producer (fbHead), not a per-drain amount.
  // It carries that producer's gen, or 1 while none is known. A sealed lane posts
  // none. A slab record r is delivered as onRecord(r, words, r.length - words,
  // r, 0): the payload and the fixed words are both in r.
  function fbDrain() {
    var c = 0, g = cg;
    while (fbHead !== fbTail) {
      if (slab) {
        var r = ring[fbHead & mask];
        onRecord(r, uw, r.length - uw, r, 0);
        if (ring !== null) ring[fbHead & mask] = null;
      } else onRecord(ring, (fbHead & mask) * w);
      fbHead = (fbHead + 1) | 0;
      c++;
      if (dead) return c;               // disposed or killed from inside the callback
    }
    posting = true;
    if (!sealed) transport.post("lw:mb:ack", { id: id, gen: cg || 1, delivered: fbHead, attached: pv !== null });
    // That post() may have delivered a new producer's offer: its counts started
    // again, and serve() has set acked (it differs when the answer was lost).
    if (cg === g) acked = fbHead;
    posting = false;
    return c;
  }
  // The SAB pass of drain() on a slab lane, for the fill records after HEAD: c is
  // the count drain() has delivered so far. A record's length is the last word of
  // its ring record; it must be an integer in [0, slotWords], read through >>> 0
  // so that an f64 length never crosses the call as a double. A bad one fails
  // closed: no callback for it, HEAD stays on it. Else onRecord(slab view, slot
  // offset, len, payload view, record offset), then HEAD, as the fixed loop; it
  // stops when pv turns null inside the callback. fill is passed, not the end
  // position: beside an old producer it can be past 2^30, a boxed number where
  // a Smi is 31 bits.
  function slabDrain(hv, v, fill, c) {
    var sl = sv, pos = hv[0], pm = pmask;
    for (; fill > 0 && pv !== null; fill--) {
      var q = pos & mask, r = q * w, x = v[r + uw], ln = x >>> 0;
      if (ln !== x || ln > slotW) { kill(); break; }
      onRecord(sl, q * slotW, ln, v, r);
      pos = (pos + 1) & pm;
      Atomics.store(hv, 0, pos);
      c++;
    }
    return c;
  }
  // pending, consumer: what the next drain() delivers if nothing else arrives.
  // null: this end can no longer tell (dead, a corrupt TAIL). null is not zero.
  function held() {
    if (dead) return null;
    var f = (fbTail - fbHead) | 0;
    if (i32 === null) return f;
    var hv = sealed ? hc : i32, x = Atomics.load(hv, 32), y = i32[0], d = (x - y) & pmask | (x | y) & ~pmask;
    if (d < 0 || d > cap) return null;
    return sw === 1 || Atomics.load(hv, 33) === fbTail ? f + d : f;
  }
  // First SAB read: every fallback record (FBN of them) must be delivered.
  function fbGate(hv) {
    var d = (fbHead - Atomics.load(hv, 33)) | 0;
    if (d === 0) { sw = 1; return true; }
    // More delivered than the producer sent; or, on a sealed lane, fewer arrived
    // than it sent: the missing ones cannot arrive any more, so the SAB records
    // behind them are dropped rather than delivered with a gap.
    if (d > 0 || sealed) kill();
    // A newer producer's offer is here, and messages arrive in order: with the ring
    // empty, the missing ones were lost on the way. Records in the ring came
    // inside the ack post() just now: the next drain() delivers them first.
    else if (nx !== null && fbTail === fbHead) kill();
    return false;
  }
  // Answer the offer in nx: attach and ack, or nak with the reason; mode follows
  // the answer. An offer whose SAB is already retired gets none, but its producer
  // is the one served from here on: records it sent may be on their way.
  function serve() {
    var g = nx.gen, buf = nx.sab, a = acked, len = -1, hv = null, why = 0;
    nx = null; cg = g;
    // Unsent until the answer's post() has returned. After a throw on the way (that
    // post(), or no memory or stack for a view) acked differs from fbHead, so the next
    // drain() posts an ack for this producer: without one its window may never open.
    acked = ~fbHead;
    if (share) { try { len = sabLen.call(buf); } catch (e) { len = -1; } }  // not a real SAB
    if (len < 0) why = 6;
    else {
      if (len >= 384) {
        hv = new Int32Array(buf, 0, 96);
        if (Atomics.load(hv, 65) !== 0) { acked = a; return; }
      }
      if (len !== stride || Atomics.load(hv, 69) !== slots || Atomics.load(hv, 70) !== slotB) why = 1;
      else if (Atomics.load(hv, 66) !== cap) why = 2;
      else if (Atomics.load(hv, 67) !== w) why = 3;
      else if (Atomics.load(hv, 68) !== tcode) why = 4;
      else if (Atomics.load(hv, 64) !== g) why = 5;
    }
    sg = g;
    if (why === 0) {
      // All the views or none: with one missing, that ack says attached false and
      // this producer stays on the fallback.
      var v = tcode === 1 ? new Float64Array(buf, 384, n) : new Int32Array(buf, 384, n), sl = slab ? slabView(buf) : null;
      // After the views (a throw there attaches nothing), before the ack.
      pmask = -1;
      if ((Atomics.load(hv, 71) & 1) !== 0) { Atomics.store(hv, 71, 3); pmask = 0x3FFFFFFF; }
      i32 = hv; pv = v; sv = sl;
      mode = "shared";
    } else mode = "transfer";
    if (why === 0) transport.post("lw:mb:ack", { id: id, gen: g, delivered: fbHead, attached: true });
    else transport.post("lw:mb:nak", { id: id, gen: g, why: why });
    // Inside that post() a newer producer may have taken this one's place: acked
    // is then its own, and may say that its answer was lost.
    if (cg === g) acked = a;
  }
  // Move on to the newer producer whose offer is in nx. While records of the one
  // before it are left, a record in flight included, the offer waits: the drain()
  // that delivers the last of them calls this again. Then the old SAB is let go,
  // marked retired, any wait on it is ended, and the counts start from 0, like the
  // new producer's own. A watched lane goes on with the new one: its next pass is
  // queued before the answer goes out, so it comes also when that post() throws.
  // The offer of the producer served already is here when a throw (no stack) kept it
  // from serve(): it gets its answer, and the counts of its records stay.
  // Inside a pass over the SAB an offer always waits: a corrupt word can read as "no
  // records left", and another pmask under drain()'s loop could keep it from ending.
  function adopt() {
    if (nx.gen === (cg || 1)) { poke(); serve(); return; }
    if (draining && sw === 1 || fbTail !== fbHead || (i32 !== null && Atomics.load(i32, 32) !== Atomics.load(i32, 0))) { sg = nx.gen; return; }
    if (i32 !== null) Atomics.store(i32, 65, 1);
    settle();
    sv = null;
    i32 = null; pv = null;
    fbHead = 0; fbTail = 0; acked = 0; sw = 0;
    poke();
    serve();
  }
  try {
    offSab = onOff("lw:mb:sab", function (m) {
      if (vd || !m || m.id !== id) return;
      var g = m.gen;
      // Not a generation at all: refused, and nothing here changes.
      if (typeof g !== "number" || (g | 0) !== g || g < 1) {
        if (!dead) transport.post("lw:mb:nak", { id: id, gen: g, why: 5 });
        return;
      }
      if (g <= sg) return;
      // Failed closed: refuse every later producer. Gen 1 gets no answer.
      if (dead) {
        if (g > 1) { transport.post("lw:mb:nak", { id: id, gen: g, why: 7 }); sg = g; }
        return;
      }
      // A copy: a sync transport passes the producer's own object, which changes
      // when that producer ends.
      nx = { gen: g, sab: m.sab };
      // The pass of a watched lane is queued first, as in adopt(). No producer known
      // yet counts as gen 1: adopt() then checks for records left.
      poke();
      if (g === (cg || 1)) serve(); else adopt();
    });
    offRec = onOff("lw:mb:rec", function (m) {
      if (dead || sealed || !m || m.id !== id) return;
      var v = slab ? m.r : m.v;
      if (!(tcode === 1 ? v instanceof Float64Array : v instanceof Int32Array) || (slab ? m.w !== uw || m.s !== slotW || v.length < uw || v.length > uw + slotW : v.length !== w) ||
          sw !== 0 || ((fbTail - fbHead) | 0) >= cap) { kill(); return; }   // malformed, after the switch, or overflow
      // No memory for the ring: this record is lost and a later one would hide the
      // gap, so the lane fails closed and the error goes on to the transport.
      if (ring === null) {
        try { ring = slab ? [] : tcode === 1 ? new Float64Array(n) : new Int32Array(n); }
        catch (e) { try { kill(); } catch (e2) { /* e wins */ } throw e; }
      }
      var b = (fbTail & mask) * w;
      if (slab) ring[fbTail & mask] = v;
      else for (var k = 0; k < w; k++) ring[b + k] = v[k];
      fbTail = (fbTail + 1) | 0;
      if (pv === null) mode = "transfer";   // an offer that attaches later sets "shared"
      // A record can come before any offer, when this consumer was made after the
      // producer had its answer: that producer offers no more, and acks must carry
      // its gen.
      if (cg === 0) cg = m.gen | 0;
      poke();
    });
    transport.post("lw:mb:hello", { id: id });
  } catch (e) {
    // A sync transport may have attached inside post().
    // It may have delivered records too. Read before the teardown, like dispose().
    var took = pv !== null || fbTail !== 0;
    disposed = true; dead = true; vd = true;
    nx = null;
    reg.delete(id);
    // A producer that already got the attaching ack must see the lane retired.
    if (i32 !== null) Atomics.store(i32, 65, 1);
    sv = null;
    i32 = null; pv = null; ring = null; hc = null;
    // Teardown first, off() last and once: e wins over a throwing off().
    var os = offSab, orr = offRec; offSab = null; offRec = null;
    offAll(os, orr, null, null, false);
    // The hello may have gone out: the producer must learn that nobody is here. After
    // an attach or a record, at once: later() says nothing when the caller makes a new
    // consumer next, and that one would go on with records missing. With no rec
    // listener no hello went out.
    if (orr !== null) {
      if (!took) later(cg);
      else try { transport.post("lw:mb:bye", { id: id, gen: cg }); } catch (e2) { /* e wins */ }
    }
    throw e;
  }

  reg.set(id, seal);
  var api = {
    get watching() { return watching; },
    watch: function () {
      if (dead || sealed || !canWait || typeof Atomics.waitAsync !== "function") return false;
      watching = true; if (!inPass) { spent = false; poke(); }
      return true;
    },
    unwatch: function () { watching = false; settle(); },
    role: "consumer", id: id,
    capacity: cap, words: uw, slotWords: slotW, type: type, byteLength: stride,
    get pending() { return held(); },
    // mode: as configured, "shared" once attached, "transfer" after a refusal or a
    // fallback record taken while not attached. One consumer can serve several
    // producers in turn, and mode can change with each.
    get mode() { return mode; },
    // attached: this end holds the SAB views. terminate() does not clear it;
    // dispose() and a fail-closed stop do, the drop after a gap (below) included.
    // While a new producer's offer waits it is still about the old producer's SAB;
    // then it follows the new offer (false if that one was refused, retired, or its
    // views could not be made).
    get attached() { return pv !== null || spv !== null; },
    // Deliver every record received or published before this call:
    // onRecord(view, offset) with the record at view[offset .. offset + W).
    // Fallback records come first (`view` is the lane's fallback ring), then
    // the SAB's (`view` is the payload view at byte 384). A slab lane calls
    // onRecord(view, offset, len, fixed, fixedOffset): the payload is
    // view[offset .. offset + len), the fixed words fixed[fixedOffset .. +
    // words); on the SAB view is the slab view and fixed the payload view, on
    // the fallback both are the record's own array (offset = words, fixedOffset
    // = 0). A bad slab length fails closed (slabDrain). The views are live only
    // inside the callback; HEAD (fbHead on the fallback) is stored after it
    // returns, so a throw leaves that record to be redelivered by the next
    // drain(). That throw ends the watch too, whoever called drain(): pass(),
    // which runs this same function on a watched lane, or the user. A throw of
    // the ack's post() or of an answer's does not end it. A fallback pass that
    // completes posts one lw:mb:ack carrying the cumulative delivered count of
    // the current producer. Once the records of a replaced producer are all
    // delivered, drain() answers the new one's offer as its last step; if that
    // post() throws, so does drain(), and the next one posts an ack instead. A
    // drain() that fails closed posts a bye or a nak why 7, unless terminate()
    // ran: it throws too if that post() does, and nothing repeats it. Returns
    // the count delivered; 0 when disposed, dead or nested. The SAB is read
    // only once FBN fallback records were delivered. A TAIL outside [HEAD, HEAD
    // + CAP] is corrupt: mark STATE retired, detach (attached -> false) and
    // deliver nothing more, ever (fail closed). The same happens to SAB records
    // behind fallback records that were lost on the way, once a new producer's
    // offer shows that they were. After terminate() on the handle it posts no
    // ack and delivers only what this end had received, or could see published
    // in the SAB, when terminate() ran: always a prefix of what push()
    // accepted. Fallback records still in flight then are lost. The SAB records
    // behind them (at most CAP) are dropped by the drain() that reaches them,
    // which turns `attached` false; with no SAB record behind them nothing
    // reports the loss. Called inside onRecord, terminate() ends a SAB pass
    // after that record; the next drain() delivers the rest (a watched lane
    // runs it by itself).
    drain: function () {
      if (draining || dead) return 0;
      draining = true;
      var c = 0;
      try {
        if (fbTail !== fbHead || acked !== fbHead) c = fbDrain();
        if (pv === null) return c;
        var hv = i32, v = pv, h = hv[0], end = Atomics.load(hv, 32), fill = (end - h) & pmask | (end | h) & ~pmask;
        if (fill >>> 0 > cap) {
          kill();
          return c;
        }
        if (sw === 0 && fill && !fbGate(hv)) return c;
        if (slab) return slabDrain(hv, v, fill, c);
        while (h !== end) {
          onRecord(v, (h & mask) * w);
          h = (h + 1) & pmask;
          Atomics.store(hv, 0, h);
          c++;
          if (pv === null) break;       // disposed, killed or sealed from inside the callback
        }
      } catch (e) {
        if (posting) posting = false;
        else { watching = false; settle(); }
        throw e;
      } finally {
        draining = false;
        if (spv !== null) reseat();
        if (nx !== null) adopt();
      }
      return c;
    },
    dispose: function () {
      if (disposed) return;
      // Read before the teardown. No bye after kill(), which has told the producer, or
      // from a sealed lane. With an offer waiting, the producer served has ended and
      // the one that waits has sent nothing. The offer of the producer served itself
      // (see adopt()) is no such offer. It stays in nx until settle() is over: should
      // that throw, the next drain() still answers it.
      var say = !dead && !sealed && nx === null, took = pv !== null || fbTail !== 0;
      watching = false; settle();
      if (nx !== null && nx.gen === (cg || 1)) say = !dead && !sealed;
      disposed = true; dead = true; vd = true;
      nx = null;
      // A sealed lane already freed its id; a new lane may hold it now.
      if (!sealed) reg.delete(id);
      if (i32 !== null) Atomics.store(i32, 65, 1);
      sv = null;
      i32 = null; pv = null; ring = null; spv = null; hc = null;
      var os = offSab, orr = offRec; offSab = null; offRec = null;
      // Once, after the teardown: the first throw reaches the caller, after every off().
      if (say) {
        if (!took) later(cg);
        else try { transport.post("lw:mb:bye", { id: id, gen: cg }); } catch (e) {
          offAll(os, orr, null, null, false);
          throw e;
        }
      }
      offAll(os, orr, null, null, true);
    }
  };
  run = api.drain;
  return api;
}

// Push outcomes as non-writable statics on a mailbox factory (the export and
// the worker's ctx.mailbox). Self-contained: serialized into the runtime too.
function defineMailboxCodes(fn) {
  var names = ["OK", "FULL", "SLAB_EXHAUSTED", "SLOT_TOO_SMALL", "RETIRED", "REJECTED"];
  for (var i = 0; i < names.length; i++) {
    Object.defineProperty(fn, names[i], { value: i, enumerable: true, writable: false, configurable: false });
  }
  return fn;
}

// ---------------------------------------------------------------------------
// mpmc(): the pull-mode queue. Main pushes jobs, any free worker of the set
// takes the next one, main settles each job once. Main's end is mpmc(), a worker's is
// ctx.mpmc() (makeMpmcWorker). Two modes: "shared", which this text describes first,
// and "transfer" without shared memory, below. Main chooses, the worker's end learns it
// from the first message.
//
// The ring is Dmitry Vyukov's bounded MPMC queue (one sequence number per cell,
// one CAS per operation, full is an answer and not a wait):
// https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
// (archived copy; the site itself has lapsed). A cell carries a ticket, not the
// job: the job lies in the job table, in the slot the ticket names.
//
// One SharedArrayBuffer per generation, never reused. Int32 words of its header:
//   0 DEQ   32 ENQ   64 EPOCH (futex word)   96 WAITERS
//   128 STATE (0 live, 1 sealed)   129 CAP   130 WORDS   131 TYPE (0 i32, 1 f64)
//   132 GEN (stored last; the first generation is 1)
// The first five lines start 128 B apart, so none of them shares a line or an
// adjacent-line prefetch pair with another.
//   Cell of position p: seq at 160 + 2 * (p & (CAP - 1)), ticket at + 1.
//     seq = p: free for the push of p. seq = p + 1: holds the ticket of p.
//     Positions, seq values and EPOCH stay in [0, 2^30), a small integer on every
//     engine: each step is & 0x3FFFFFFF, each comparison ((a - b) << 2) >> 2.
//   Job table at byte T = (640 + 8 * CAP + 127) & ~127, one slot per
//     stride = 8 + ((WORDS * elt + 7) & ~7) bytes: OWNER at + 0, LENGTH at + 4
//     (both Int32), payload at + 8. elt = 4 (i32) or 8 (f64). The whole is
//     rounded up to 128 and is at most 2^30 bytes.
// Claim (a worker, or main in seal()): CAS on DEQ when seq === p + 1, read the
//   ticket, store seq = p + CAP (wrapped); a worker then stores OWNER = its id, and
//   OWNER = -id (the finished mark) when it no longer reads the slot.
// Ticket: slot | use << log2(CAP). use counts the accepted jobs of that slot from
//   0 and wraps so that a ticket stays below 2^30, a small integer on every
//   engine. The value comes back after 2^30 / CAP uses of its slot: a duplicate
//   that arrives later than that settles the wrong job (accepted limit).
// Wake: publish, then load WAITERS; not 0: bump EPOCH and notify all. All, because a
//   worker that waits here can have a busy thread (other work of its own, or a handler
//   that a drain() by hand runs), and main cannot know which. A worker does it the other
//   way round: WAITERS + 1, read EPOCH, look at the ring again, wait.
//   Only main moves EPOCH, so the CAS of a bump cannot fail; Atomics.store would do too.
//
// A worker that is lost (its handle was terminated, or its end left) changes the
// generation. It can have stopped between any two of its steps, and a terminated one
// can still write for a moment, so nothing is repaired in place: main makes a new
// memory, seals the old one and never writes into its job table again. Per job that is
// not settled:
//   nobody had claimed it: main takes it back, by claiming it, and puts it into the
//     new ring, before all others and in the old order.
//   its OWNER is a worker that is left: kept. It is in no ring; that worker goes on
//     with it in the old memory, and settle() waits for no mark.
//   anything else: issued again, from main's private table, and counted in `reissued`;
//     or, once options.maxReissues is used up, given up: in no ring, still `pending`.
// The workers that are left get the new memory under the id they have; nobody waits for
// them. A job that is issued again may have run: its worker died after it had sent the
// result, or before it had stored its mark, or it is a live one that has claimed and not
// stored OWNER yet. So a job runs at least once and its result can come twice; settle()
// takes the first.
//
// Messages ("lw:mq:*" is reserved; id = the queue's id; k = the number of the
// worker's end on its ctx, from 1; w = the worker id main gives that end, from 1,
// never given twice in the life of a queue, nor on one handle: its registry counts too):
//   worker -> main: lw:mq:hello { id, k }, lw:mq:no { id, k, why } (it refuses the
//   memory), lw:mq:left { id, k }.
//   main -> worker: lw:mq:join { id } (asks for the hellos), lw:mq:gen { id, k, w,
//   g, sab } (the memory of generation g), lw:mq:end { id, k, w } (over for good).
// Either side can be first: the one that comes second finds the other.
// A lw:mq:end can come late, when a new worker's end has the same k. So w says which one
// it is for: an end hears its own w or a higher one. One that has no memory is not over
// then, but it refuses a lw:mq:gen with that w or a lower one.
//
// Mode "transfer": no ring, no generation, no Atomics. The jobs wait on main, and main
// posts each one, with a copy of its payload, to an end that wants jobs and has a free
// place (mpmcTransfer). A loss changes nothing for the others: main has every job until
// it is settled, and posts those of the lost end again. hello, no, left, join and end are
// as above. The others:
//   main -> worker: lw:mq:gen { id, k, w, g: 0, mode: "transfer", cap, words, type }
//   (cap, words and type as in words 129 to 131), lw:mq:job { id, k, w, t, n, p } (t the
//   ticket, p an array of n elements).
//   worker -> main, all { id, k, w }: lw:mq:want + { n } (send jobs, I have n places in
//   all), lw:mq:stop (send no more), lw:mq:done + { n } (n places are free again),
//   lw:mq:back + { t } (job t did not start here).
// The end that is told w answers with it: a message with another w is about jobs that
// main has given to somebody else since, and is ignored.
// ---------------------------------------------------------------------------

// The option checks of both ends and the geometry above, from one text. It MUST be
// self-contained: the worker's end gets it through .toString(). keys = the option
// names that end knows. Every throw is before the first state write.
function mpmcShape(layout, options, keys) {
  var P = "lite-worker: mpmc";
  // Edit distance, for "did you mean".
  function far(a, b) {
    var prev = [], x, y;
    for (x = 0; x <= b.length; x++) prev.push(x);
    for (y = 1; y <= a.length; y++) {
      var line = [y];
      for (x = 1; x <= b.length; x++) line.push(Math.min(prev[x] + 1, line[x - 1] + 1, prev[x - 1] + (a[y - 1] === b[x - 1] ? 0 : 1)));
      prev = line;
    }
    return prev[b.length];
  }
  function check(o, what, names) {
    var proto = o !== null && typeof o === "object" ? Object.getPrototypeOf(o) : undefined;
    if ((proto !== null && proto !== Object.prototype) || Object.getOwnPropertySymbols(o).length > 0) {
      throw new Error(P + " " + what + " must be a plain object");
    }
    Object.getOwnPropertyNames(o).forEach(function (key) {
      if (names.indexOf(key) !== -1) return;
      var near = "", least = 3;
      names.forEach(function (name) {
        var n = far(key.toLowerCase(), name.toLowerCase());
        if (n < least) { least = n; near = name; }
      });
      throw new Error(P + " " + what + " has unknown key '" + key + "'" + (near === "" ? "" : " (did you mean '" + near + "'?)"));
    });
    // Only own keys are read: a key inherited from a polluted prototype throws.
    names.forEach(function (name) {
      if (name in o && !Object.prototype.hasOwnProperty.call(o, name)) {
        throw new Error(P + " " + what + "." + name + " is inherited (only own keys are read)");
      }
    });
  }
  check(layout, "layout", ["capacity", "words", "type"]);
  check(options, "options", keys);
  var cap = layout.capacity, words = layout.words, type = layout.type, id = options.id;
  if (typeof cap !== "number" || (cap | 0) !== cap || cap < 2 || cap > 65536 || (cap & (cap - 1)) !== 0) {
    throw new Error(P + " layout.capacity must be a power of two in [2, 65536]");
  }
  if (typeof words !== "number" || (words | 0) !== words || words < 1) {
    throw new Error(P + " layout.words must be an integer >= 1");
  }
  if (type === undefined) type = "i32";
  if (type !== "i32" && type !== "f64") throw new Error(P + " layout.type must be 'i32' or 'f64'");
  if (id === undefined) id = 0;
  // At most 2^30 - 1: a small integer on every engine, as the id of a mailbox.
  if (typeof id !== "number" || (id | 0) !== id || id < 0 || id > 0x3FFFFFFF) {
    throw new Error(P + " options.id must be an integer in [0, 2^30 - 1]");
  }
  // Plain arithmetic up to the limit check: the products can leave the Int32 range.
  var elt = type === "f64" ? 8 : 4;
  var table = (640 + 8 * cap + 127) & ~127, stride = 8 + Math.ceil(words * elt / 8) * 8;
  if (table + cap * stride > 0x40000000) throw new Error(P + " capacity * words needs more than 2^30 bytes");
  return {
    id: id, cap: cap, words: words, type: type, tcode: elt === 8 ? 1 : 0, elt: elt,
    bits: 31 - Math.clz32(cap),                     // log2(CAP): the slot's bits in a ticket
    table: table, stride: stride,                   // bytes
    bytes: (table + cap * stride + 127) & ~127      // the whole SharedArrayBuffer
  };
}

// ---------------------------------------------------------------------------
// The worker's end of mpmc(). Serialized into the runtime via .toString(), so it
// MUST be self-contained: only its arguments and worker globals. `shape` is
// mpmcShape. One such end serves one queue of main; the memory comes in a lw:mq:gen
// message, before that (and for good after an end) `i32` is null. In mode "transfer" the
// message brings no memory: see the last part.
//
// Held jobs. A job that onJob did not finish keeps one of `inflight` places. A place
// has TWO memories: the payload view of the generation the job was first claimed
// from, which the handler reads, and the header view of the latest one this end
// claimed the same ticket from, which gets the finished mark. They differ only after
// main has moved to a new memory and put the job of an end it took for dead into the
// ring again. Such a second claim runs nothing: it only moves the mark, or main
// would wait for a mark in the new memory for ever. A place is found by its ticket,
// never by its slot: a slot can hold another job by then.
//
// At the stack limit any call can throw, and so can a loop between two turns. From the
// CAS on nobody else can take the job, so claim() writes it into a free place at once,
// with no call between. The rest of the claim (the cell, OWNER, the search for a second
// claim) is place(), and what is cut short is made again by the next drain(), or by a pass
// after watch(). Until the job has run its place is `thrown`: a job whose call was cut
// short comes again, like one whose handler threw.
//
// Sleeping. WAITERS + 1, read EPOCH, look at the ring again, look at STATE, then
// wait on the EPOCH that was read. Main publishes first and looks at WAITERS then,
// so a job is either seen by that second look, or main sees the sleeper and moves
// EPOCH (the wait then does not start, or it ends).
//
// A push() wakes every sleeper. So a wait that main has not notified saw an empty ring
// after the last publish (or main still owes that wake: wakeOwed), and an end that
// cannot use its wake (its places are full, it has stopped watching, its handler keeps
// the thread) owes nobody anything: each of the others looks at the ring by itself. A
// wait cannot be taken back: the next watch() goes on with it.
//
// A pass gives the thread back after 128 looks at the ring, or a busy queue would
// keep this worker from its messages. The count goes on over passes that a done()
// queued in the same task. It counts jobs, not time. The pass goes on in a task of
// its own by a wait on a private word that it notifies itself. EPOCH cannot serve
// for that: the notify could reach another worker, and this one would then sleep
// beside a job.
//
// Without shared memory. The first drain() or watch() says "want" and main sends jobs,
// never more than `inflight` that are not done. They wait in a box for a pass or a
// drain(): onJob does not run inside a message. A drain() never says "stop", or each job
// would arrive after it and go back. unwatch() and a throw of onJob say it, and send back
// what has not started; the job that threw stays, with its place. An end that is driven by
// drain() and stops calling it keeps what is in its box, and main cannot tell.
// ---------------------------------------------------------------------------
function makeMpmcWorker(ctx, layout, options, shape) {
  var P = "lite-worker: mpmc";
  // --- cold validation: every throw fires before the first state write -----
  var opt = options === undefined ? {} : options;
  var G = shape(layout, opt, ["id", "inflight", "wake", "onJob"]);
  var id = G.id, cap = G.cap, mask = cap - 1;
  var onJob = opt.onJob, inflight = opt.inflight, wake = opt.wake;
  if (typeof onJob !== "function") throw new Error(P + " needs options.onJob(view, offset, length, ticket)");
  if (inflight === undefined) inflight = 1;
  if (typeof inflight !== "number" || (inflight | 0) !== inflight || inflight < 1 || inflight > cap) {
    throw new Error(P + " options.inflight must be an integer in [1, layout.capacity]");
  }
  if (wake !== undefined && wake !== "auto" && wake !== "manual") throw new Error(P + " options.wake must be 'auto' or 'manual'");
  if (!ctx || typeof ctx.post !== "function" || typeof ctx.on !== "function") throw new Error(P + " needs a ctx with post()/on()");
  // The number of this end on its ctx, over all queue ids. Main gives a worker id per
  // number, so two ends never share one.
  var ends = ctx.__lwMqk;
  if (ends === undefined) {
    if (!Object.isExtensible(ctx)) throw new Error(P + " needs an extensible ctx (it keeps a hidden count of the ends)");
    ends = { n: 0 };
    Object.defineProperty(ctx, "__lwMqk", { value: ends, configurable: true });
  }
  var k = ++ends.n;

  // OWNER of slot s is Int32 word TW + s * SW, its payload starts at element
  // s * PE + P0 of a view over the job table: the arithmetic of main's end.
  var TW = G.table >> 2, SW = G.stride >> 2, PE = G.stride / G.elt, P0 = 8 / G.elt;
  // The memory in use, its generation, the worker id; without a memory wid is that of the
  // last lw:mq:end. It never goes down.
  var i32 = null, pv = null, gen = 0, wid = 0;
  // A lw:mq:gen whose handling was cut short. Main will not send it again, so the next
  // drain(), watch() or pass takes it up: again(). unsaid: the reason, if it was refused and
  // that post() threw.
  var missed = null, unsaid = "";
  var over = false, gone = false, leaving = false, offs = [];   // over: no more work, for good; gone: disposed; leaving: inside dispose()

  // --- the places ------------------------------------------------------------
  var tix = new Int32Array(inflight).fill(-1);   // the ticket, -1: free
  var lens = new Int32Array(inflight), who = new Int32Array(inflight);   // LENGTH; the worker id in OWNER
  var views = [], marks = [];                    // the payload view it reads; the header view that takes its mark
  for (var j = 0; j < inflight; j++) { views.push(null); marks.push(null); }
  var nheld = 0, thrown = -1, running = false;   // thrown: the place whose job is to be delivered, or delivered again; running: inside onJob
  // What the claim of place `thrown` still has to do: >= 0 its position, the cell is not
  // given back; -2 the cell is, not the rest; -1 nothing.
  var cellp = -1;

  // --- the watch -------------------------------------------------------------
  // due: a microtask pass is queued. full: the last pass stopped because no place was
  // free. used: looks at the ring since the last task of the watch's own. wv: the
  // memory a wait is outstanding on. turning: the pass goes on in a task that is on
  // its way; cell / own: its private word, and whether its notify may wake at once.
  var watching = false, due = false, full = false, used = 0, wv = null;
  var turning = false, cell = null, own = false, now = Promise.resolve();

  // --- without shared memory -------------------------------------------------
  // xfer: main said mode "transfer", so it posts the jobs. box: those that came and have
  // not started, first in, first out. wanting: this end takes jobs. asked: what main has
  // heard of that. The other things main has to hear are `freed` places, `back` (a job on
  // its way back) and a box while nothing is wanted.
  // tries: the passes in a row that could not say all of it.
  var xfer = false, box = [], wanting = false, asked = false, freed = 0, back = null, sending = false, tries = 0;

  function drop(i) {
    tix[i] = -1; views[i] = null; marks[i] = null; nheld--;
    if (thrown === i) { thrown = -1; cellp = -1; }
  }
  function finish(i) {
    if (!xfer) Atomics.store(marks[i], TW + (tix[i] & mask) * SW, -who[i]);
    // No call between these. From the mark on main can use the slot again, so neither the
    // job nor the mark may come a second time. Without shared memory main counts the place
    // as filled until it hears of `freed`.
    tix[i] = -1; views[i] = null; marks[i] = null; nheld--;
    if (xfer) freed++;
    if (i === thrown) { thrown = -1; cellp = -1; }
  }

  // Take the next job into the free place f: its ticket, or -1 when the ring is empty. No
  // call from the CAS to the last of these writes. While OWNER is still 0 a recovery takes
  // the job for lost and issues it again.
  function claim(f) {
    var h = i32, p = Atomics.load(h, 0);
    for (;;) {
      var c = 160 + ((p & mask) << 1), d = ((Atomics.load(h, c) - p - 1) << 2) >> 2;
      if (d < 0) return -1;
      if (d > 0) { p = Atomics.load(h, 0); continue; }
      var q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);
      if (q !== p) { p = q; continue; }
      var t = h[c + 1];
      tix[f] = t; views[f] = pv; marks[f] = h; who[f] = wid;
      nheld++; thrown = f; cellp = p;
      return t;
    }
  }

  // The rest of the claim, in the memory it was made in. True: this end held the ticket
  // already. The cell is given back once only, as main may have used it again since.
  function place() {
    var i = thrown, t = tix[i], h = marks[i], o = TW + (t & mask) * SW;
    if (cellp >= 0) { Atomics.store(h, 160 + ((cellp & mask) << 1), (cellp + cap) & 0x3FFFFFFF); cellp = -2; }
    Atomics.store(h, o, who[i]);
    for (var j = 0, n = nheld - 1; n > 0; j++) {
      if (j === i || tix[j] === -1) continue;
      n--;
      if (tix[j] === t) { marks[j] = h; who[j] = who[i]; drop(i); return true; }
    }
    lens[i] = h[o + 1]; cellp = -1;
    return false;
  }

  // Run the job of place i. No job is claimed while onJob runs, so afterwards the
  // place either still has this ticket, or done(), dispose() or an end took it.
  function run(i) {
    var t = tix[i], ok = false, r;
    running = true;
    try { r = onJob(views[i], (t & mask) * PE + P0, lens[i], t); ok = true; }
    finally {
      running = false;
      if (!ok) { watching = false; if (tix[i] === t) thrown = i; }
    }
    if (tix[i] !== t || r === true) return;
    if (r === undefined) { finish(i); return; }
    // Not known to be over: the place and the slot stay taken, or the slot would be
    // used again under a handler that still reads it.
    thrown = -1;
    watching = false;
    throw new Error(P + " onJob must return undefined (finished) or true (still running); an async handler returns true and calls done(ticket) later");
  }

  // One step of a drain() or a pass. 0: the ring is empty, 1: onJob ran, 2: the ticket
  // was held already, 3: no free place (nothing is claimed without one).
  function step() {
    var i = thrown, n = nheld;
    if (i === -1) {
      if (n === inflight) return 3;
      for (i = 0; tix[i] !== -1;) i++;
      if (claim(i) < 0) return 0;
    }
    if (cellp !== -1 && place()) return 2;
    run(i); thrown = -1;                  // last: the job of a call that was cut short comes again
    return 1;
  }

  // step() without shared memory: 0, 1 or 3. The job counts as thrown until run() came
  // back, so it comes again also when that call itself failed (the stack limit).
  function take() {
    var i = thrown, ok = false;
    if (i === -1) {
      if (nheld === inflight) return 3;
      if (box.length === 0) return 0;
      for (i = 0; tix[i] !== -1;) i++;     // before the shift(): a loop can throw too
      var d = box.shift();
      tix[i] = d.t; views[i] = d.p; lens[i] = d.n; nheld++;
      thrown = i;
    }
    try { run(i); thrown = -1; ok = true; }
    finally {
      if (!ok) { watching = false; wanting = false; }
      try { flush(); } catch (x) { queue(); }   // the error of onJob goes first
    }
    return 1;
  }

  // Tell main what it has not heard. All of it is state and not a list of messages: a
  // post() that throws leaves it as it was, and the next call goes on from there. The stop
  // goes first, or main would fill the places that the others free.
  function flush() {
    if (sending) return;                  // called inside one of these posts: the loop goes on
    sending = true;
    try {
      while (!over) {
        if (asked && !wanting) { ctx.post("lw:mq:stop", { id: id, k: k, w: wid }); asked = false; }
        else if (freed !== 0) { var n = freed; ctx.post("lw:mq:done", { id: id, k: k, w: wid, n: n }); freed -= n; }
        else if (back !== null) { ctx.post("lw:mq:back", { id: id, k: k, w: wid, t: back.t }); back = null; }
        else if (!wanting && box.length !== 0) back = box.shift();
        // The number of all places: main counts the free ones.
        else if (wanting && !asked) { ctx.post("lw:mq:want", { id: id, k: k, w: wid, n: inflight }); asked = true; }
        else break;
      }
    } finally { sending = false; }
  }
  function want() {
    if (over) return;
    wanting = true;
    try { flush(); } catch (x) { if (!asked) wanting = false; throw x; }
  }
  // A job. It never runs in here. One that was on its way when this end said stop goes
  // back at once. queue() can throw, so it comes before the job is taken.
  function onWork(d) {
    if (!xfer || over || !d || d.id !== id || d.k !== k || d.w !== wid || !int1(d.t + 1) || !d.p || d.p.length !== d.n) return;
    queue();
    box[box.length] = d;
    try { flush(); } catch (x) { /* that pass tries again */ }
  }

  // Go to sleep. True: asleep, or the memory is sealed (the next one, or the end, is on
  // its way). False: look at the ring again.
  function arm() {
    var h = i32, stop = false;
    Atomics.add(h, 96, 1);
    try {
      var e = Atomics.load(h, 64), p = Atomics.load(h, 0);
      if (((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) << 2) >> 2 < 0) {
        if (Atomics.load(h, 128) !== 0) stop = true;
        else {
          var q = Atomics.waitAsync(h, 64, e);
          if (q.async) {
            q.value.then(function () { woke(h); });
            wv = h;
            return true;
          }
        }
      }
    } catch (x) { Atomics.sub(h, 96, 1); watching = false; throw x; }
    Atomics.sub(h, 96, 1);
    return stop;
  }
  function woke(h) {
    var mine = wv === h;                  // else the wait of a memory that was replaced
    if (mine) { wv = null; used = 0; }
    try { Atomics.sub(h, 96, 1); if (mine) pass(); } catch (x) { if (mine && !due) watching = false; throw x; }
  }

  function pass() {
    var s;
    if (xfer) {
      // No budget: the box grows by messages only, and they come between two passes.
      // Main never asks. So a pass whose post() throws queues the next one. The fourth in a
      // row gives up: the watch ends, no job is wanted, and the error leaves the pass.
      try { if (watching) want(); else flush(); tries = 0; } catch (x) {
        if (over) return;
        if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }
        queue();
      }
      while (watching && (s = take()) === 1);
      full = s === 3;
      return;
    }
    full = false;
    try {
      while (watching && i32 !== null) {
        if (used === 128) { turn(); break; }
        used++;
        s = step();
        if (s === 3) { used--; full = true; break; }   // that was no look at the ring
        if (s === 0 && (wv !== null || arm())) break;
      }
    } catch (x) { watching = false; throw x; }
  }
  function queue() { if (!due) { now.then(soon); due = true; } }   // then() can throw
  // What leaves soon() or turned() by a throw ends the watch, or `watching` would say true
  // with no pass to come. due: a watch() from inside a post() in there has queued one.
  function soon() {
    due = false;
    try { if (missed !== null) again(); if (!turning) pass(); } catch (x) { if (!due) watching = false; throw x; }
  }

  // The next pass in a task of its own. An engine that wakes at once (Firefox) runs
  // turned() before notOwn(): then a message or a timer makes the task.
  function turn() {
    if (turning) return;
    turning = true;
    try {
      if (cell === null) cell = new Int32Array(new SharedArrayBuffer(4));
      Atomics.waitAsync(cell, 0, 0).value.then(turned);
      Atomics.notify(cell, 0, 1);
      own = true; now.then(notOwn);
    } catch (x) {
      cell = null;                        // a wait without turned() can be left on it, and take the next notify
      try { defer(); } catch (y) { turning = false; throw y; }   // else no pass would come any more
    }
  }
  function notOwn() { own = false; }
  function turned() {
    try { if (own) defer(); else { turning = false; used = 0; pass(); } } catch (x) {
      turning = false; if (!due) watching = false;
      throw x;
    }
  }
  function land() { turning = false; used = 0; try { queue(); } catch (x) { watching = false; throw x; } }
  function defer() {
    try {
      var ch = new MessageChannel();
      ch.port1.onmessage = function () { turning = false; try { ch.port1.close(); } catch (x) { /* land() must run */ }
        try { land(); } catch (x) { watching = false; throw x; }
      };
      ch.port2.postMessage(0);
      return;
    } catch (x) { try { ch.port1.close(); } catch (x2) { /* no channel, or close() threw */ } }
    try { setTimeout(land, 0); return; } catch (x) { /* no timer */ }
    land();
  }

  // --- the handshake ---------------------------------------------------------
  // Over for good. No mark is written: a handler that still runs reads its view, and
  // main must not use that slot again.
  function leave() {
    over = true; watching = false; full = false;
    i32 = null; pv = null;
    box = []; back = null; wanting = false; missed = null;
    for (var i = 0; i < inflight; i++) if (tix[i] !== -1) drop(i);
  }
  function int1(x) { return typeof x === "number" && (x | 0) === x && x >= 1; }
  function onJoin(d) { if (d && d.id === id && !over) ctx.post("lw:mq:hello", { id: id, k: k }); }
  // It can be late, and for an earlier end with the same k: see the messages, above. An end
  // without a memory only remembers w, as a later join can still take it.
  function onEnd(d) {
    if (!d || d.id !== id || d.k !== k || over) return;
    var w = d.w, m = missed;
    if ((w | 0) !== w || w < 1 || w < wid) return;
    if (i32 === null) { wid = w; if (m !== null && m.w <= w) missed = null; return; }
    try { leave(); } finally { if (m !== null && m.w > w) missed = m; }
    if (missed !== null) again();         // of a later join: it is refused, and main has to hear that
  }
  function onGen(d) {
    if (!d || d.id !== id || d.k !== k) return;
    // Older than the one that was cut short: of an earlier join, and late. No call in here:
    // cut short before `missed = d`, this memory would be lost.
    if (missed !== null && (d.w | 0) === d.w && d.w >= 1 && d.w < missed.w) return;
    var w = watching;
    missed = d;
    try { again(); } catch (x) {
      if (w) try { queue(); } catch (y) { /* the next drain() or watch() */ }
      throw x;
    }
  }
  function again() {
    var d = missed;
    missed = null;                        // a drain() or watch() inside the post() in there must not take it again
    try { adopt(d); } catch (x) { if (missed === null && !gone) missed = d; throw x; }
  }
  function adopt(d) {
    var b = d.sab, g = d.g, w = d.w, why = "", len = -1, h = null;
    // Of an earlier join, and late: the memory in use is newer.
    if (!over && i32 !== null && int1(w) && w < wid) return;
    // Without a memory, and w is not above wid: the lw:mq:end of that join was here first.
    if (over || (i32 === null && int1(w) && w <= wid)) why = unsaid || "ended";
    else if (d.mode === "transfer") {
      if (d.cap !== cap) why = "capacity";
      else if (d.words !== G.words) why = "words";
      else if (d.type !== G.tcode) why = "type";
      else if (i32 !== null || !int1(w)) {
        if (xfer && w === wid) return;    // the same message again
        why = "gen";
      }
    } else {
      // Only a real SharedArrayBuffer has this getter's brand. Not there, or no Atomics: refused.
      // Any other error than its TypeError (the stack limit) says nothing about the memory.
      try { if (typeof Atomics !== "undefined") len = Object.getOwnPropertyDescriptor(SharedArrayBuffer.prototype, "byteLength").get.call(b); } catch (x) {
        if (typeof SharedArrayBuffer !== "undefined" && !(x instanceof TypeError)) throw x;
      }
      if (len < 0) why = "memory";
      else if (len !== G.bytes) why = "size";
      else {
        h = new Int32Array(b, 0, len >> 2);
        if (Atomics.load(h, 129) !== cap) why = "capacity";
        else if (Atomics.load(h, 130) !== G.words) why = "words";
        else if (Atomics.load(h, 131) !== G.tcode) why = "type";
        else if (xfer || !int1(g) || !int1(w) || Atomics.load(h, 132) !== g) why = "gen";
        else if (i32 !== null && (g <= gen || w !== wid)) {
          if (g === gen && w === wid && Atomics.load(i32, 128) === 0) return;   // the same message again
          why = "gen";
        }
      }
    }
    if (why !== "") {
      // Kept until that post() came back, or main would go on counting this end.
      try { if (!over) leave(); } finally { unsaid = why; ctx.post("lw:mq:no", { id: id, k: k, why: why }); unsaid = ""; }
      return;
    }
    if (d.mode === "transfer") {
      // queue() can throw, so it comes first: "attached" without a pass would ask for nothing.
      queue();
      // i32 only says "attached" now. onJob gets the array that came with the job, from 0.
      xfer = true; wid = w; i32 = tix; PE = 0; P0 = 0;
      try { if (watching) want(); } catch (x) { /* that pass tries again */ }
      return;
    }
    // The calls first: cut short, nothing has changed. A claim that is not complete is
    // finished in its own memory; main may have issued that job again.
    var v = G.tcode === 1 ? new Float64Array(b, G.table, cap * PE) : new Int32Array(b, G.table, cap * PE);
    if (watching) queue();
    pv = v; i32 = h; gen = g; wid = w;
    // A wait on the old memory is left alone. Main has woken it, or will: see woke().
    wv = null; full = false;
  }
  // Every listener is taken off, also when one of them throws. The first error, or null.
  function hush() {
    var err = null;
    while (offs.length !== 0) { var f = offs.pop(); try { f(); } catch (x) { if (err === null) err = { x: x }; } }
    return err;
  }
  function hear(type, fn) {
    var off = ctx.on(type, fn);
    if (typeof off !== "function") throw new Error(P + " needs a ctx whose on() returns an off() function");
    offs.push(off);
  }
  try {
    hear("lw:mq:join", onJoin);
    hear("lw:mq:gen", onGen);
    hear("lw:mq:end", onEnd);
    hear("lw:mq:job", onWork);
    ctx.post("lw:mq:hello", { id: id, k: k });
  } catch (x) {
    gone = true; leave(); hush();
    throw x;
  }

  return {
    get attached() { return i32 !== null; },
    get watching() { return watching; },

    // The job `ticket`, for which onJob returned true, is over: its slot can be used
    // again. Anything that is not held here has no effect; but without shared memory a
    // call that threw can be made again, and posts what is owed.
    done: function (ticket) {
      // A claim that was cut short can be a second one of this ticket.
      if (cellp !== -1 && !over) place();
      for (var i = 0, n = nheld; n > 0; i++) {
        if (tix[i] === -1) continue;
        n--;
        if (tix[i] !== ticket) continue;
        finish(i);
        break;
      }
      if (full && watching && nheld < inflight) { queue(); full = false; }
      if (xfer) flush();
    },

    // Take jobs on the caller's stack: up to max, until the ring is empty or no place
    // is free. A job whose onJob threw comes first. Returns the calls of onJob.
    drain: function (max) {
      if (missed !== null) again();
      var most = max === undefined ? cap : max, c = 0, next = xfer ? take : step;
      if (!Number.isInteger(most) || most < 1) throw new Error(P + " drain(max) needs an integer >= 1");
      if (running) return 0;
      if (xfer) want();
      try {
        while (c < most && i32 !== null) {
          var s = next();
          if (s === 1) c++;
          else if (s !== 2) break;
        }
      } catch (x) { if (thrown !== -1) watching = false; throw x; }
      return c;
    },

    watch: function () {
      if (missed !== null) again();
      if (over || wake === "manual" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") return false;
      watching = true;
      queue();
      if (xfer) want();
      return true;
    },
    // A wait that is outstanding stays: watch() goes on with it. Without shared memory the
    // jobs that have not started go back.
    unwatch: function () { watching = false; if (xfer) { wanting = false; flush(); } },

    // Leaving counts as a death for main: what is held here is not marked. After a throw
    // it can be called again: it does what is left, and sends a `left` whose post() threw.
    dispose: function () {
      if (gone || leaving) return;
      leaving = true;
      var err = null;
      try {
        leave();
        err = hush();
        gone = true;
        try { ctx.post("lw:mq:left", { id: id, k: k }); } catch (x) { gone = false; if (err === null) err = { x: x }; }
      } finally { leaving = false; }
      if (err !== null) throw err.x;
    }
  };
}

// ---------------------------------------------------------------------------
// Worker-side canvas control. Serialized into the runtime via .toString(), so it
// MUST be self-contained: only its arguments and worker globals (setTimeout,
// clearTimeout, performance). Paired with the main-side WorkerHandle.adoptCanvas,
// which owns transferControlToOffscreen + resize/visibility forwarding.
//
// Protocol (reserved "lw:canvas*" typed messages, main -> worker):
//   lw:canvas       { canvas, w, h, dpr, hold, p, visible }  each adoption (transferred)
//   lw:canvas:size  { w, h, dpr }          a resize (canvas.width/height applied)
//   lw:canvas:vis   { visible }            tab visibility, also after each adoption
//   lw:canvas:hold  { hold }               pause() / resume() of the adoption
// ---------------------------------------------------------------------------
function makeCanvasControl(ctx, cb, options, kept, fail) {
  var opt = options || {};
  // skip: the canvas held by a control when this one was made
  var canvas = null, dpr = 1, visible = kept.visible !== false, held = false, dead = false, late = !!kept.canvas, skip = kept.p ? kept.canvas : null;
  var mine = [], resizeCbs = new Set(), visCbs = new Set(), inCb = false, gen = 0, depth = 0, cur = null;
  var loopFn = null, loopInterval = 0, loopId = 0;
  var loopUseRaf = false, loopHandle = 0, loopIsRaf = false, loopLast = 0, loopStopped = true;
  var now = function () { return typeof performance !== "undefined" ? performance.now() : Date.now(); };
  // rAF is vsync-paced and self-throttles when hidden; setTimeout if there is none or a rate is set.
  var raf = (typeof requestAnimationFrame === "function") ? requestAnimationFrame : null;
  var caf = (typeof cancelAnimationFrame === "function") ? cancelAnimationFrame : null;

  function step(ts) {
    loopHandle = 0;
    if (loopStopped || !visible || held || !loopFn) return;
    var t = (loopIsRaf && typeof ts === "number") ? ts : now();
    var dt = t > loopLast ? t - loopLast : 0; loopLast = t;   // rAF's ts can be before now()
    loopFn(dt);
    schedule();
  }
  function schedule() {
    if (loopStopped || !visible || held || !loopFn || loopHandle) return;
    if (loopUseRaf) { loopIsRaf = true; loopHandle = raf(step); }
    else { loopIsRaf = false; loopHandle = setTimeout(step, loopInterval); }
  }
  function resumeLoop() {
    if (loopHandle) return;
    loopLast = now();
    schedule();
  }
  function pauseLoop() {
    if (!loopHandle) return;
    if (loopIsRaf) { if (caf) caf(loopHandle); } else { clearTimeout(loopHandle); }
    loopHandle = 0;
  }
  function stop() { loopStopped = true; pauseLoop(); loopFn = null; }

  // k: added inside the callback, so dropped at the next canvas. kept.cur: the list of the control
  // whose callback is running (mine), which drops it at its next canvas, on any control.
  function add(set, fn) { var e = { f: fn, k: inCb, g: gen, a: fn === cur ? 0 : depth }; set.add(e); var off = function () { set.delete(e); }; if (kept.cur) kept.cur.push(off); return off; }
  function drop(e, k, set) { if (e.k) set.delete(e); }
  // walk: the entries there at its start, and those THEY add (one level: what an added one adds waits
  // for the next message; a function that registers itself again waits too). A throw ends the walk.
  function walk(set, call) {
    var g = ++gen;
    set.forEach(function (e) {
      if (e.g < g || e.a === g) {
        var d = depth, c = cur; depth = e.g < g ? g : 0; cur = e.f;
        try { call(e.f); } finally { depth = d; cur = c; }
      }
    });
  }

  var ctl = {
    get canvas() { return canvas; },
    get width() { return canvas ? canvas.width : 0; },
    get height() { return canvas ? canvas.height : 0; },
    get dpr() { return dpr; },
    get visible() { return visible; },
    // Register a resize listener. Fired after canvas.width/height is applied.
    onResize: function (fn) { return add(resizeCbs, fn); },
    // Register a visibility listener (true: the tab is visible and nothing paused).
    onVisibility: function (fn) { return add(visCbs, fn); },
    // Start a render loop, paused while the tab is hidden: requestAnimationFrame if
    // there is one and no rate is given, else a timer. Returns a stop function.
    frame: function (fn, o) {
      if (dead) return function () {};   // disposed: starts nothing
      pauseLoop();   // the old loop's pending frame
      loopFn = fn;
      var id = ++loopId;
      var r = o && (o.fps || o.interval) ? o : opt;
      loopInterval = r.fps ? 1000 / r.fps : (r.interval || 1000 / 60);
      loopUseRaf = !(r.fps || r.interval) && !!raf;
      loopStopped = false;
      resumeLoop();
      return function () { if (id === loopId) stop(); };
    },
    pause: function () { held = true; pauseLoop(); },
    resume: function () { held = false; resumeLoop(); }
  };

  // A write clears the bitmap. At a message each early control writes, a late one only if
  // none did (d.z). The replay writes unless this size (p, q) was the last one written.
  // A replay runs only on a canvas no control has taken.
  function fit(d) { if (!late || !d.z) { d.z = d !== kept; kept.p = canvas.width = d.w; kept.q = canvas.height = d.h; } }
  function adopt(d) {
    if (d.canvas === skip) return;   // taken when this control was made: wait for the next canvas
    skip = null;
    held = !!d.hold || (!canvas && held);   // keep an early pause()
    visible = d.visible !== false;
    canvas = d.canvas; dpr = d.dpr || 1; fit(d);
    resizeCbs.forEach(drop); visCbs.forEach(drop);
    for (var i = 0; i < mine.length; i++) mine[i](); mine.length = 0;
    var was = kept.cur; kept.cur = mine; inCb = true;
    var r; try { r = cb(canvas, ctl); } finally { inCb = false; kept.cur = was; }
    // A rejected native promise reaches fail(), as a post handler's does (thrown again, too).
    if (r instanceof Promise && r.then === Promise.prototype.then) r.then(undefined, function (e) { try { fail(e); } finally { throw e; } });
  }
  function size(d) {
    if (!canvas) return;
    dpr = d.dpr || dpr; fit(d);
    walk(resizeCbs, function (f) { f(canvas.width, canvas.height, dpr); });
  }
  function tell() {
    if (visible && !held) resumeLoop(); else pauseLoop();
    walk(visCbs, function (f) { f(visible && !held); });
  }
  var offCanvas = ctx.on("lw:canvas", adopt);
  var offSize = ctx.on("lw:canvas:size", size);
  var offVis = ctx.on("lw:canvas:vis", function (d) { visible = !!d.visible; tell(); });
  // A waiting control (no canvas yet) must not take the old adoption's pause.
  var offHold = ctx.on("lw:canvas:hold", function (d) { if (canvas) { held = !!d.hold; tell(); } });

  // The canvas came first and no control has taken it (p 0): replay it, in message order.
  // One made in the same run before this replay ran shares it and writes nothing (kept.z).
  if (late && !skip) Promise.resolve().then(function () {
    kept.z = kept.p === kept.w && kept.q === kept.h;
    if (!canvas) [adopt, tell, size].forEach(function (f) {
      if (!dead) try { f(kept); } catch (e) { fail(e); }
    });
  });

  ctl.dispose = function () {
    dead = true; skip = null; stop();
    offCanvas(); offSize(); offVis(); offHold();
    resizeCbs.clear(); visCbs.clear(); mine.length = 0;
  };
  return ctl;
}

function buildSource(moduleFn) {
  const body = moduleFn.toString();
  // Inject frameChannel, the canvas control, the mailbox and the worker's end of
  // mpmc() into the worker from the single main-side definitions, so there is
  // exactly one implementation of each and no drift between the two sides.
  const frame =
    "\nvar __makeFrameChannel = (" + makeFrameChannel.toString() + ");\n" +
    "__ctx.frameChannel = function (l, o) { return __makeFrameChannel(__ctx, l, o); };\n" +
    "\nvar __makeCanvasControl = (" + makeCanvasControl.toString() + ");\n" +
    // __cv: the last canvas and its state, for a late onCanvas().
    "var __cv = {};\n" +
    "['', ':size', ':vis', ':hold'].forEach(function (k) { __on('lw:canvas' + k, function (d) { Object.assign(__cv, d); }); });\n" +
    "__ctx.onCanvas = function (cb, o) { return __makeCanvasControl(__ctx, cb, o, __cv, __fail); };\n" +
    "\nvar __makeMailbox = (" + makeMailbox.toString() + ");\n" +
    "__ctx.mailbox = function (l, o) { return __makeMailbox(__ctx, l, o); };\n" +
    "(" + defineMailboxCodes.toString() + ")(__ctx.mailbox);\n" +
    "\nvar __mpmcShape = (" + mpmcShape.toString() + ");\n" +
    "var __makeMpmcWorker = (" + makeMpmcWorker.toString() + ");\n" +
    "__ctx.mpmc = function (l, o) { return __makeMpmcWorker(__ctx, l, o, __mpmcShape); };\n";
  // ;( ... )(__ctx) invokes the user module fn with the worker channel.
  return WORKER_RUNTIME + frame + "\n;(" + body + ")(__ctx);\n";
}

// ---------------------------------------------------------------------------
// Main-side handle.
// ---------------------------------------------------------------------------

// terminate(): retire every mailbox lane built on the handle, the producers
// first, then the consumers. A null entry is a lane still being constructed: it
// is skipped and, like a lane created after terminate(), belongs to the next
// worker.
function retireLanes(hold) {
  hold.producer.forEach(function (f) { if (f !== null) f(); });
  hold.consumer.forEach(function (f) { if (f !== null) f(); });
}

// terminate(), behind the lanes: tell every mpmc() queue the handle has joined that
// its worker is gone. An entry leaves the registry when its queue is done with the
// worker; one that stays is run again by the next terminate(). At most as many calls
// as entries at the start: a queue posts from in here, and that can join again.
function retireQueues(reg) {
  let left = reg.size;
  reg.forEach(function (end) { if (left-- > 0) end(); });
}

class WorkerHandle {
  constructor(source, options) {
    this._source = source;
    this._type = options.type === "module" ? "module" : "classic";
    this._name = options.name || "";
    this._onError = typeof options.onError === "function" ? options.onError : null;

    this._worker = null;
    this._dead = false;
    this._noStart = false;      // this worker's script never ran, see _onErr()
    this._cv = null;            // the live canvas adoption, or one a terminate() that threw put back, silent, for the next call
    this.__lwMb = undefined;    // mailbox lane-id registry slot (declared: one hidden class)
    this.__lwMq = undefined;    // mpmc() queue-id registry slot, for the same reason
    this.__lwFc = new Set();    // one function per frameChannel consumer: marks its producer ended

    this._h = new Map();        // type -> Set(handler) for worker->main pushes
    this._raw = new Set();      // raw buffer handlers
    this._pending = new Map();  // id -> { resolve, reject, timer }
    this._nextId = 1;

    // Reused scratch objects: keep the main thread allocation-free on post()
    // and on the raw send() path.
    this._tx = { t: "", i: 0, d: null };
    this._t1 = [null];

    this._onMessage = this._onMessage.bind(this);
    this._onErr = this._onErr.bind(this);
    this._ending = false;   // a destroy() is running
  }

  get spawned() { return this._worker !== null; }
  get destroyed() { return this._dead; }

  spawn() {
    if (this._dead) {
      throw new Error("lite-worker: handle destroyed; call defineWorker() again");
    }
    if (this._worker) return this;
    const blob = new Blob([this._source], { type: "text/javascript" });
    const url = URL.createObjectURL(blob);
    const opts = {};
    if (this._type === "module") opts.type = "module";
    if (this._name) opts.name = this._name;
    let w;
    // The script is NOT promised to be fetched when the constructor returns. Revoking here still
    // started the worker in Chromium 151, Chrome 159, Safari 27.2 and Playwright's Firefox 153 build
    // (run). A constructor that throws must not leak the URL either.
    try { w = new Worker(url, opts); } finally { URL.revokeObjectURL(url); }
    w.onmessage = this._onMessage;
    w.onerror = this._onErr;
    w.onmessageerror = this._onErr;
    this._worker = w; this._noStart = false;
    return this;
  }

  // --- raw transport (zero-GC hot path) -----------------------------------

  send(buffer, transfer) {
    const w = this._worker;
    if (!w) return;
    if (transfer === undefined) {
      const ab = buffer instanceof ArrayBuffer ? buffer
        : (ArrayBuffer.isView(buffer) ? buffer.buffer : null);
      // Shared memory cannot be transferred. The tag also tells it for a buffer of another realm.
      if (ab && (ab instanceof ArrayBuffer || ab[Symbol.toStringTag] !== "SharedArrayBuffer")) {
        this._t1[0] = ab;
        try { w.postMessage(buffer, this._t1); } finally { this._t1[0] = null; }
        return;
      }
      w.postMessage(buffer, NO_TRANSFER);
      return;
    }
    w.postMessage(buffer, transfer);
  }

  onRaw(fn) { this._raw.add(fn); return () => this._raw.delete(fn); }
  offRaw(fn) { this._raw.delete(fn); }

  // --- typed transport (control plane) ------------------------------------

  post(type, data, transfer) {
    const w = this._worker;
    if (!w) return;
    const tx = this._tx;
    tx.t = type; tx.i = 0; tx.d = data === undefined ? null : data;
    try { w.postMessage(tx, transfer || NO_TRANSFER); } finally { tx.d = null; }
  }

  call(type, data, opts) {
    if (this._dead) {
      return Promise.reject(new Error("lite-worker: handle destroyed"));
    }
    const w = this._worker;
    if (!w) {
      return Promise.reject(new Error("lite-worker: call('" + type + "') before spawn()"));
    }
    if (this._noStart) return Promise.reject(new Error("lite-worker: call('" + type + "') on a worker that failed to start"));
    const id = this._nextId++;
    const timeout = opts && opts.timeout;
    const transfer = (opts && opts.transfer) || NO_TRANSFER;
    return new Promise((resolve, reject) => {
      const entry = { resolve, reject, timer: 0 };
      if (timeout > 0) {
        entry.timer = setTimeout(() => {
          this._pending.delete(id);
          reject(new Error("lite-worker: call('" + type + "') timed out after " + timeout + "ms"));
        }, timeout);
      }
      this._pending.set(id, entry);
      const tx = this._tx;
      tx.t = type; tx.i = id; tx.d = data === undefined ? null : data;
      try { w.postMessage(tx, transfer); }
      catch (e) {
        // Registered before the post: a reply can come inside it (LEDGER A8).
        this._pending.delete(id);
        if (entry.timer) clearTimeout(entry.timer);
        throw e;                       // rejects the promise with this very error
      } finally { tx.d = null; }
    });
  }

  on(type, fn) {
    let s = this._h.get(type);
    if (!s) { s = new Set(); this._h.set(type, s); }
    s.add(fn);
    return () => { s.delete(fn); };
  }
  off(type, fn) { const s = this._h.get(type); if (s) s.delete(fn); }

  // --- frame channel -------------------------------------------------------

  // Build a bounded, latest-wins frame channel over this handle's raw transport.
  // One frame channel owns the raw stream -- don't also use send()/onRaw()
  // directly while it is live. Typed post()/call()/on() remain free for control.
  // For a producer channel on the main thread, spawn() first (sends are no-ops
  // before spawn). The worker side uses ctx.frameChannel(layout, options).
  // Throws after destroy(), as spawn() does.
  frameChannel(layout, options) {
    return frameChannel(this, layout, options);
  }

  // --- mailbox -------------------------------------------------------------

  // Build one end of a lossless SPSC mailbox lane (mode "auto" | "shared" |
  // "transfer", default "auto") over this handle's typed plane. The other end
  // is ctx.mailbox(layout, options) in the worker with the same options.id.
  // layout.slotWords (an integer >= 1, on both ends) makes a slab lane: pushSlab()
  // in place of push(), a five-argument onRecord (see mailbox() below).
  // Reserved typed messages: "lw:mb:*".
  // Throws after destroy(), as spawn() does.
  mailbox(layout, options) {
    return mailbox(this, layout, options);
  }

  // Hand a canvas to the worker via transferControlToOffscreen and keep it in
  // sync: a ResizeObserver forwards size changes (in device pixels, with dpr),
  // and visibilitychange forwards tab visibility so the worker's render loop can
  // auto-pause when hidden. Pair with ctx.onCanvas(cb) in the worker. Returns a
  // controller with { resize(), pause(), resume(), dispose() }.
  adoptCanvas(canvasEl, options) {
    if (!canvasEl || typeof canvasEl.transferControlToOffscreen !== "function") {
      throw new Error("lite-worker: adoptCanvas needs a canvas supporting transferControlToOffscreen()");
    }
    if (!this._worker) throw new Error("lite-worker: adoptCanvas() needs a live worker; call spawn() first");
    const opt = options || {};
    const maxDpr = opt.maxDpr || 2;
    const win = typeof window !== "undefined" ? window : null;
    const doc = typeof document !== "undefined" ? document : null;
    const dims = () => {
      const dpr = Math.min((win && win.devicePixelRatio) || 1, maxDpr);
      const r = canvasEl.getBoundingClientRect();
      return { w: Math.max(1, (r.width * dpr) | 0), h: Math.max(1, (r.height * dpr) | 0), dpr };
    };

    // A throw up to the post leaves an earlier adoption alive.
    const d0 = dims();
    const off = canvasEl.transferControlToOffscreen();
    off.width = d0.w; off.height = d0.h;
    this.post("lw:canvas", { canvas: off, w: d0.w, h: d0.h, dpr: d0.dpr, hold: false, p: 0, visible: !(doc && doc.hidden) }, [off]);

    const me = { end: null, on: true }, old = this._cv;
    const live = () => this._cv === me && me.on;   // `on` is false on one that terminate() put back
    const push = (type, d) => { if (live()) this.post(type, d); };
    const pushSize = () => push("lw:canvas:size", dims());
    const pushVis = () => push("lw:canvas:vis", { visible: !(doc && doc.hidden) });

    let ro = null;
    this._cv = me;
    me.end = () => {
      me.end = null;   // frees the element
      try { if (win) win.removeEventListener("resize", pushSize); } finally {   // one that throws skips none
        try { if (doc) doc.removeEventListener("visibilitychange", pushVis); } finally { if (ro) ro.disconnect(); } }
    };
    try { if (old && old.end) old.end(); } finally {   // old one first; its throw still leaves the new one wired
      if (live() && this._worker) {   // not if old.end() ended this one (terminate / destroy / a newer adoption), nor if the post() ended the worker
        if (typeof ResizeObserver !== "undefined") { ro = new ResizeObserver(pushSize); ro.observe(canvasEl); }
        if (win) win.addEventListener("resize", pushSize);
        if (doc) doc.addEventListener("visibilitychange", pushVis);
        pushVis(); // initial visibility
      }
    }

    return {
      resize: pushSize,
      pause: () => push("lw:canvas:hold", { hold: true }),
      resume: () => push("lw:canvas:hold", { hold: false }),
      dispose: () => { if (me.end) me.end(); }
    };
  }

  // --- lifecycle -----------------------------------------------------------

  /**
   * Stop the worker, reject every pending call() and retire the mailbox lanes
   * built on this handle: a producer's push() returns mailbox.RETIRED from now
   * on, a consumer posts no more acks and its drain() delivers only what had
   * arrived by now (see mailbox()), and the lane ids are free again. A lane
   * created after terminate() and before the next spawn() belongs to the next
   * worker. An mpmc() queue the handle had joined gives the jobs of this worker to its
   * other workers; after the next spawn() the handle has to join() it again. The handle
   * can spawn() again. A frameChannel consumer built on this
   * handle keeps its last frame, and goes over to the next worker's producer (same
   * byte length). The canvas adoption ends.
   *
   * If it throws (the Worker's own terminate(), say), call it again: the next call does what
   * this one did not reach. Of the canvas two things stay: a listener whose own removal threw,
   * and the listeners of an adoption that an adoptCanvas() inside the call that threw had replaced.
   */
  terminate() {
    const w = this._worker, cv = this._cv;
    this._cv = null;
    try {
      if (w) {
        w.onmessage = null;
        w.onerror = null;
        w.onmessageerror = null;
        w.terminate();
        this._worker = null;
      }
      if (this._pending.size) {
        const err = new Error("lite-worker: worker terminated");
        this._pending.forEach((p) => { if (p.timer) clearTimeout(p.timer); p.reject(err); });
        this._pending.clear();
      }
      this.__lwFc.forEach((end) => end());   // first: nothing behind it can skip it
      if (this.__lwMb !== undefined) retireLanes(this.__lwMb);
      if (this.__lwMq !== undefined) retireQueues(this.__lwMq);
      if (cv && cv.end) cv.end();   // last: it can throw
    } finally {
      // It threw before end() ran: keep the adoption, silent, for the next call. Not over one made meanwhile.
      if (cv && cv.end && this._cv === null) { cv.on = false; this._cv = cv; }
    }
    return this;
  }

  /**
   * terminate() for good: the mailbox lanes and the frameChannel producers end the
   * same way, every on() and onRaw() handler is removed, and the handle cannot
   * spawn() again. If it throws, the handle is destroyed all the same; call it again, as with
   * terminate(), to end the rest.
   */
  destroy() {
    if (this._ending) return;   // called from inside a running destroy()
    this._ending = true;
    this._dead = true;   // first: a throw out of terminate() still leaves the handle dead
    try { this.terminate(); } finally {
      // Again: terminate() may have thrown before it told them all. Cleared only once all are told.
      try { this.__lwFc.forEach((end) => end()); this.__lwFc.clear(); }
      finally { this._ending = false; this._h.clear(); this._raw.clear(); }
    }
  }

  // --- internal ------------------------------------------------------------

  _onMessage(ev) {
    if (this._noStart) this._noStart = false;   // it speaks, so it runs
    const data = ev.data;
    let left = 0;   // R1: at most as many calls as handlers at the start (Q-E5-1); one added during the dispatch runs only in the place of an unvisited one removed in it. Function scope: no block context
    if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
      left = this._raw.size;
      this._raw.forEach((fn) => { if (left-- > 0) fn(data); });
      return;
    }
    const type = data.t;
    if (type !== undefined) {
      const s = this._h.get(type);
      if (s) { left = s.size; s.forEach((fn) => { if (left-- > 0) fn(data.d); }); }
      return;
    }
    // reply envelope: { i, d } or { i, e }
    const id = data.i | 0;
    const p = this._pending.get(id);
    if (!p) return;
    this._pending.delete(id);
    if (p.timer) clearTimeout(p.timer);
    if (data.e) {
      const e = data.e;
      const err = new Error(e.message);
      if (e.name) err.name = e.name;
      if (e.stack) err.stack = e.stack;
      p.reject(err);
    } else {
      p.resolve(data.d);
    }
  }

  _onErr(ev) {
    // A plain Event named "error" (no `message` at all) is fired only when the script could not be
    // loaded or, in some browsers, parsed: no code of this worker ever ran. An ErrorEvent proves
    // nothing (any uncaught error in a live worker), nor does "messageerror". Set before onError runs.
    if (ev && ev.type === "error" && !("message" in ev)) this._noStart = true;
    const err = (ev && ev.error) instanceof Error
      ? ev.error
      : new Error((ev && ev.message) || "lite-worker: worker error");
    const w = this._worker;          // before onError
    let left = 0;                    // R1, as in _onMessage
    try {
      if (this._onError) this._onError(err);
      const s = this._h.get("error");
      if (s) { left = s.size; s.forEach((fn) => { if (left-- > 0) fn(err); }); }
    } finally {
      // After terminate() + spawn() in a handler, what is pending belongs to the new worker.
      if (this._worker === w && this._pending.size) {
        this._pending.forEach((p) => { if (p.timer) clearTimeout(p.timer); p.reject(err); });
        this._pending.clear();
      }
    }
  }
}

/**
 * Create a worker from a self-contained module function. The function is
 * serialized (via .toString()) into a Blob URL, so there is no separate file
 * and no bundler configuration. It cannot close over anything from the calling
 * module scope; it receives its channel as the single `ctx` argument.
 *
 * The worker is not created until spawn() is called.
 *
 * @param {(ctx: any) => void} moduleFn self-contained worker body
 * @param {{ type?: "classic"|"module", name?: string, onError?: (e: Error) => void }} [options]
 * @returns {WorkerHandle}
 */
export function defineWorker(moduleFn, options = {}) {
  if (typeof moduleFn !== "function") {
    throw new TypeError("lite-worker: defineWorker(moduleFn) requires a function");
  }
  return new WorkerHandle(buildSource(moduleFn), options);
}

/**
 * Build a bounded, latest-wins frame channel over a raw transport. `transport`
 * is a WorkerHandle (main thread) or the worker-side `ctx` -- anything exposing
 * `send(buffer, transfer?)` and `onRaw(fn) -> off`.
 *
 * A fixed pool of `count` ArrayBuffers (default 2) ping-pongs between producer
 * and consumer via ownership transfer: no per-frame data allocation, no object
 * clone, and a fixed pool per producer. A ring producer replaced while its consumer
 * is kept also takes in the old one's buffers. If the consumer falls behind,
 * intermediate frames are dropped (latest-wins) and nothing queues unboundedly.
 *
 * With `post(type, data)` and `on(type, fn) -> off` on the transport as well, the
 * ends use shared memory where they can, either end can be built first, and either
 * can be replaced: dispose() the old producer (or terminate() its worker) and a
 * consumer you keep goes over to the next one of the same byte length;
 * buffers lost with an old consumer are replaced when the next one is built, or at its
 * dispose() if another one is still here.
 *
 * `layout` is a Float32 stride (floats per instance, e.g. lite-gl LAYOUT.POINT),
 * `{ stride, capacity }`, or `{ bytes }` for a generic byte buffer. A destroyed
 * WorkerHandle throws.
 *
 * @param {{ send: Function, onRaw: Function }} transport
 * @param {number | { stride: number, capacity: number } | { bytes: number }} layout
 * @param {{ role: "producer"|"consumer", count?: number, capacity?: number, onFrame?: Function }} options
 */
export function frameChannel(transport, layout, options) {
  // Here, not in the factory, as in mailbox().
  if (transport instanceof WorkerHandle && transport._dead) {
    throw new Error("lite-worker: handle destroyed; call defineWorker() again");
  }
  return makeFrameChannel(transport, layout, options);
}

/**
 * Build one end of a lossless, bounded, single-producer / single-consumer
 * mailbox lane over a SharedArrayBuffer (Lamport's SPSC ring), with a
 * credit-bounded typed-plane fallback. `transport` is a WorkerHandle (main
 * thread) or the worker-side `ctx` -- anything exposing `post(type, data)` and
 * `on(type, fn) -> off`; the handshake, the fallback records, the credit acks
 * and the bye (a consumer's message that it has ended) ride the typed plane
 * ("lw:mb:*" is reserved). Both ends use the same `options.id` (default 0, at
 * most 2^30 - 1); a second live lane with the same id AND role on one transport
 * throws (a producer and a consumer may share an id). A destroyed WorkerHandle
 * throws too.
 *
 * `layout` is `{ capacity, words, type, slotWords? }`: capacity a power of two
 * in [1, 2^28], words per record an integer >= 1, type "i32" (default) or
 * "f64", and CAP * words * (4 or 8) at most 2^30 bytes. With `slotWords` (an
 * integer >= 1) the lane is a slab lane: a record is `words` fixed elements
 * (here an integer >= 0, default 0; -0 is taken as 0 and reported as -0) plus a
 * payload of 0 to slotWords elements, and CAP * (words + 1 + slotWords) * (4 or
 * 8) is at most 2^30 bytes. Every end reports `slotWords`: 0 on a fixed lane,
 * which is not valid as input. Both ends need the same layout (see "Layout
 * mismatch").
 * `options.mode` is "auto" (default: the SAB where SharedArrayBuffer and
 * cross-origin isolation exist, else the fallback), "shared" (the SAB once
 * acked, REJECTED after a nak; throws at construction without SharedArrayBuffer
 * / isolation) or "transfer" (the fallback only). Until the consumer's verdict
 * every accepted record rides the fallback, so none is lost while the handshake
 * is in flight.
 *
 * Producer: `push(src, off)` copies `words` elements of `src` from `off` and
 * returns a Smi outcome -- mailbox.OK (0); mailbox.FULL (1) when the ring or
 * the fallback credit window is full, before the consumer has answered (see
 * "Replacing a producer"), or while a producer that has sent nothing waits for
 * the next consumer (see "Replacing a consumer"); mailbox.RETIRED (4) after
 * dispose(), after terminate() or destroy() on the WorkerHandle the lane was
 * built on, when the ring is full and the consumer has ended (disposed, failed
 * closed or terminated), once the consumer's bye has arrived (see "Replacing a
 * consumer"), when the consumer answers that it had failed closed before this
 * producer's turn came, or when push() finds the lane's HEAD / TAIL positions
 * in the SAB corrupt (in every case the record is not written and the lane
 * stays retired: build a new producer); mailbox.REJECTED (5) on a "shared" lane
 * whose consumer refused the SAB (naked). mailbox.SLAB_EXHAUSTED (2) is
 * reserved and never returned; mailbox.SLOT_TOO_SMALL (3) is a bad length, from
 * pushSlab() only. push() never drops silently and never throws on a valid
 * typed array, except that a transport post() throwing on the fallback
 * propagates (that record is not accepted, and its credit is given back);
 * before the consumer has answered, that post() can also be a repeat of the
 * offer. The post() of a fallback record must throw only if it did not send:
 * after one that sends and then throws, accepted records can be lost (no fixed
 * bound; one such throw cost up to 2 x `capacity` + 1 in a run). OK means
 * accepted, not delivered: once the consumer has ended, and until its bye
 * arrives, push() still returns OK while the SAB ring has a free slot or the
 * fallback has credit (at most `capacity` records on each path, so 2 x
 * `capacity` when it ended during the switch). With neither left the ring
 * returns RETIRED, and the fallback FULL until the bye arrives. terminate() on
 * the consumer's WorkerHandle posts no bye. A consumer ack post() that throws
 * in drain(), before or after the transport sent the ack, is re-posted with the
 * current count by the next drain() whose fallback pass completes, unless the
 * lane was disposed, terminated or failed closed first; the producer never
 * credits a record twice. An i32 lane stores ToInt32 of each value (no
 * validation).
 *
 * Slab lane: the producer has `pushSlab(src, off, len, m, mo)` in place of
 * push(). It copies `words` fixed elements of `m` from `mo` and `len` payload
 * elements of `src` from `off`, and returns the codes of push(), plus
 * mailbox.SLOT_TOO_SMALL (3) when len is not an integer in [0, slotWords]
 * (null, undefined, -1, 1.5, NaN, "1", slotWords + 1 and 2^32 included): then
 * nothing is written or posted and no credit is spent. A full lane returns 3
 * too for a bad length, a retired one 4. A BigInt or Symbol len throws a
 * TypeError, with the lane unchanged.
 * The source must be a plain typed array. A getter or Proxy that pushes on the
 * same lane during the copy (an accepted limit): on the SAB both calls return 0
 * but only one record arrives, and it can be a mix of the two; if the consumer
 * drains during the copy the outer record is lost; with two nested pushes and
 * that drain HEAD passes TAIL and the lane fails closed. On the fallback both
 * arrive, the inner one first; with one credit left the outer call returns 1.
 *
 * Layout mismatch: on the SAB the consumer refuses an offer whose layout is not
 * its own (nak): "shared" -> REJECTED, "auto" -> the fallback. A slab end
 * against a fixed one, or two slab ends that differ in capacity, or in
 * slotWords with one type, get why 1. On the fallback a record of the other
 * kind or shape fails the consumer closed: it delivers nothing of it, posts its
 * bye, and the producer retires (up to `capacity` accepted records are lost, as
 * with a wrong `words` on a fixed lane). Ends that differ only in `capacity`
 * are not told apart on the fallback: the records arrive correct, but a
 * producer with the larger capacity can overflow the consumer's ring and fail
 * it closed.
 *
 * Replacing a producer: once one has ended (dispose(), or push() returned
 * RETIRED), another with the same id can be built on the same transport, and
 * the consumer stays. The consumer delivers the old producer's records first,
 * then answers the new one; until that answer arrives push() returns FULL, so
 * keep calling drain() (a watched consumer runs it by itself). Any producer
 * built after another one ended on its transport waits for such an answer,
 * whatever its id. If the consumer has failed closed, the new producer gets
 * RETIRED: dispose() both, then build two new ends. A producer built before any
 * other had ended there gets no such answer: if it has neither attached nor
 * sent a record, its push() stays at FULL.
 *
 * Replacing a consumer: dispose() it, then build another with the same id. The
 * ended one posts a bye. A producer that has attached or sent a record (a post()
 * that threw counts) ends with it: push() returns RETIRED, so build a new
 * producer too. One that has done neither carries on: push() returns FULL until
 * the next consumer is there. A consumer that has neither attached nor received a
 * record can be replaced in one synchronous block: no bye is posted, the producer
 * carries on, and the records on their way reach the new consumer. A REJECTED
 * producer stays REJECTED.
 *
 * Four limits of a replaced consumer, each from the transport. A bye whose
 * post() throws is not sent again: accepted records can be lost, and push() on
 * the fallback can stay at FULL for good, under the next consumer too. A
 * transport that delivers records inside the block that replaces the consumer,
 * while there is none, loses them (up to 2 x `capacity`), and push() can then
 * stay at FULL. With a transport whose post() runs other code before it sends, a
 * malformed record delivered there, or the next consumer built there, can leave
 * push() at FULL for good; the first can also lose accepted records. A consumer
 * that has neither attached nor received a record posts its bye one microtask
 * later; a transport closed before that loses it, and push() runs to FULL.
 *
 * Transport: it must deliver every message, once and in order. A fallback record
 * that it loses, with no SAB record behind it, is not reported when a new
 * producer takes over.
 *
 * Limit: use one transport object per channel. Two transport objects over one
 * channel (two wrappers of one port) count their producers separately, so when
 * producers with the same id are built on both, the consumer cannot tell them
 * apart. One of them can then stay at FULL for good, and records that push()
 * accepted can be lost with no error (the most seen in a run: 2 x `capacity`
 * for one producer). Different ids avoid this.
 *
 * Consumer: `drain()` calls `options.onRecord(view, offset)` once per record,
 * fallback records first (`view` = the lane's fallback ring), then the SAB's
 * (`view` = the payload view), both Int32Array / Float64Array valid only inside
 * the callback, and returns the count delivered. On a slab lane it calls
 * `onRecord(view, offset, len, fixed, fixedOffset)`: the payload is view[offset
 * .. offset + len), the fixed words fixed[fixedOffset .. fixedOffset + words);
 * both views are live only inside the call. A record whose length is not an
 * integer in [0, slotWords] fails the consumer closed, with no callback for it.
 * A fixed lane allocates its fallback ring at the first fallback record. If that
 * throws, the consumer fails closed and the error leaves through the transport's
 * message listener: accepted records that were not delivered are lost, and push()
 * returns RETIRED once the bye has arrived.
 * After terminate() on the consumer's WorkerHandle, drain() posts no ack and
 * delivers only what had been received, or could be seen published in the SAB,
 * when terminate() ran: always a prefix of the accepted records. If fallback
 * records were still in flight they are lost, and the SAB records behind them
 * (at most `capacity`) are dropped; nothing reports a loss with no SAB record
 * behind it. Call dispose() to release the buffers.
 *
 * Waiting: call drain() yourself, once per frame for example, or call `watch()`
 * once. A watched consumer runs drain() whenever records or a new producer's
 * offer arrive. Between two runs it sleeps on the SAB (Atomics.waitAsync); on
 * the fallback, and once the producer of that SAB has ended, the next message
 * starts the run. watch() never calls onRecord: the first delivery runs in a
 * microtask. It returns true, on a lane that is watching already too, and false
 * on one that cannot watch: after dispose(), terminate() or a fail-closed stop,
 * with `options.wake` "manual" (default "auto"; consumer only), or where
 * Atomics.waitAsync is missing, now or when the consumer was built. `unwatch()`
 * ends the watch: a drain() that is running finishes, later records wait for
 * drain() or the next watch(). `watching` (getter) is true from watch() until
 * the watch ends.
 * Replacing the producer does not end it. An onRecord that throws does, also in
 * a drain() called by hand: that record stays for the next drain(). An error in
 * a delivery that the watch runs becomes an unhandled promise rejection. An ack
 * or an answer whose post() throws does not end the watch: an ack is posted
 * again by itself, at most twice, then at the next event, watch() or drain().
 * After terminate() on the consumer's WorkerHandle the watch delivers what is
 * left, in a microtask, and ends. dispose() and a fail-closed stop end it at
 * once. A producer thread that dies without dispose() wakes nobody: the
 * consumer sleeps on, `watching` true. A sleeping consumer does not keep a Node
 * process alive. Each wait allocates (a promise and the object around it); a
 * drain() by hand on the SAB does not.
 *
 * `mode` getter: the configured mode, except that an "auto" lane reports
 * "shared" once attached (producer: once the consumer's attached ack has taken
 * effect, so not yet inside a fallback post() that delivers that ack) and
 * "transfer" after a nak; a consumer reports "transfer" after it refused an
 * offer, or took a fallback record while not attached, in every configured mode,
 * and keeps delivering the fallback. With a new producer both getters of the
 * consumer follow that one's offer. After a replaced consumer, the next one can
 * report `attached` true and "shared" on an offer its producer has given up: an
 * "auto" producer's records then come as messages, and none is lost.
 * `attached` getter: producer -- that ack has taken effect and push() writes
 * the SAB (false again after dispose() or terminate(), or once the lane is
 * RETIRED); consumer -- it holds the SAB views (false before its answer, on the
 * fallback, after dispose() or a fail-closed stop). terminate() leaves a
 * consumer's `attached` as it was; it turns false if a later drain() has to
 * drop SAB records behind lost fallback records.
 * `pending` getter, `number | null`: producer -- records accepted and not yet
 * known delivered (never too low; on the fallback it lags by one ack);
 * consumer -- what the next drain() delivers if nothing else arrives. null when
 * that end can no longer tell: a retired or REJECTED producer, a producer whose
 * consumer has retired the SAB, a corrupt position, a consumer that is disposed
 * or failed closed. null is not zero: test "all delivered" with `=== 0`.
 *
 * @param {{ post: Function, on: Function }} transport
 * @param {{ capacity: number, words?: number, type?: "i32"|"f64", slotWords?: number }} layout
 * @param {{ role: "producer"|"consumer", mode?: "auto"|"shared"|"transfer", id?: number, onRecord?: Function, wake?: "auto"|"manual" }} options
 */
export function mailbox(transport, layout, options) {
  // Here, not in makeMailbox(): that one also runs in the worker, without this class.
  if (transport instanceof WorkerHandle && transport._dead) {
    throw new Error("lite-worker: handle destroyed; call defineWorker() again");
  }
  return makeMailbox(transport, layout, options);
}
defineMailboxCodes(mailbox);

/**
 * Build main's end of a pull-mode queue: main pushes jobs, whichever joined
 * worker is free takes the next one (its end is `ctx.mpmc(layout, options)`).
 *
 * `layout` is `{ capacity, words, type? }`: capacity = the jobs that may be
 * unsettled at once, a power of two in [2, 65536]; words = the longest payload of
 * one job in elements, an integer >= 1; type "i32" (default) or "f64". The shared
 * memory is at most 2^30 bytes, and beside it (not in mode "transfer") main keeps every
 * payload a second time in memory of its own. `options` is `{ mode?, id?, maxReissues? }`:
 * mode "shared" needs SharedArrayBuffer and cross-origin isolation and throws without them, "transfer" needs
 * neither, "auto" (default) is "shared" where that is possible, else "transfer", and the
 * `mode` of the queue says which; id an integer in [0, 2^30 - 1], default 0, the same on
 * the worker's end; maxReissues see below.
 *
 * What differs in mode "transfer". Each job is a message with a copy of its payload, and
 * onJob gets that copy: use its `offset`, it is 0 there. `held` is always 0, the slot of a
 * settled job is free at once. A worker driven by drain() has to ask first: its first
 * drain() normally returns 0, the jobs come with a later one. If it stops calling, it keeps up to
 * `inflight` jobs, also some that were pushed after that, until drain(), unwatch(),
 * dispose() or its death (unwatch() does not free a job whose onJob threw). maxReissues
 * also counts a job that was posted to the dead worker and had not started. A post() that
 * throws costs no job: push() returns 0 all the same, another worker gets the job, or the
 * next push(), join(), lost worker or message tries again; also a push() that returns 1. In
 * an attached worker's end done(), watch(), unwatch() and a drain() that has not run a job
 * yet throw that error to their caller. Where a pass is due, always after a job, a message
 * or watch(), it tries again: four in a row at most, then the watch ends and the error
 * leaves the pass. The next call or message goes on with what main has not heard.
 *
 * `join(handle)` lets a worker pull; `handle` is a WorkerHandle, or anything with
 * `post(type, data)` and `on(type, fn) -> off`, whose post() has not delivered when it
 * throws (a job would run twice). It throws after dispose(), on a destroyed handle, and
 * on a handle that already has a live queue with this id. If it throws half way it takes
 * back what it did. A join ends with terminate() of the
 * handle: after spawn(), join again.
 *
 * When a worker is lost, by terminate() of its handle or by dispose() of its end, its
 * jobs go to the others: those it had claimed are issued again (`reissued` counts them),
 * with the payload as it was pushed. So a job runs AT LEAST ONCE, unless maxReissues or
 * dispose() ends it first, you settle it before it has started (settle() does not cancel it:
 * it can still run, and settle() is false for its result), no joined worker takes jobs, or the
 * end that has it stops calling drain(), or ends and nobody calls terminate(). It is settled
 * ONCE: a result that comes twice gives settle() false. The queue sees no other death: where a
 * worker can end by itself (Node), call terminate() then. Also when that dispose() threw:
 * main may not have heard of it. The lost worker's result lane is yours: drain it BEFORE
 * terminate(), each result that is still in it costs another run of its job. A result that
 * arrives later can still be settled.
 *
 * `maxReissues`, an integer >= 0, is for a job that kills its workers: after a terminate()
 * found it with the dead worker it is issued again at most that often, then it is given up:
 * it runs no more and stays `pending`. `takeExhausted()` returns the ticket of such a job,
 * once each, else -1; settle(ticket) ends it. An end that left does not count. A
 * terminate() can also count against a job that another worker had only just claimed.
 * Default: no limit.
 *
 * `push(src, offset, length = words)` copies `length` elements of `src` from
 * `offset`. 0 accepted (`ticket` then names the job), 1 full, 3 `length` is not an
 * integer in [0, words], 4 after dispose(). On shared memory also 1 while a recovery is
 * owed: the memory for it could not be allocated. terminate() does not throw then, the workers that are
 * left finish what is in the ring, the lost jobs stay `pending`, and each push(), join() or
 * terminate() tries again (join() throws the error). Full: every slot holds a job that is
 * not settled, or one a worker still reads (`pending` + `held`); for a moment also
 * while a worker is between two steps of taking a job, or, when the stack limit cut its
 * drain() or pass short there, until its next drain() or watch(). A refusal is a code, not a
 * throw; `src` and `offset` are not checked (as in mailbox()), so a `src` of null
 * throws when there is something to copy. A getter in `src` may throw, push, settle
 * or dispose: a push that does not return 0 leaves nothing behind. The same at the stack
 * limit: push() throws and has changed nothing, or it returns 0 and the job is in; a
 * worker that sleeps may then be woken only by the next push(), join() or lost worker.
 *
 * `settle(ticket)` is true once per accepted job. Anything else is false and
 * counted in `dupes`. A ticket value comes back after 2^30 / capacity uses of its
 * slot: a duplicate that arrives later than that settles the wrong job. The slot of
 * a settled job is used again only after the worker has finished with it: until then
 * it counts in `held`.
 *
 * `pending`: accepted and not settled, null after dispose(). `workers`: ends that
 * were sent the memory in use (or, without one, their id) and have not refused it, left or been terminated. One whose
 * post() threw is missing here: it gets the memory at its next hello, at the next join()
 * or recovery, and, if the post() came from a recovery, at the next push(), which tries
 * each such end once and takes the job in any case. `ticket` is -1 before the first
 * accepted push.
 *
 * `dispose()` ends the queue for good: jobs that are not settled are given up, every
 * worker's end is told, the handles are free for another queue. A listener's
 * removal or a post() that throws stops none of it; the first error is thrown at
 * the end. Then push() returns 4, settle() false. After a throw call it again: that does
 * what is left, and tells the ends whose post() threw. The handle is free all the same. An
 * end that was not told refuses another queue with this id, and is over then.
 *
 * @param {{ capacity: number, words: number, type?: "i32"|"f64" }} layout
 * @param {{ mode?: "auto"|"shared"|"transfer", id?: number, maxReissues?: number }} [options]
 */
export function mpmc(layout, options) {
  const P = "lite-worker: mpmc";
  const opt = options === undefined ? {} : options;
  const G = mpmcShape(layout, opt, ["mode", "id", "maxReissues"]);
  const mode = opt.mode === undefined ? "auto" : opt.mode;
  if (mode !== "auto" && mode !== "shared" && mode !== "transfer") {
    throw new Error(P + " options.mode must be 'auto', 'shared' or 'transfer'");
  }
  const most = opt.maxReissues;
  if (most !== undefined && (!Number.isInteger(most) || most < 0)) {
    throw new Error(P + " options.maxReissues must be an integer >= 0 (undefined: no limit)");
  }
  const coi = typeof crossOriginIsolated === "boolean" ? crossOriginIsolated : true;
  const can = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined" && coi;
  if (mode === "transfer" || (mode === "auto" && !can)) return mpmcTransfer(G, most);
  if (!can) {
    throw new Error(P + " options.mode 'shared' needs SharedArrayBuffer" +
      (typeof SharedArrayBuffer === "undefined" ? " (unavailable here)" : " under cross-origin isolation (COOP/COEP)"));
  }
  const id = G.id, cap = G.cap, words = G.words, bits = G.bits, mask = cap - 1;
  // Slot s: OWNER is Int32 word TW + s * SW of the SAB. Its payload starts at element
  // s * PE + P0 of a view that begins at the job table, the private one included.
  const TW = G.table >> 2, SW = G.stride >> 2, PE = G.stride / G.elt, P0 = 8 / G.elt;
  const useMask = (1 << (30 - bits)) - 1;
  const payload = (b, at) => G.tcode === 1 ? new Float64Array(b, at, cap * PE) : new Int32Array(b, at, cap * PE);

  // --- main's own record of the slots ---------------------------------------
  // The private table has the slots of the shared one, in memory no worker sees:
  // LENGTH and payload of every job (OWNER stays 0). A handler may write into the
  // view it gets, so a job that has to go out again comes from here.
  const own = new ArrayBuffer(cap * G.stride);
  let mineI = new Int32Array(own), mine = payload(own, 0);
  let cur = new Int32Array(cap).fill(-1);     // slot -> the ticket of its unsettled job, else -1
  const none = new Int32Array(0);             // `cur` after dispose(): no ticket is in it
  const use = new Int32Array(cap);            // slot -> its use counter
  // slot -> where its ticket is: 0 not in this ring (its worker has it from an earlier
  // one), 1 in this ring, 2 taken back out of it, 3 given up, 4 given up and reported.
  // Only at 1 will a worker mark the slot.
  // The arrays in a `let` are replaced by each recovery: see plan().
  let inRing = new Uint8Array(cap);
  let list = new Int32Array(cap);             // the free slots, first in, first out: nfree of them from fh
  const waits = new Int32Array(cap);          // settled slots whose finished mark is not here yet: nheld of them
  for (let s = 0; s < cap; s++) list[s] = s;
  // What seal() has claimed. It outlives a recovery that fails behind the seal: those
  // tickets are in no ring any more, so this list is all that knows their order.
  const taken = new Int32Array(cap);
  // How often a terminate() has cost the job of a slot its worker: spent[s] times,
  // counted for the ticket spentOn[s]. Another ticket there: not once yet.
  let spent = most === undefined ? null : new Int32Array(cap), spentOn = most === undefined ? null : new Int32Array(cap).fill(-1);
  let given = false;                          // there may be a slot at 3
  let fh = 0, nfree = cap, nheld = 0, npend = 0, ntaken = 0;
  // 0 open; -1 a recovery is owed; -2 open, but what follows a recovery is owed: a burial,
  // the memory in use for somebody, or a wake-up for the sleepers; 4 retired. push() goes
  // straight on only at 0.
  let gate = 0;
  let wakeOwed = false;                       // a push() could not wake the sleepers; gate is not 0 then
  let closing = false;                        // inside dispose()
  let last = -1, dupes = 0, reissued = 0;

  // --- the generation -------------------------------------------------------
  // The memory of the next generation, filled but not in use: what can fail (the
  // allocation) is over before anything changes.
  let gen = 0;
  const fresh = () => {
    const b = new SharedArrayBuffer(G.bytes), h = new Int32Array(b), v = payload(b, G.table);
    for (let p = 0; p < cap; p++) h[160 + 2 * p] = p;
    h[129] = cap; h[130] = words; h[131] = G.tcode;
    Atomics.store(h, 132, gen + 1);
    return { sab: b, i32: h, pv: v, gen: gen + 1 };
  };
  const g1 = fresh();
  let sab = g1.sab, i32 = g1.i32, pv = g1.pv;
  gen = g1.gen;

  // A slot goes back to the free list in two plain writes, and they stand wherever that
  // happens: a function for it would be a call, a call can throw (the stack limit), and
  // the slot would be on no list any more.

  // Take back the settled slots a worker has finished with. Returns the free ones.
  const reap = () => {
    for (let k = 0; k < nheld;) {
      const s = waits[k];
      if (Atomics.load(i32, TW + s * SW) < 0) { waits[k] = waits[--nheld]; inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; } else k++;
    }
    return nfree;
  };

  // Put the ticket of slot s into the ring and wake every sleeping worker. False: the cell of
  // that position is still in use (a worker has claimed it and not given it back), or
  // the ring is full. ENQ is read from the SAB each time. Main is the only one that
  // pushes, so its CAS does not fail; the loop is the algorithm's. When a call in here
  // throws, push() finds out how far it came: inRing[s] is 1 from the publish on.
  const put = (s) => {
    const h = i32;
    let p = Atomics.load(h, 32);
    for (;;) {
      const c = 160 + ((p & mask) << 1), d = ((Atomics.load(h, c) - p) << 2) >> 2;
      if (d < 0) return false;
      if (d > 0) { p = Atomics.load(h, 32); continue; }
      const q = Atomics.compareExchange(h, 32, p, (p + 1) & 0x3FFFFFFF);
      if (q !== p) { p = q; continue; }
      h[c + 1] = cur[s];
      Atomics.store(h, c, (p + 1) & 0x3FFFFFFF);
      break;
    }
    inRing[s] = 1;
    // Published first, then the look at WAITERS: a worker that goes to sleep does it
    // the other way round, so one of the two sees the other.
    if (Atomics.load(h, 96) !== 0) {
      const e = Atomics.load(h, 64);
      Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);
      Atomics.notify(h, 64);
    }
    return true;
  };

  // Every sleeper looks at the ring and at STATE again.
  const rouse = (h) => {
    const e = Atomics.load(h, 64);
    Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);
    Atomics.notify(h, 64);
  };

  // End this generation: no new claim is wanted (STATE), what no worker has claimed
  // is claimed here, in order, and every sleeper is woken to see it. It can be called
  // again after a throw. A ticket is written down before the next call: from the CAS
  // on no ring has it.
  const seal = () => {
    const h = i32;
    Atomics.store(h, 128, 1);
    let p = Atomics.load(h, 0);
    for (;;) {
      const c = 160 + ((p & mask) << 1), d = ((Atomics.load(h, c) - p - 1) << 2) >> 2;
      if (d < 0) break;
      if (d > 0) { p = Atomics.load(h, 0); continue; }
      const q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);
      if (q !== p) { p = q; continue; }
      const t = h[c + 1];
      taken[ntaken++] = t;
      if (cur[t & mask] === t) inRing[t & mask] = 2;   // else it is settled already
      Atomics.store(h, c, (p + cap) & 0x3FFFFFFF);
      p = (p + 1) & 0x3FFFFFFF;
    }
    rouse(h);
  };

  // --- the workers ----------------------------------------------------------
  // One entry per joined handle: { h, reg, end, off, ks, gone, told }. told: bury() has come
  // to its posts, so a join() that failed does not try them again. ks: one member per
  // end that said hello, { k, w, g, n, busy, end }: w = its worker id, 0 once it is lost;
  // g = the generation of the last lw:mq:gen that went out, 0 = none: it has the memory
  // in use when g is `gen`; n = how many were sent in all, counted up to 2; busy = one is
  // being posted, further up the stack; end: 0, or w: a lw:mq:end is owed to it, or -w:
  // that is being posted, further up the stack.
  // dead: entries that are over, by terminate() or by a join() that failed, and not let
  // go yet. A terminated one stays in the handle's registry until a recovery has covered
  // it, so that terminate() can be called again for that.
  const ends = [], dead = [];
  let wid = 0;
  // The worker ids main has let go since the last recovery -> whether terminate() did
  // it. By id: which call recovers in the end says nothing about whose job it was.
  let lost = new Map();
  const lose = (m, killed) => {
    if (m.w === 0) return;
    if (gate !== 4) gate = -1;                // an ended queue stays ended
    lost.set(m.w, killed);
    m.w = 0;
  };
  // Every end of an entry that is over while its handle lives: lost, and to be told.
  const quit = (e) => { e.ks.forEach((m) => { if (m.w !== 0) { m.end = m.w; lose(m, false); } }); };
  const unreg = (e) => { if (e.reg.get(id) === e.end) e.reg.delete(id); };
  const member = (e, d) => {
    if (e.gone || !d || d.id !== id) return null;
    for (let i = 0; i < e.ks.length; i++) if (e.ks[i].k === d.k) return e.ks[i];
    return null;
  };
  const onHello = (e, d) => {
    if (e.gone || !d || d.id !== id || typeof d.k !== "number" || (d.k | 0) !== d.k || d.k < 1) return;
    let m = member(e, d);
    if (m === null) {
      // Above what another queue gave on this handle. Past 2^31 - 1 the end refuses it; such
      // a number is not kept, or all later ends of this queue would refuse too.
      const w = (e.reg.w > wid ? e.reg.w : wid) + 1;
      if (w <= 0x7FFFFFFF) { wid = w; e.reg.w = w; }
      m = { k: d.k, w: w, g: 0, n: 0, busy: false, end: 0 };
      e.ks.push(m);
    }
    send(e, m);
  };
  // Give a member the memory in use, if it has not got it.
  const send = (e, m) => {
    if (m.busy) return;
    m.busy = true;
    try {
      // A loop: post() can run code that ends in a recovery. The one inside finds this
      // member busy and leaves it to us, or the older memory would arrive after the newer.
      while (m.g !== gen && m.w !== 0 && !e.gone && gate !== 4) {
        const g = gen;
        // Before the post(): the answer, or the same hello again, can come inside it. One
        // that throws is not passed on, as it would end the dispatch of a message, a
        // terminate() or a join(): `workers` does not count this end.
        m.g = g;
        if (m.n < 2) m.n++;
        try { e.h.post("lw:mq:gen", { id: id, k: m.k, w: m.w, g: g, sab: sab }); } catch (x) { if (gen === g) { m.g = 0; break; } }
      }
    } finally { m.busy = false; }             // the loop can throw too: a busy end would get no memory any more
  };
  // One round: the memory in use for every member that has not got it. A post() that ran a
  // recovery or dispose() has made the rest of it pointless. Called from inside a post()
  // of a round of the same memory it does nothing: that round goes on.
  let round = 0;                              // the generation of the round that is running, or 0
  const serve = () => {
    const g = gen, outer = round;
    // The wake-up first, in a try of its own: the posts do not depend on it. After a
    // recovery i32 is a newer memory than that push() saw. No harm: the seal has woken
    // the sleepers of the old one.
    if (wakeOwed) { try { rouse(i32); wakeOwed = false; } catch (x) { /* still owed */ } }
    if (outer === g) return;
    round = g;
    try {
      ends.slice().forEach((e) => { e.ks.slice().forEach((m) => { if (gen === g && gate !== 4) send(e, m); }); });
    } finally { round = outer; }
    // Only a round that came to its end can say that nothing is owed. busy: that post()
    // can still throw. dead: a burial that was cut short.
    if (gate !== -2 || wakeOwed || dead.length !== 0) return;
    for (let i = 0; i < ends.length; i++) {
      const ks = ends[i].ks;
      for (let j = 0; j < ks.length; j++) if (ks[j].w !== 0 && (ks[j].g !== gen || ks[j].busy)) return;
    }
    gate = 0;
  };
  // An end that left is not marked anywhere as finished with its jobs: it is lost like
  // a dead one. It says nothing after this, so its member goes; the loss is written down
  // first, or a call cut short between the two would forget the worker.
  const onLeft = (e, d) => {
    const m = member(e, d);
    if (m === null) return;
    const had = m.w !== 0;
    lose(m, false);
    e.ks.splice(e.ks.indexOf(m), 1);
    if (had) retry();
  };
  // It refused the memory. The member stays, or its next hello would be a new end. The
  // first memory it was ever sent: it cannot hold a job. A later one: it can, from the
  // memory before, whatever reason it gives.
  const onNo = (e, d) => {
    const m = member(e, d);
    if (m === null || m.w === 0) return;
    if (m.n < 2) { m.w = 0; return; }
    lose(m, false);
    retry();
  };

  // An entry that is over goes in steps, because the last two run foreign code: first
  // everything of our own (gone, quit(), unreg()), then the listeners (hush()), then the
  // posts. Any of them can be made again after a throw, and does only what is left.
  // This is the last one: each end that is owed a lw:mq:end gets it once. While one is being
  // posted the frame that does it decides: whoever comes by meanwhile posts nothing and
  // keeps the entry. One whose post() threw is dropped, but after dispose() it stays owed,
  // for the next dispose().
  const tell = (e, errs) => {
    e.ks.forEach((m) => {
      const w = m.end;
      if (w <= 0) return;
      m.end = -w;
      // No call between the post() and these writes. 0 by now: the handle was terminated.
      try { e.h.post("lw:mq:end", { id: id, k: m.k, w: w }); m.end = 0; } catch (x) {
        if (m.end !== 0) m.end = gate === 4 ? w : 0;
        errs[errs.length] = x;
      }
    });
  };
  const owing = (e) => e.ks.some((m) => m.end !== 0);
  const hear = (e, type, fn) => {
    const f = e.h.on(type, (d) => { fn(e, d); });
    if (typeof f !== "function") throw new Error(P + " join(): on() of the handle must return an off() function");
    e.off[e.off.length] = f;                  // no call: the listener is there already
    if (e.gone) throw new Error(P + " join(): the queue was disposed, or the handle terminated, meanwhile");
  };
  // The handle of e was terminated: e.end, through the registry. Run again while the
  // entry is still there. Nothing is posted to that handle. A recovery that fails throws
  // nothing here: it is owed, and the steps of terminate() behind this one have to run.
  // But when the entry could not even be taken out (the stack limit), no push() would
  // make up for it: then terminate() has to throw, and the caller calls it again.
  const kill = (e) => {
    if (gate === 4) {
      // Ended. A lw:mq:end that is still owed goes with the worker it was for.
      for (let i = 0; i < e.ks.length; i++) { e.ks[i].w = 0; e.ks[i].end = 0; }
      unreg(e);
      return;
    }
    try {
      e.ks.forEach((m) => { lose(m, true); m.end = 0; });
      if (!e.gone) {
        ends.splice(ends.indexOf(e), 1);
        dead[dead.length] = e;                // no call behind the splice: all of it or nothing
        e.gone = true;
      }
      if (gate !== -1) { bury(); serve(); }
    } catch (x) { if (!e.gone) throw x; }     // else the rest is owed: the recovery, its posts, a wake-up, or a burial (dead)
    retry();
  };
  // Let go of the dead entries. An off() is foreign code: when a recovery fails in there,
  // the entries that are left stay in the registry. Any call can throw (the stack limit),
  // so an entry leaves dead last, when nothing of it is left to do: until then the next
  // burial finds it and goes on with it. An off() can bury too, or add an entry: hence the
  // second look at the end of the list.
  // An off() that throws is not called again, also when it threw for want of stack and may
  // never have begun: nobody can tell the two apart. Its listener may stay then, and does
  // nothing: the entry is gone. One of a join() that failed can still be in `ends`. After
  // dispose() the entries are that function's.
  const bury = () => {
    while (gate !== -1 && gate !== 4 && dead.length !== 0) {
      const e = dead[dead.length - 1], i = ends.indexOf(e);
      if (i !== -1) ends.splice(i, 1);
      unreg(e);
      hush(e, []);
      if (gate === 4) return;
      e.told = true;
      tell(e, []);
      if (owing(e)) return;
      if (dead[dead.length - 1] === e) dead.length--;
    }
  };

  // --- the recovery ----------------------------------------------------------
  // A new memory for the workers that are left. plan() does all that can fail, and builds
  // everything new beside the old: the memory, and main's own lists. recover() then puts
  // it in place.
  const plan = () => {
    dead.forEach(quit);                       // a join() that failed may have been cut short before it did that
    // Every allocation comes before the seal. When the big one fails the old memory is
    // not sealed, and the workers that are left finish what is in its ring.
    const p = {
      mem: fresh(), lost: new Map(),
      inRing: new Uint8Array(cap), list: new Int32Array(cap), nfree: 0,
      spent: most === undefined ? null : new Int32Array(cap), spentOn: most === undefined ? null : new Int32Array(cap),
      given: given, again: 0
    };
    const alive = new Set();
    ends.forEach((e) => { e.ks.forEach((m) => { if (m.w !== 0) alive.add(m.w); }); });
    let killed = false;
    lost.forEach((by) => { if (by) killed = true; });
    seal();
    // From here on nothing of ours changes until recover() does it: a throw leaves a
    // sealed memory and the list of what was taken back, and the next call starts again.
    p.inRing.set(inRing);
    if (most !== undefined) { p.spent.set(spent); p.spentOn.set(spentOn); }
    // The free slots in their order, then the settled ones: no mark is awaited any more,
    // as the slots of the new memory have no reader. A slot that a push() holds while it
    // reads its src is on neither list, and stays so.
    for (let k = 0; k < nfree; k++) p.list[k] = list[(fh + k) & mask];
    for (let k = 0; k < nheld; k++) { p.list[nfree + k] = waits[k]; p.inRing[waits[k]] = 0; }
    p.nfree = nfree + nheld;
    // The new memory. Plain writes are enough, as no worker has seen it; the post()
    // publishes it. The old job table is only read by now: a worker that is left still
    // reads it.
    const h = p.mem.i32, v = p.mem.pv;
    let n = 0;                                // the jobs in the new ring
    const carry = (s, owner) => {
      // From the private table: a handler may have written into the view it got.
      const a = s * SW, o = s * PE + P0, len = mineI[a + 1];
      for (let k = 0; k < len; k++) v[o + k] = mine[o + k];
      h[TW + a + 1] = len;
      h[TW + a] = owner;
    };
    const enter = (s) => {
      carry(s, 0);
      h[161 + 2 * n] = cur[s];
      h[160 + 2 * n] = ++n;
      p.inRing[s] = 1;
    };
    // What was taken back goes first, in its order. A job that kills its worker then
    // comes behind all the others, not in front of them for ever.
    for (let i = 0; i < ntaken; i++) {
      const s = taken[i] & mask;
      if (cur[s] === taken[i]) enter(s);
    }
    for (let s = 0; s < cap; s++) {
      if (cur[s] === -1 || inRing[s] > 1) continue;
      const ow = Atomics.load(i32, TW + s * SW), w = Math.abs(ow);
      // A mark counts as its worker's: the result is on its way.
      if (alive.has(w)) { carry(s, ow); p.inRing[s] = 0; continue; }
      // 0: claimed, and the claimer had not got to its OWNER store. It may be a live
      // worker, which then runs the job as well; but it may be the dead one, and nobody
      // else would ever say so. Twice is allowed, never is not.
      // Only a terminate() counts: of its own worker, or, when OWNER does not name one
      // that was lost, of any.
      if (most !== undefined && (lost.has(w) ? lost.get(w) : killed)) {
        const before = spentOn[s] === cur[s] ? spent[s] : 0;
        if (before >= most) { p.inRing[s] = 3; p.given = true; continue; }
        p.spentOn[s] = cur[s]; p.spent[s] = before + 1;
      }
      enter(s); p.again++;
    }
    h[32] = n;
    return p;
  };

  // gate is -1 from the first loss until the commit: whatever throws before that leaves
  // the recovery owed, and push(), join(), terminate() or the next loss tries again.
  const recover = () => {
    const old = i32;
    let p;
    try { p = plan(); } catch (x) {
      // A push() can owe a wake (wakeOwed), and while this recovery is owed too nobody else
      // pays it: push() returns 1 then. The others look again, and go on with the ring if
      // it is not sealed yet.
      try { rouse(old); } catch (y) { /* the next attempt wakes them */ }
      throw x;
    }
    // The commit. It has no call in it, not even of Atomics, and no loop: at the stack
    // limit a call can throw, and so can a loop between two turns, and half a commit
    // would lose jobs, count them twice or put two into one slot.
    const f = p.mem;
    inRing = p.inRing; list = p.list; fh = 0; nfree = p.nfree;
    spent = p.spent; spentOn = p.spentOn; given = p.given;
    nheld = 0; ntaken = 0; reissued += p.again;
    lost = p.lost;
    gen = f.gen; sab = f.sab; i32 = f.i32; pv = f.pv;
    // Not 0: at the stack limit not one of the posts below may go out, and push() would
    // take jobs that no worker can see. serve() opens the gate.
    gate = -2;
    // The commit is over. Foreign code from here on, the posts last.
    try { bury(); } finally { serve(); }
  };
  const retry = () => { if (gate === -1) { try { recover(); } catch (x) { /* it stays owed */ } } };

  // push() with the gate not open: the code to return, or 0: go on. One attempt per call.
  // It posts, and a post() can close the gate again. Posts that are still owed after that
  // do not stop the push: one broken handle would stop all the others.
  const reopen = (n) => {
    if (gate === 4) return 4;
    if (n !== undefined && (typeof n !== "number" || (n >>> 0) !== n || n > words)) return 3;
    if (gate === -2) { try { bury(); serve(); } catch (x) { /* the next push() tries again */ } } else retry();
    return gate === 4 ? 4 : gate === -1 ? 1 : 0;
  };

  // The checks of join(). early: an entry of this queue that waits for a recovery does
  // not count, as join() is about to try that.
  const joinable = (handle, early) => {
    if (gate === 4) throw new Error(P + " join() after dispose()");
    // One live queue per id on a handle.
    const reg = mpmcCheck(handle, P + " join()");
    if (reg !== undefined && reg.has(id) && !(early && dead.some((x) => x.h === handle))) {
      throw new Error(P + (ends.some((x) => x.h === handle) ? " join(): this handle is in this queue already"
        : " join(): another live queue has id " + id + " on this handle (dispose() it first)"));
    }
  };

  return {
    join: (handle) => {
      joinable(handle, true);
      // Now what is owed: a recovery (its error is the caller's), or a memory whose post()
      // threw. Both run foreign code, so the checks are made again.
      if (gate !== -1) { bury(); serve(); }
      while (gate === -1) recover();
      joinable(handle, false);
      const reg = handle.__lwMq || mpmcRegistry(handle);
      const e = { h: handle, reg: reg, end: null, off: [], ks: [], gone: false, told: false };
      e.end = () => { kill(e); };
      try {
        reg.set(id, e.end);
        ends.push(e);
        // hello last: a transport can deliver inside on(), and an end that says hello and
        // leaves at once must find somebody listening for the second message.
        hear(e, "lw:mq:left", onLeft);
        hear(e, "lw:mq:no", onNo);
        hear(e, "lw:mq:hello", onHello);
        handle.post("lw:mq:join", { id: id });
      } catch (x) {
        // Taken back. No call first: whatever is cut short below, the entry is over and in
        // `dead`, and a recovery is owed if it has ends. An end that has the memory by now
        // is told: it would go on under a worker id that main no longer knows. It may have
        // claimed a job before it hears that.
        dead[dead.length] = e;
        if (!e.gone) { e.gone = true; if (e.ks.length !== 0 && gate !== 4) gate = -1; }
        try { quit(e); retry(); unreg(e); hush(e, []); if (!e.told) tell(e, []); bury(); if (gate === -2) serve(); } catch (y) { /* x is the error */ }
        throw x;
      }
    },

    push: (src, offset, length) => {
      if (gate !== 0) { const r = reopen(length); if (r !== 0) return r; }
      const n = length === undefined ? words : length;
      if (typeof n !== "number" || (n >>> 0) !== n || n > words) return 3;
      if (nfree === 0 && reap() === 0) return 1;
      // The slot is off the list before src is read: src may run code that pushes.
      const s = list[fh], o = s * PE + P0, m = mine;
      let r = 0;
      fh = (fh + 1) & mask; nfree--;
      try {
        for (let k = 0; k < n; k++) m[o + k] = src[offset + k];
        // src may have ended the queue, or a worker: the slot was on no list meanwhile, so
        // a recovery has left it alone. Its posts have had their try in this push().
        if (gate !== 0 && gate !== -2) r = reopen(n);
      } catch (x) { list[(fh + nfree) & mask] = s; nfree++; throw x; }   // no call: x can be the stack limit
      if (r !== 0) { list[(fh + nfree) & mask] = s; nfree++; return r; }
      // Everything below reads the generation that is current now, and runs no foreign code.
      const t = (use[s] << bits) | s, a = s * SW, h = i32, v = pv;
      try {
        cur[s] = t;
        mineI[a + 1] = n;
        for (let k = 0; k < n; k++) v[o + k] = m[o + k];
        h[TW + a + 1] = n;
        Atomics.store(h, TW + a, 0);          // the mark of the slot's last job goes
        if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }
      } catch (x) {
        // The stack limit, at any call above. Plain reads and writes only until the books
        // are right: the next call would throw too. The slot's own byte says how far put()
        // came. It was 0 on the free list, and a push() inside src had another slot.
        if (inRing[s] !== 1) {
          // Not published. A position that was taken and has no ticket would stop every
          // worker there for good. Its cell still says "free". ENQ goes back by a plain
          // write: no worker reads it.
          const p = (h[32] - 1) & 0x3FFFFFFF;
          if (h[160 + ((p & mask) << 1)] === p) h[32] = p;
          cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++;
          throw x;
        }
        // Published: a worker may run the job already, so it counts, but the wake-up may be
        // missing, and a job in the ring wakes nobody by itself. Once more from this frame,
        // which has more room than put() had, and for all sleepers. Else it is owed.
        try {
          const e = Atomics.load(h, 64);
          Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);
          Atomics.notify(h, 64);
        } catch (y) { wakeOwed = true; gate = -2; }
      }
      use[s] = (use[s] + 1) & useMask;
      npend++; last = t;
      return 0;
    },

    settle: (ticket) => {
      // A slot with no unsettled job has -1 in cur: a negative number is never a ticket.
      if (typeof ticket !== "number" || ticket < 0) { dupes++; return false; }
      const s = ticket & mask;
      if (cur[s] !== ticket) { dupes++; return false; }
      // Claimed or not: the slot is free only after the mark. The worker may still read it.
      // The load is the only call, and nothing is written before it: it can throw.
      if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0) waits[nheld++] = s;
      else { inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; }
      cur[s] = -1; npend--;
      return true;
    },

    takeExhausted: () => {
      if (!given || gate === 4) return -1;
      for (let s = 0; s < cap; s++) if (inRing[s] === 3) { inRing[s] = 4; return cur[s]; }
      given = false;
      return -1;
    },

    get ticket() { return last; },
    get pending() { return gate === 4 ? null : npend; },
    get held() { reap(); return nheld; },
    get dupes() { return dupes; },
    get reissued() { return reissued; },
    get workers() {
      let n = 0;
      ends.forEach((e) => { e.ks.forEach((m) => { if (m.g === gen && m.w !== 0 && !e.gone) n++; }); });
      return n;
    },
    get mode() { return "shared"; },

    // One that was cut short goes on when it is called again, and one whose posts threw
    // sends those again: every step does only what is left, and the entries leave last.
    dispose: () => {
      if (closing) return;                    // from an off() or a post() in here
      closing = true;
      const errs = [];
      try {
        // Over, whatever is cut short below. A push() that is reading its src now still
        // gives its slot back.
        gate = 4; wakeOwed = false;
        cur = none; npend = 0; nheld = 0;
        if (i32 !== null) seal();
        sab = null; i32 = null; pv = null; mineI = null; mine = null;
        const all = Array.from(new Set(dead.concat(ends)));   // the entry of a join() that is failing is on both
        all.forEach((e) => { e.gone = true; quit(e); unreg(e); });
        all.forEach((e) => { hush(e, errs); });
        all.forEach((e) => { tell(e, errs); });
        // An entry with an end that could not be told stays, for the next dispose().
        dead.splice(0, dead.length, ...all.filter(owing));
        ends.length = 0;
      } finally { closing = false; }
      if (errs.length !== 0) throw errs[0];
    }
  };
}

// Both modes: take the listeners of an entry off. Each off() is called once. It is foreign
// code: one that throws stops nothing.
function hush(e, errs) {
  while (e.off.length !== 0) { const f = e.off.pop(); try { f(); } catch (x) { errs.push(x); } }
}
// For join(), in both modes. The hidden registry is handle.__lwMq, a Map: queue id ->
// the function terminate() calls, which takes the handle out of that queue. This checks
// the handle and returns its registry, or undefined.
function mpmcCheck(handle, M) {
  if (handle instanceof WorkerHandle && handle._dead) throw new Error(M + ": handle destroyed; call defineWorker() again");
  if (!handle || typeof handle.post !== "function" || typeof handle.on !== "function") {
    throw new Error(M + " needs a WorkerHandle, or a transport with post()/on()");
  }
  if (handle.__lwMq === undefined && !Object.isExtensible(handle)) {
    throw new Error(M + " needs an extensible handle (it keeps a hidden queue-id registry)");
  }
  return handle.__lwMq;
}
function mpmcRegistry(handle) {
  const reg = new Map();
  // A WorkerHandle pre-declares the slot (no late hidden class).
  const slot = Object.getOwnPropertyDescriptor(handle, "__lwMq");
  if (slot !== undefined && slot.writable === true) handle.__lwMq = reg;
  else Object.defineProperty(handle, "__lwMq", { value: reg, configurable: true });
  return reg;
}

// ---------------------------------------------------------------------------
// Main's end of mpmc() without shared memory, mode "transfer". Not serialized. G is
// what mpmcShape() returned, `most` is options.maxReissues.
//
// Main keeps each job until it is settled, in a table no worker sees, and posts it to
// an end that wants jobs and has a free place. MAIN counts the places: a job takes one
// when it is posted, `done` or `back` frees it. The end cannot say how many are free:
// it does not see a job that is on its way. A message with a worker id that main has
// let go is about places nobody counts any more.
//
// Slot s: OWNER is Int32 word s * SW (the id the job was posted to, else 0), LENGTH the
// next word, the payload starts at element s * PE + P0. The jobs that wait are a doubly
// linked list of slots. Index CAP is both its ends: next[CAP] is the first, prev[CAP]
// the last. So neither putting in at the back nor taking out needs a branch.
//
// Any call can throw (the stack limit), one of our own functions at its entry too. So
// where a job, a slot, a place or an end changes hands, the writes that belong together
// stand there in full, with no call between them. What follows from them is stir(): it
// may fail, and the next push(), join(), message or loss tries again. A post() comes
// after the state it tells about, as the other end can answer inside it.
// ---------------------------------------------------------------------------
function mpmcTransfer(G, most) {
  const M = "lite-worker: mpmc join()";
  const id = G.id, CAP = G.cap, low = CAP - 1, SW = G.stride >> 2, PE = G.stride / G.elt, P0 = 8 / G.elt;
  const f64 = G.tcode === 1, lastUse = (1 << (30 - G.bits)) - 1;
  let head = new Int32Array(new ArrayBuffer(CAP * G.stride));    // OWNER and LENGTH
  let body = f64 ? new Float64Array(head.buffer) : head;         // the payloads
  const cur = new Int32Array(CAP).fill(-1);   // slot -> the ticket of its unsettled job, else -1
  const uses = new Int32Array(CAP);           // slot -> its use counter
  const at = new Uint8Array(CAP);             // slot -> 1 waits, 3 given up, 4 given up and reported, else 0
  const next = new Int32Array(CAP + 1), prev = new Int32Array(CAP + 1);
  next[CAP] = CAP; prev[CAP] = CAP;
  const pool = new Int32Array(CAP);           // the free slots, first in, first out: npool of them from first
  for (let s = 0; s < CAP; s++) pool[s] = s;
  let first = 0, npool = CAP;
  // A terminate() has cost the job costOf[s] of slot s its worker cost[s] times.
  const cost = new Int32Array(most === undefined ? 0 : CAP), costOf = new Int32Array(cost.length).fill(-1);
  let some = false;                           // there may be a slot at 3
  let over = false, count = 0, ticket = -1, dupes = 0, reissued = 0, wid = 0;

  // One entry per joined handle: { h, reg, end, off, ks, gone, told }. gone: over, and in
  // fallen until bury() is done with it; told: as in mpmc().
  // ks: one member per end that said hello, { k, w, on,
  // want, n, out, end }: w = its worker id, 0 once it is lost; on = its lw:mq:gen: 0 not
  // posted, 1 posted, 2 it has it (it said want); n = its places, out = the filled ones;
  // end = its lw:mq:end, as in mpmc().
  const joined = [], fallen = [];

  // The end m is lost: its jobs wait again, behind all others, by slot number. Only a
  // loss by terminate() (killed) counts against maxReissues.
  const forget = (m, killed) => {
    const w = m.w;
    m.want = false;                           // no new job for it, also when this is cut short
    for (let s = 0; w !== 0 && s < CAP; s++) {
      if (cur[s] === -1 || head[s * SW] !== w) continue;
      head[s * SW] = 0;
      if (killed && most !== undefined) {
        if (costOf[s] !== cur[s]) { costOf[s] = cur[s]; cost[s] = 0; }
        if (cost[s] >= most) { at[s] = 3; some = true; continue; }
        cost[s]++;
      }
      const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;
      reissued++;
    }
    // Last: a loop can throw between two turns (the stack limit), and the next call goes on.
    m.w = 0;
  };

  // Post what waits: to the end with the fewest jobs out, among equals to the one that
  // joined first. A post() can change everything, so each turn looks again. An end whose
  // post() threw gets no more in this call: a broken one would keep it here for ever.
  const dispatch = () => {
    let bad = null;
    while (next[CAP] !== CAP) {
      let to = null, h = null;
      for (let i = 0; i < joined.length; i++) {
        for (let j = 0, ks = joined[i].ks; j < ks.length; j++) {
          const m = ks[j];
          if (joined[i].gone || m.w === 0 || !m.want || m.out >= m.n || (to !== null && m.out >= to.out)) continue;
          let b = bad;
          while (b !== null && b.m !== m) b = b.up;
          if (b === null) { to = m; h = joined[i].h; }
        }
      }
      if (to === null) return;
      const s = next[CAP], t = cur[s], w = to.w, n = head[s * SW + 1], o = s * PE + P0;
      let sent = false;
      try {
        // An array of its own: a message with a view of the table would copy all of it.
        const p = f64 ? new Float64Array(n) : new Int32Array(n);
        for (let k = 0; k < n; k++) p[k] = body[o + k];
        next[CAP] = next[s]; prev[next[s]] = CAP; at[s] = 0; head[s * SW] = w; to.out++; sent = true;
        h.post("lw:mq:job", { id: id, k: to.k, w: w, t: t, n: n, p: p });
      } catch (x) {
        // A post() that threw has sent nothing: the place counted for it is free again, also
        // when a settle() inside it took the job. A job still with that end waits again.
        if (sent && to.out > 0) to.out--;
        if (cur[s] === t && head[s * SW] === w) {
          head[s * SW] = 0;
          const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;
        }
        bad = { m: to, up: bad };
      }
    }
  };

  const strike = (e) => { if (e.reg.get(id) === e.end) e.reg.delete(id); };
  // Tell the ends that are owed a lw:mq:end: see tell() in mpmc().
  const tell = (e, errs) => {
    e.ks.forEach((m) => {
      const w = m.end;
      if (w <= 0) return;
      m.end = -w;
      try { e.h.post("lw:mq:end", { id: id, k: m.k, w: w }); m.end = 0; } catch (x) {
        if (m.end !== 0) m.end = over ? w : 0;
        errs[errs.length] = x;
      }
    });
  };
  const owing = (e) => e.ks.some((m) => m.end !== 0);
  // Let go of the fallen entries. Each leaves the list last: cut short anywhere, the next
  // call goes on with it. An off() or a post() can end up in here too. After dispose() the
  // entries are that function's.
  const bury = () => {
    while (!over && fallen.length > 0) {
      const e = fallen[fallen.length - 1], i = joined.indexOf(e);
      e.ks.forEach((m) => { if (m.w !== 0) m.end = m.w; forget(m, false); });
      if (i !== -1) joined.splice(i, 1);
      strike(e);
      hush(e, []);
      if (over) return;
      e.told = true;
      tell(e, []);
      if (owing(e)) return;
      if (fallen[fallen.length - 1] === e) fallen.length--;
    }
  };
  // Whatever is still to be done, the posts last. What a post() in here changes it does
  // itself, in a stir() of its own. A worker id goes out with the number of its end (k):
  // an end that left before it read its own would leave it to the next one.
  const stir = () => {
    bury();
    for (let i = 0; i < joined.length; i++) {
      const e = joined[i];
      for (let j = 0; j < e.ks.length && !e.gone; j++) {
        const m = e.ks[j];
        if (m.on !== 0 || m.w === 0) continue;
        m.on = 1;
        try {
          e.h.post("lw:mq:gen", { id: id, k: m.k, w: m.w, g: 0, mode: "transfer", cap: CAP, words: G.words, type: G.tcode });
        } catch (x) { if (m.on === 1) m.on = 0; }
      }
    }
    dispatch();
  };

  // The handle of e was terminated: e.end, through the registry. Nothing is posted to it.
  // A throw out of the loop: a loss is not written down. The entry is in the registry
  // then, and the next terminate() goes on.
  const died = (e) => {
    if (over) {
      // Ended: a lw:mq:end that is still owed, see dispose(), goes with the worker.
      for (let i = 0; i < e.ks.length; i++) { e.ks[i].w = 0; e.ks[i].end = 0; }
      strike(e);
      return;
    }
    for (let i = 0; i < e.ks.length; i++) { e.ks[i].end = 0; forget(e.ks[i], true); }
    if (!e.gone) { e.gone = true; fallen[fallen.length] = e; }
    try { stir(); } catch (x) { /* nothing is lost by it */ }
  };

  // A message of an end. Its calls come before its writes: a throw has changed nothing.
  const whole = (x) => typeof x === "number" && (x | 0) === x && x >= 1;
  const heard = (e, type, d) => {
    if (e.gone || !d || d.id !== id) return;
    const ks = e.ks, n = d.n, t = d.t;
    let i = 0;
    while (i < ks.length && ks[i].k !== d.k) i++;
    if (i === ks.length) {
      // Only the first hello of an end makes a member, and stir() answers it.
      if (type === "hello" && whole(d.k)) {
        const w = (e.reg.w > wid ? e.reg.w : wid) + 1;   // see onHello() in mpmc()
        if (w <= 0x7FFFFFFF) { wid = w; e.reg.w = w; }
        ks[i] = { k: d.k, w: w, on: 0, want: false, n: 0, out: 0, end: 0 };
      }
      return;
    }
    const m = ks[i];
    // It says nothing after `left`: its member goes. After `no` the member stays, or the
    // next hello of that end would make a new one.
    if (type === "left" || type === "no") {
      forget(m, false);
      if (type === "left") ks.splice(i, 1);
    }
    if (m.w === 0 || d.w !== m.w) return;
    if (type === "stop") m.want = false;
    else if (type === "want") { if (whole(n) && n <= CAP) { m.want = true; m.n = n; m.on = 2; } }
    else if (type === "done") { if (whole(n)) m.out = m.out > n ? m.out - n : 0; }
    else if (type === "back" && typeof t === "number" && t >= 0) {
      const s = t & low;
      if (m.out > 0) m.out--;
      if (cur[s] !== t || head[s * SW] !== m.w) return;     // not with that end any more
      head[s * SW] = 0;
      const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;
    }
  };

  return {
    join: (handle) => {
      bury();                                 // first: it runs foreign code
      if (over) throw new Error(M + " after dispose()");
      const reg = mpmcCheck(handle, M) || mpmcRegistry(handle);
      if (reg.has(id)) throw new Error(M + ": a live queue with id " + id + " has this handle already (this one, or another)");
      const e = { h: handle, reg: reg, end: null, off: [], ks: [], gone: false, told: false };
      e.end = () => { died(e); };
      try {
        reg.set(id, e.end);
        joined[joined.length] = e;
        // hello last: a transport can deliver inside on(), and what an end says next must
        // find somebody listening. Every message is an occasion for stir().
        ["left", "no", "want", "stop", "done", "back", "hello"].forEach((type) => {
          const off = handle.on("lw:mq:" + type, (d) => { heard(e, type, d); try { stir(); } catch (x) { /* the next one */ } });
          if (typeof off !== "function") throw new Error(M + ": on() must return an off() function");
          e.off[e.off.length] = off;
          if (e.gone) throw new Error(M + ": disposed or terminated meanwhile");
        });
        handle.post("lw:mq:join", { id: id });
      } catch (x) {
        // Taken back. An end that has its worker id by now is lost, and is told: by bury(),
        // or after a dispose() in here by the two calls behind it.
        e.gone = true; fallen[fallen.length] = e;
        try { bury(); hush(e, []); if (!e.told) tell(e, []); stir(); } catch (y) { /* fallen keeps the rest */ }
        throw x;
      }
      try { stir(); } catch (x) { /* it has joined */ }
    },

    push: (src, offset, length) => {
      if (over) return 4;
      const n = length === undefined ? G.words : length;
      if (typeof n !== "number" || (n >>> 0) !== n || n > G.words) return 3;
      if (npool === 0) {
        // Where every post() threw, no message will come: this push() has to try again.
        try { stir(); } catch (x) { /* the next push() */ }
        if (over) return 4;
        if (npool === 0) return 1;
      }
      // The slot first: src may run code that pushes, settles or ends the queue.
      const s = pool[first], o = s * PE + P0, b = body;
      first = (first + 1) & low; npool--;
      try { for (let k = 0; k < n; k++) b[o + k] = src[offset + k]; } catch (x) {
        pool[(first + npool) & low] = s; npool++;
        throw x;
      }
      if (over) { pool[(first + npool) & low] = s; npool++; return 4; }
      // Accepted: no call from here to the last of these writes.
      const t = (uses[s] << G.bits) | s, z = prev[CAP];
      cur[s] = t; head[s * SW] = 0; head[s * SW + 1] = n;
      next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;
      uses[s] = (uses[s] + 1) & lastUse;
      count++; ticket = t;
      try { stir(); } catch (x) { /* the job waits */ }
      ticket = t;                             // a push() inside a post() has set its own
      return 0;
    },

    // The slot is free at once. An end that has the job runs it all the same, and its
    // place comes back with `done`.
    settle: (t) => {
      const s = typeof t === "number" ? t & low : 0;
      if (cur[s] !== t || t < 0) { dupes++; return false; }
      if (at[s] === 1) { next[prev[s]] = next[s]; prev[next[s]] = prev[s]; }
      at[s] = 0; cur[s] = -1; count--;
      pool[(first + npool) & low] = s; npool++;
      return true;
    },

    takeExhausted: () => {
      for (let s = 0; some && s < CAP; s++) if (at[s] === 3) { at[s] = 4; return cur[s]; }
      some = false;
      return -1;
    },

    get ticket() { return ticket; },
    get pending() { return over ? null : count; },
    get held() { return 0; },                 // workers read copies
    get dupes() { return dupes; },
    get reissued() { return reissued; },
    get workers() {
      let n = 0;
      joined.forEach((e) => { e.ks.forEach((m) => { if (m.on !== 0 && m.w !== 0 && !e.gone) n++; }); });
      return n;
    },
    get mode() { return "transfer"; },

    // One that was cut short goes on when it is called again, and tells the ends whose
    // post() threw again: such an entry stays in `fallen`.
    dispose: () => {
      over = true; count = 0; some = false; head = null; body = null;
      next[CAP] = CAP; prev[CAP] = CAP;
      for (let s = 0; s < CAP; s++) cur[s] = -1;
      const all = Array.from(new Set(fallen.concat(joined))), errs = [];
      all.forEach((e) => {
        e.gone = true; strike(e);
        e.ks.forEach((m) => { if (m.w !== 0) { m.end = m.w; m.w = 0; } });
      });
      all.forEach((e) => { hush(e, errs); });
      all.forEach((e) => { tell(e, errs); });
      fallen.splice(0, fallen.length, ...all.filter(owing));
      joined.length = 0;
      if (errs.length > 0) throw errs[0];
    }
  };
}

export default defineWorker;
