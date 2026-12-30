/**
 * @zakkster/lite-worker -- type declarations.
 * @copyright Zahary Shinikchiev
 */

/** Package version (1.7.0). Kept in three-place sync with package.json and CHANGELOG.md. */
export declare const VERSION: string;

/** Options passed to {@link defineWorker}. */
export interface WorkerOptions {
  /**
   * Worker classification. `"classic"` (default) has the broadest support and
   * is correct for self-contained bodies. `"module"` enables ESM syntax inside
   * the worker but requires a browser that supports module workers from Blob URLs.
   */
  type?: "classic" | "module";
  /** Optional worker name, surfaced in devtools. */
  name?: string;
  /** Called for uncaught worker errors (also emitted as the `"error"` event). */
  onError?: (error: Error) => void;
}

/** Options for a single {@link WorkerHandle.call} request. */
export interface CallOptions {
  /** Transferables to move (not copy) with the request. */
  transfer?: Transferable[];
  /** Reject the returned promise if no reply arrives within N milliseconds. */
  timeout?: number;
}

/**
 * A reply function handed to worker-side handlers of `call` requests. `data` is
 * copied; a view over a SharedArrayBuffer arrives as shared memory. To move a
 * buffer instead, list it: `reply(view, [view.buffer])`.
 */
export type Reply<R = unknown> = (data: R, transfer?: Transferable[]) => void;

/**
 * Worker-side channel, passed as the single argument to the module function.
 * Symmetric with the main-side {@link WorkerHandle}.
 */
export interface WorkerContext {
  /**
   * Subscribe to a typed message from the main thread. For `call` requests the
   * second argument is a reply function; for `post` messages it is `undefined`.
   * Dispatch: at most as many calls as there were handlers when the message started; each one still registered when its turn comes runs once, in registration order. One added meanwhile (also a re-registered one) waits for the next message, unless it takes the place of one that had not run yet and was removed meanwhile.
   *
   * A `call` handler returns a value or a promise, or calls `reply`; the first
   * value, reply or error wins. A returned value is copied, like a `reply`
   * without a transfer list. When every handler of that call has finished with no
   * value, the call resolves with `undefined`. To reply later, declare the
   * parameter, `(data, reply) => ...`: the call then waits for `reply`, until its
   * timeout or for good. `(...args)`, `arguments[1]` and a default value on either
   * parameter do not count as declared. A handler that throws rejects only its own
   * call, whatever it throws; `name`, `message` and `stack` arrive as strings.
   *
   * A `post` handler that throws, or returns a native promise that rejects, sends one
   * `"error"` message `{ message }` to the main thread; `onError` is not called.
   * A rejection is also thrown again in the worker as an `unhandledrejection`,
   * even if the handler had already caught that promise.
   */
  on<D = unknown, R = unknown>(
    type: string,
    handler: (data: D, reply?: Reply<R>) => void | R | Promise<R>
  ): () => void;
  /** Remove a typed handler previously registered with {@link WorkerContext.on}. */
  off(type: string, handler: (...args: any[]) => any): void;

  /** Subscribe to raw transferred buffers from the main thread. Dispatch order as in {@link WorkerContext.on}. */
  onRaw(handler: (buffer: ArrayBuffer | ArrayBufferView) => void): () => void;
  /** Remove a raw handler. */
  offRaw(handler: (buffer: ArrayBuffer | ArrayBufferView) => void): void;

  /** Fire-and-forget typed message to the main thread. */
  post(type: string, data?: unknown, transfer?: Transferable[]): void;
  /**
   * Raw transferred send to the main thread. If `transfer` is omitted and the
   * payload is an ArrayBuffer/view, its buffer is auto-transferred (detached
   * on this side). A view over a SharedArrayBuffer is sent as shared memory, not
   * transferred. This is the zero-GC hot path.
   */
  send(buffer: ArrayBuffer | ArrayBufferView, transfer?: Transferable[]): void;

  /**
   * Build a bounded, latest-wins frame channel over this worker's raw transport.
   * See {@link frameChannel}. One frame channel owns the raw stream -- do not also
   * use {@link WorkerContext.send}/{@link WorkerContext.onRaw} directly while it
   * is live.
   */
  frameChannel(
    layout: Exclude<FrameLayout, number>,
    options: FrameChannelOptions & { role: "producer" }
  ): ProducerFrameChannel;
  frameChannel<L, O>(
    layout: Seen<L, FrameLayout>,
    options: Seen<O, FrameChannelOptions & { role: "producer" }> & NeedsCapacity<L, O>
  ): ProducerFrameChannel;
  frameChannel(
    layout: Exclude<FrameLayout, number>,
    options: FrameChannelOptions & { role: "consumer" }
  ): ConsumerFrameChannel;
  frameChannel<L, O>(
    layout: Seen<L, FrameLayout>,
    options: Seen<O, FrameChannelOptions & { role: "consumer" }> & NeedsCapacity<L, O>
  ): ConsumerFrameChannel;

  /**
   * Receive a canvas adopted from the main thread via
   * {@link WorkerHandle.adoptCanvas}. The callback runs once per canvas it gets, with the
   * transferred OffscreenCanvas and a {@link CanvasControl} that surfaces forwarded
   * resize and visibility and offers an auto-pausing render loop. At a second canvas
   * the listeners that the callback added are dropped first, and so are those it added
   * on another control (not by that control's `dispose()`: use the off function); those
   * added outside it, or after an `await` in it, stay, and a running loop goes on until the next
   * {@link CanvasControl.frame}. The same control is returned at once, before there is
   * a canvas: see {@link PendingCanvasControl}. If the canvas came before this call and no
   * control has used it, the callback runs right after it returns, with its first
   * visibility and resize calls; if a control has used it (also one disposed), or the
   * call is made inside an `onCanvas()` callback, it waits for the next
   * {@link WorkerHandle.adoptCanvas}. An error thrown in the callback arrives
   * in `handle.on("error")`, also the rejection of a native promise that it returns (once,
   * also for a late control; thrown again in the worker as an unhandled rejection; the
   * `then()` of another thenable is not called). `options` is the rate of each `frame()` that has none.
   */
  onCanvas(
    cb: (canvas: OffscreenCanvas, control: CanvasControl) => void,
    options?: CanvasFrameOptions
  ): PendingCanvasControl;

  /**
   * Build one end of a lossless mailbox lane to or from the main thread, and the
   * push codes (`ctx.mailbox.FULL`, ...). See {@link mailbox}. The other end is
   * {@link WorkerHandle.mailbox} with the same layout and `id`.
   */
  readonly mailbox: ContextMailbox;

  /**
   * Build the worker's end of a pull-mode queue of main: this worker takes jobs
   * when it is free. Main's end is the {@link mpmc} export, with the same layout
   * and `id`. There are no code constants here.
   */
  readonly mpmc: ContextMpmc;

  /** Terminate this worker from the inside (`self.close()`). */
  close(): void;
}

/**
 * Main-thread handle returned by {@link defineWorker}. A type only: the package
 * exports no `WorkerHandle` at run time, so there is nothing to `new` or to test
 * with `instanceof`.
 */
export interface WorkerHandle {
  /** True once {@link WorkerHandle.spawn} has created the underlying Worker. */
  readonly spawned: boolean;
  /** True once {@link WorkerHandle.destroy} has run. */
  readonly destroyed: boolean;

  /**
   * Create the underlying Worker. Idempotent while spawned (returns `this`).
   * Throws if the handle was destroyed.
   */
  spawn(): this;

  /**
   * Raw transferred send (zero-GC hot path). No-op before spawn / after
   * terminate. If `transfer` is omitted and the payload is an ArrayBuffer/view,
   * its buffer is auto-transferred and becomes detached on this side. A view over
   * a SharedArrayBuffer is sent as shared memory, not transferred.
   */
  send(buffer: ArrayBuffer | ArrayBufferView, transfer?: Transferable[]): void;
  /** Subscribe to raw buffers pushed from the worker. Returns an unsubscribe fn. Dispatch order as in {@link WorkerContext.on}. */
  onRaw(handler: (buffer: ArrayBuffer | ArrayBufferView) => void): () => void;
  /** Remove a raw handler. */
  offRaw(handler: (buffer: ArrayBuffer | ArrayBufferView) => void): void;

  /** Fire-and-forget typed message. No-op before spawn / after terminate. */
  post(type: string, data?: unknown, transfer?: Transferable[]): void;
  /**
   * Typed request/response. Resolves with the worker's reply (`undefined` when its
   * handlers finished with no value, see {@link WorkerContext.on}), or rejects if the
   * payload or the reply cannot be cloned, the worker handler throws, there is
   * no handler, the call times out, the worker errors, the worker failed to
   * start, or the worker is terminated. Not every failed start is recognised:
   * give the first call a `timeout`. Allocates per call -- use
   * {@link WorkerHandle.send} for per-frame traffic.
   */
  call<R = unknown>(type: string, data?: unknown, opts?: CallOptions): Promise<R>;
  /** Subscribe to a typed message pushed from the worker. Returns unsubscribe fn. Also for `"error"`. Dispatch order as in {@link WorkerContext.on}. */
  on<D = unknown>(type: string, handler: (data: D) => void): () => void;
  /** Remove a typed handler. */
  off(type: string, handler: (...args: any[]) => any): void;

  /**
   * Build a bounded, latest-wins frame channel over this handle's raw transport.
   * See {@link frameChannel}. One frame channel owns the raw stream -- do not also
   * use {@link WorkerHandle.send}/{@link WorkerHandle.onRaw} directly while it is
   * live. For a producer channel here, call {@link WorkerHandle.spawn} first.
   * Throws after {@link WorkerHandle.destroy}.
   */
  frameChannel(
    layout: Exclude<FrameLayout, number>,
    options: FrameChannelOptions & { role: "producer" }
  ): ProducerFrameChannel;
  frameChannel<L, O>(
    layout: Seen<L, FrameLayout>,
    options: Seen<O, FrameChannelOptions & { role: "producer" }> & NeedsCapacity<L, O>
  ): ProducerFrameChannel;
  frameChannel(
    layout: Exclude<FrameLayout, number>,
    options: FrameChannelOptions & { role: "consumer" }
  ): ConsumerFrameChannel;
  frameChannel<L, O>(
    layout: Seen<L, FrameLayout>,
    options: Seen<O, FrameChannelOptions & { role: "consumer" }> & NeedsCapacity<L, O>
  ): ConsumerFrameChannel;

  /**
   * Hand a canvas to the worker via `transferControlToOffscreen()` and keep it in
   * sync: a ResizeObserver forwards size changes (device pixels + dpr) and
   * `visibilitychange` forwards tab visibility so the worker's render loop can
   * auto-pause. Pair with {@link WorkerContext.onCanvas}. Throws if the canvas does
   * not support `transferControlToOffscreen`, and if there is no live worker (call
   * {@link WorkerHandle.spawn} first); nothing is transferred then. A second call on a
   * live worker ends the first adoption; if that teardown throws, the new canvas is
   * wired anyway (unless the teardown itself called terminate(), destroy() or adoptCanvas())
   * and the error then comes out of this call. {@link WorkerHandle.terminate} ends it too;
   * a canvas can be transferred only once, so the next worker needs a new element.
   */
  adoptCanvas(canvasEl: HTMLCanvasElement, options?: AdoptCanvasOptions): CanvasAdoption;

  /**
   * Build one end of a lossless mailbox lane to or from the worker. See
   * {@link mailbox}. The other end is {@link WorkerContext.mailbox} with the same
   * layout and `id`. The push codes are on the {@link mailbox} export, not here.
   * Throws after {@link WorkerHandle.destroy}.
   */
  mailbox(layout: MailboxLayout, options: MailboxProducerOptions): MailboxProducer;
  mailbox<W extends number = 0>(layout: MailboxSlabLayout & { words?: W }, options: MailboxProducerOptions): MailboxSlabProducer<W>;
  mailbox<T extends MailboxType>(layout: MailboxLayout & { type: T }, options: MailboxConsumerOptions<T>): MailboxConsumer;
  mailbox(layout: MailboxLayout & { type?: undefined }, options: MailboxConsumerOptions<"i32">): MailboxConsumer;
  mailbox(layout: MailboxLayout, options: MailboxConsumerOptions): MailboxConsumer;
  mailbox<T extends MailboxType>(layout: MailboxSlabLayout & { type: T }, options: MailboxSlabConsumerOptions<T>): MailboxConsumer;
  mailbox(layout: MailboxSlabLayout & { type?: undefined }, options: MailboxSlabConsumerOptions<"i32">): MailboxConsumer;
  mailbox(layout: MailboxSlabLayout, options: MailboxSlabConsumerOptions): MailboxConsumer;

  /**
   * Terminate the worker, reject all pending calls and retire the mailbox lanes
   * built on this handle: a producer's push returns 4 (RETIRED) from now on, a
   * consumer still delivers what had arrived, then serves no later producer. Build
   * both ends again for the next worker. A {@link frameChannel} consumer you keep on
   * this handle reads the next worker's producer. The handle stays reusable -- call
   * {@link WorkerHandle.spawn} again to restart. If it throws (the Worker's own terminate(),
   * say), call it again: the next call does what this one did not reach. Of the canvas
   * two things stay: a listener whose own removal threw, and the listeners of an adoption
   * that an adoptCanvas() inside the call that threw had replaced. The jobs of this
   * worker in a joined {@link mpmc} queue go to the others; after spawn(), join again.
   */
  terminate(): this;
  /**
   * Idempotent full teardown: terminate, drop all handlers, and mark the handle
   * dead first, so a throw out of terminate() still leaves it destroyed, its handlers
   * cleared, and the error comes out of this call. Call it again then: it ends what the first
   * call did not reach. Safe to call multiple times. After this, spawn(), mailbox() and
   * frameChannel() throw and call() rejects.
   */
  destroy(): void;
}

/** The raw-transport shape frameChannel needs. Both {@link WorkerHandle} and {@link WorkerContext} satisfy it. */
export interface RawTransport {
  send(buffer: ArrayBuffer | ArrayBufferView, transfer?: Transferable[]): void;
  onRaw(handler: (buffer: ArrayBuffer | ArrayBufferView) => void): () => void;
}

/**
 * Frame buffer layout. A number is a Float32 stride (floats per instance, e.g.
 * lite-gl `LAYOUT.POINT`) and needs `capacity` in the options; `{ stride,
 * capacity }` is the same but self-contained; `{ bytes }` is a generic byte buffer.
 */
export type FrameLayout =
  | number
  | { stride: number; capacity: number }
  | { bytes: number };

/** Options for {@link frameChannel}. */
export interface FrameChannelOptions {
  /** Which half this endpoint is. Required. */
  role: "producer" | "consumer";
  /**
   * Transport for the frames.
   *  - `"auto"` (default) -- use the SharedArrayBuffer fast path when it's
   *    available (cross-origin isolated, and the transport has `post`/`on`),
   *    otherwise fall back to the transferable ring transparently. A consumer with no
   *    memory left for its views throws where the offer arrives and reads no frame:
   *    dispose() it and build it again.
   *  - `"shared"` (alias `"sab"`) -- require the shared path; throws when it
   *    isn't available rather than silently degrading.
   *  - `"transfer"` -- always use the transferable ring.
   *
   * The ends may differ in `mode`. A `"transfer"` consumer refuses shared memory, and
   * an `"auto"` producer then goes to the ring. `"shared"` throws when THIS side cannot
   * share; it does not check the other end.
   */
  mode?: "auto" | "shared" | "sab" | "transfer";
  /** Pool size -- the number of buffers that ping-pong (or shared slots). Default 2, minimum 2. The producer's count is the one that counts: a consumer takes it over in shared mode. */
  count?: number;
  /** Instance capacity, required when `layout` is a bare stride number. */
  capacity?: number;
  /** Consumer-only, transferable mode: called with the view each time a new frame swaps in. */
  onFrame?: (view: Float32Array | Uint8Array, buffer: ArrayBuffer) => void;
}

/**
 * An argument that has to be an `As`, and whose own type the compiler notes as `T`.
 * It always resolves to `As`, so a misspelt key is still an error.
 */
type Seen<T, As> = [T] extends [never] ? T : As;

/**
 * Asks the options `O` for `capacity` when the layout `L` is a bare stride number.
 * Options whose type declares `capacity` as optional, as {@link FrameChannelOptions}
 * does, pass: only the run time sees whether it is set. A type parameter does not
 * pass: give it `& { capacity: number }`.
 */
type NeedsCapacity<L, O> =
  L extends number ? ("capacity" extends keyof O ? unknown : { capacity: number }) : unknown;

interface FrameChannelBase {
  readonly role: "producer" | "consumer";
  /**
   * Which transport this endpoint settled on. Can change from "shared" to "transfer" once on
   * a producer with `mode: "auto"`, when a consumer refuses shared memory. A consumer's follows
   * the producer it reads, and can change each time; read it after the first frame.
   */
  readonly mode: "shared" | "transfer";
  /** True when running on the SharedArrayBuffer fast path. */
  readonly shared: boolean;
  /** `"f32"` for stride layouts, `"bytes"` for `{ bytes }` layouts. */
  readonly kind: "f32" | "bytes";
  /** Float stride (0 for a `{ bytes }` layout). */
  readonly stride: number;
  /** Instance capacity (0 for a `{ bytes }` layout). */
  readonly capacity: number;
  /** Byte length of each pooled buffer. */
  readonly byteLength: number;
  /** Number of pooled buffers. A consumer's is its own option until it attaches to shared memory, then that producer's. */
  readonly count: number;
  /**
   * Detach from the transport and release references. Idempotent. After a producer's
   * dispose(), a shared consumer you keep goes over to the next producer of the same
   * byte length on the same transport, built before or after this call. Inside `fill()`,
   * it makes that `produce()` return `false`: the frame is not sent.
   */
  dispose(): void;
}

/** Producer half: fills and publishes frames. */
export interface ProducerFrameChannel extends FrameChannelBase {
  readonly role: "producer";
  /**
   * Fill the next free buffer via `fill(view, buffer)` and publish it. In
   * transferable mode this transfers the buffer and returns `false` when no
   * buffer is free -- the frame is dropped (latest-wins) and your loop advances.
   * Buffers lost with a disposed or terminated consumer are replaced when the next one
   * is built, or at its dispose() if another one is still there; a transport without
   * `post` / `on` cannot do that.
   * In shared mode the writer always has a slot, so it returns `true` and an unread frame is
   * simply superseded in place. Either way nothing queues. In shared mode it returns `false`
   * after dispose(), with `mode: "shared"` once a `mode: "transfer"` consumer has refused the
   * memory, until some consumer has taken it, or inside a `fill` of the same channel. With
   * `mode: "auto"` it also does so when the ring's buffers could not be allocated for a
   * `mode: "transfer"` consumer and no consumer has taken the memory; the next consumer that is
   * built makes it try again.
   *
   * In shared mode a `produce()` of the same channel inside `fill`, directly or through a
   * callback, returns `false`: its `fill` is not called, and the outer frame is published
   * whole. That holds to the end of a `fill` in which the channel went to the ring. In
   * transferable mode it works while a buffer is free. Up to 1.7.0 a consumer in shared mode
   * could then read a mix of the two frames, and `torn` did not count it: with 1.7.0 or older,
   * do not nest.
   *
   * `fill` must be synchronous. In shared mode, what it writes after an `await` lands in a
   * frame that is already published.
   */
  produce(fill: (view: Float32Array | Uint8Array, buffer: ArrayBuffer | SharedArrayBuffer) => void): boolean;
  /**
   * Buffers currently free to write (always `count` in shared mode). When two ring producers
   * overlap on one transport, it can count buffers the other one has sent, also for a while
   * after that one's dispose(): go by what `produce()` returns.
   */
  readonly free: number;
  /**
   * Only on a producer built in shared mode: total frames published. Goes on over a switch
   * to the ring. Unsigned: starts again at 0 after 2^32 frames.
   */
  readonly published?: number;
}

/** Consumer half: reads the freshest frame. */
export interface ConsumerFrameChannel extends FrameChannelBase {
  readonly role: "consumer";
  /**
   * The freshest frame's view, or `null` before the first frame arrives (in shared mode
   * also after going over to a new producer, until that one's first frame).
   * Non-destructive and allocation-free -- views are cached (one per slot in
   * shared mode, one per buffer in transferable mode) -- so it is safe to call
   * every animation frame. In shared mode a call that meets a publish can leave
   * `hasNew` true for the frame it just gave; `readInto()` does not.
   *
   * Live-view boundary. Transferable mode: the view is yours until the next
   * frame arrives; then its buffer is sent back and, over a real worker, the
   * view detaches (length 0). Shared mode: the slot held a complete frame when
   * `read()` looked; the producer refills it on the `count`-th `produce()` after
   * the one that wrote it, possibly while you read, and nothing tells you. Do
   * not hold the view across a yield; use {@link ConsumerFrameChannel.readInto}
   * for data you keep or compare.
   */
  read(): Float32Array | Uint8Array | null;
  /**
   * Copy the freshest frame into `dst`, then re-check the seqlock; a publish
   * that lands mid-copy costs a try, up to 4. Returns `false` if nothing has
   * been published yet, every try lost, or the held ring frame has been sent away
   * (see {@link ConsumerFrameChannel.hasNew}). After `false`, `dst` may hold part of
   * a lost try: to keep the last frame, read into a second buffer and swap on
   * `true`. In shared mode the copy is tear-free by ARM's rules (x86: its load
   * order) and V8's code, not by the JS spec. A worker killed by `terminate()`
   * in the middle of a publish can leave a consumer that stays with `false` until
   * a new producer is attached: call `spawn()` on the same handle and build the
   * producer again, or use `read()` meanwhile.
   * {@link ConsumerFrameChannel.read} is the fast path.
   */
  readInto(dst: Float32Array | Uint8Array): boolean;
  /**
   * True when a frame has arrived that has not yet been read. False when the held ring
   * frame has been sent away (another consumer sent it back, or your code transferred
   * its buffer): nothing is left to read.
   */
  readonly hasNew: boolean;
  /**
   * Frames this consumer never saw (latest-wins). transfer: frames superseded before they were
   * read. shared: counted at each read, from the attach; it goes on at a new producer and takes
   * in the old one's unread frames, a ring frame included. Not counted: a frame an old
   * ring producer sends after this consumer has gone over to the next, shared one.
   */
  readonly dropped: number;
  /** Shared mode only: `readInto()` tries a publish landed in, plus `read()` calls that met one in progress. */
  readonly torn: number;
  /** transfer: frames this consumer has got on the ring (time spent in shared mode does not reset it); shared: frames seen at last read (read-driven, not publish-driven; starts again at a new producer). Unsigned in shared mode: after 2^32 frames it starts again at 1. 0 before any activity. */
  readonly received: number;
  /** shared: FRAMES seq value at the last read; transfer: mirrors `received`. -1 before the first, and again at a new producer (shared). Unsigned in shared mode: after 2^32 frames it starts again at 1. */
  readonly lastFrame: number;
}

export type FrameChannel = ProducerFrameChannel | ConsumerFrameChannel;

/**
 * Build a bounded, latest-wins frame channel over a raw transport (a
 * {@link WorkerHandle} or a worker-side {@link WorkerContext}).
 *
 * A fixed pool of `count` ArrayBuffers (default 2) ping-pongs between producer
 * and consumer via ownership transfer: no per-frame data allocation, no object
 * clone. When the consumer falls behind, intermediate frames drop (latest-wins)
 * instead of queueing.
 *
 * Either end can be replaced. dispose() the old producer, or terminate() its worker, and
 * a consumer you keep reads the next one; a shared consumer does not leave a producer
 * that did neither. `terminate()` reaches only consumers built on the handle itself. A
 * ring producer built for a consumer you keep also takes in the old one's buffers:
 * `count` + 1 at rest, up to `count` more per replacement while it runs fast.
 *
 * Two ring consumers may overlap: both read every frame, and either can be disposed first. A
 * disposed one that had a frame posts one message, so that the producer can replace the buffer
 * (needs `post` and `on`). Never transfer a frame's buffer yourself: it is lost until the next
 * consumer is built, or one of two (one that had a frame) is disposed.
 *
 * Two channels on one transport need different byte lengths: messages carry no channel
 * name, so two of one size take each other's frames. See "Replacing an end" in README.md
 * for the cases in which a kept consumer has to be built again.
 */
export declare function frameChannel(
  transport: RawTransport,
  layout: Exclude<FrameLayout, number>,
  options: FrameChannelOptions & { role: "producer" }
): ProducerFrameChannel;
export declare function frameChannel<L, O>(
  transport: RawTransport,
  layout: Seen<L, FrameLayout>,
  options: Seen<O, FrameChannelOptions & { role: "producer" }> & NeedsCapacity<L, O>
): ProducerFrameChannel;
export declare function frameChannel(
  transport: RawTransport,
  layout: Exclude<FrameLayout, number>,
  options: FrameChannelOptions & { role: "consumer" }
): ConsumerFrameChannel;
export declare function frameChannel<L, O>(
  transport: RawTransport,
  layout: Seen<L, FrameLayout>,
  options: Seen<O, FrameChannelOptions & { role: "consumer" }> & NeedsCapacity<L, O>
): ConsumerFrameChannel;

/** What a mailbox lane needs from its transport. Both {@link WorkerHandle} and {@link WorkerContext} satisfy it. */
export interface MailboxTransport {
  /** Must deliver every message, once and in order, and throw only if it did not send. */
  post(type: string, data?: unknown): void;
  on(type: string, handler: (data: any) => void): () => void;
}

/** Element type of a mailbox lane. */
export type MailboxType = "i32" | "f64";

/**
 * The arrays a mailbox lane hands to `onRecord`: Int32Array for `"i32"`, Float64Array
 * for `"f64"`. `MailboxView` alone is either of them: the type of the view on a lane
 * whose `type` is not known at compile time.
 */
export type MailboxView<T extends MailboxType = MailboxType> =
  { i32: Int32Array; f64: Float64Array }[T];

/** Layout of a lane with fixed-size records. Both ends must pass the same one. */
export interface MailboxLayout {
  /** Records the lane can hold: a power of two in [1, 2^28], within the size limit of `words`. */
  capacity: number;
  /** Elements per record, an integer >= 1. `capacity * words` elements take at most 2^30 bytes. */
  words: number;
  /** Element type. Default `"i32"`; an i32 lane stores ToInt32 of each value, unchecked. */
  type?: MailboxType;
  slotWords?: undefined;
}

/** Layout of a slab lane: each record also carries 0 to `slotWords` payload elements. Both ends must pass the same one. */
export interface MailboxSlabLayout {
  /** Records the lane can hold: a power of two in [1, 2^27], within the size limit of `slotWords`. */
  capacity: number;
  /** Fixed elements per record beside the payload, an integer >= 0. Default 0. */
  words?: number;
  /** Element type of the fixed elements and the payload. Default `"i32"`. */
  type?: MailboxType;
  /**
   * Longest payload of one record, in elements, an integer >= 1.
   * `capacity * (words + 1 + slotWords)` elements take at most 2^30 bytes.
   */
  slotWords: number;
}

interface MailboxBaseOptions {
  /**
   * Transport for the records.
   *  - `"auto"` (default) -- the SharedArrayBuffer where it exists and the page is
   *    cross-origin isolated, otherwise messages (the fallback).
   *  - `"shared"` -- throws at construction without a usable SharedArrayBuffer. On a
   *    producer, push returns 5 (REJECTED) if the consumer refuses it. A consumer
   *    still takes messages from a producer that offers no shared memory. If the
   *    consumer cannot map the memory, the records go as messages instead.
   *  - `"transfer"` -- always the fallback.
   */
  mode?: "auto" | "shared" | "transfer";
  /**
   * Lane id, an integer in [0, 2^30 - 1]. Default 0. Both ends use the same one.
   * Unique per role on one transport: a producer and a consumer may share an id.
   */
  id?: number;
}

/** Options for the producer end of a lane. */
export interface MailboxProducerOptions extends MailboxBaseOptions {
  role: "producer";
}

interface MailboxConsumerBaseOptions extends MailboxBaseOptions {
  role: "consumer";
  /**
   * `"auto"` (default): {@link MailboxConsumer.watch} may be used. `"manual"`:
   * `watch()` returns `false` and the lane only moves when you call `drain()`.
   */
  wake?: "auto" | "manual";
}

/** Options for the consumer end of a fixed lane. `T` is the lane's `type`. */
export interface MailboxConsumerOptions<T extends MailboxType = MailboxType> extends MailboxConsumerBaseOptions {
  /**
   * Called once per record, in push order. The record is
   * `view[offset .. offset + words)`, valid only inside the call: copy what you
   * keep. If it throws, the record is delivered again by the next `drain()`.
   */
  onRecord: (view: MailboxView<T>, offset: number) => void;
}

/** Options for the consumer end of a slab lane. `T` is the lane's `type`. */
export interface MailboxSlabConsumerOptions<T extends MailboxType = MailboxType> extends MailboxConsumerBaseOptions {
  /**
   * Called once per record, in push order. The payload is
   * `view[offset .. offset + length)`, the fixed elements are
   * `meta[metaOffset .. metaOffset + words)`. Both are valid only inside the
   * call: copy what you keep. If it throws, the record is delivered again by the
   * next `drain()`.
   */
  onRecord: (
    view: MailboxView<T>,
    offset: number,
    length: number,
    meta: MailboxView<T>,
    metaOffset: number
  ) => void;
}

interface MailboxEnd {
  readonly id: number;
  readonly capacity: number;
  /** Fixed elements per record. */
  readonly words: number;
  /** Longest payload in elements; 0 on a fixed lane (0 is not valid in a layout). */
  readonly slotWords: number;
  readonly type: MailboxType;
  /** Size of the lane's SharedArrayBuffer in bytes (also reported on the fallback, which has none). */
  readonly byteLength: number;
  /**
   * The configured mode until the two ends have agreed, or a consumer has taken a
   * record as a message; then what this end uses.
   * A `"shared"` producer that was refused still reports `"shared"`; its push
   * returns 5 (REJECTED). A producer whose consumer could not map the memory
   * keeps its configured `mode`; `attached` is `false`.
   */
  readonly mode: "auto" | "shared" | "transfer";
  /**
   * True while this end uses the SharedArrayBuffer. A consumer built after another
   * one ended can read `true`, and `mode` `"shared"`, on memory its producer has
   * given up: an `"auto"` producer's records then come as messages, none is lost.
   */
  readonly attached: boolean;
  /**
   * Records not yet delivered. Producer: accepted and not yet known delivered,
   * never too low; on the fallback it lags by one ack. Consumer: what the next
   * `drain()` delivers if nothing else arrives. `null` when this end can no longer
   * tell (retired, refused, failed closed, disposed). `null` is not zero: test
   * "all delivered" with `=== 0`.
   */
  readonly pending: number | null;
  /**
   * End the lane on this side and free its id. Idempotent. Records a producer had
   * already pushed still reach the consumer; a consumer delivers nothing more.
   */
  dispose(): void;
}

/** Producer end of a fixed lane. One producer per lane at a time. */
export interface MailboxProducer extends MailboxEnd {
  readonly role: "producer";
  /**
   * Copy `words` elements of `src` from `offset` into the lane. Returns
   *  - 0 OK: accepted (not: delivered).
   *  - 1 FULL: not accepted, push it again later. Also the answer until the
   *    consumer exists and has replied.
   *  - 4 RETIRED: not accepted; the lane has ended. Build a new producer, and a
   *    new consumer too unless only this producer was disposed.
   *  - 5 REJECTED: not accepted; the consumer refused a `"shared"` lane.
   *
   * Never drops silently. `src` must be a plain typed array (or plain array): its
   * values and length are not checked, and a getter or Proxy that pushes on the
   * same lane during the copy can lose records. With such a `src` it throws only
   * if the transport's `post()` throws, and then the record was not accepted.
   */
  push(src: ArrayLike<number>, offset: number): 0 | 1 | 4 | 5;
}

/**
 * The last two arguments of {@link MailboxSlabProducer.pushSlab}: required when `words`
 * is known to be 1 or more, optional as a pair when it is 0 or only known as `number`.
 */
export type MailboxMeta<W extends number = number> =
  0 extends W ? [] | [meta: ArrayLike<number>, metaOffset: number] :
  [meta: ArrayLike<number>, metaOffset: number];

/**
 * Producer end of a slab lane. One producer per lane at a time. `W` is the lane's
 * `words`, where the layout gives it as a literal.
 */
export interface MailboxSlabProducer<W extends number = number> extends MailboxEnd {
  readonly role: "producer";
  /**
   * Copy `length` payload elements of `src` from `offset`, and `words` fixed
   * elements of `meta` from `metaOffset`, into the lane as one record. Returns the
   * codes of {@link MailboxProducer.push}, plus 3 SLOT_TOO_SMALL: `length` is not
   * an integer in [0, slotWords], nothing changed. A BigInt or Symbol `length`
   * throws a TypeError. The rules for `src` hold for `meta` too.
   *
   * `meta` and `metaOffset` may be left out only on a lane with `words` 0. On any
   * other lane that call throws a TypeError and the lane is unchanged; it does not
   * compile where `words` is a literal in the layout.
   */
  pushSlab(
    src: ArrayLike<number>,
    offset: number,
    length: number,
    ...meta: MailboxMeta<W>
  ): 0 | 1 | 3 | 4 | 5;
}

/** Consumer end of a lane, fixed or slab. One consumer per lane at a time. */
export interface MailboxConsumer extends MailboxEnd {
  readonly role: "consumer";
  /**
   * Deliver every record that is here, in push order, through `onRecord`. Returns
   * the count; 0 when there is none, when disposed, or when called inside
   * `onRecord`. Never waits. An error of `onRecord` or of the transport's `post()`
   * is thrown to the caller.
   */
  drain(): number;
  /**
   * Deliver records as they arrive, with no `drain()` calls of your own. Returns
   * `false`, and changes nothing, when that is not possible: no
   * `Atomics.waitAsync` here (in any mode), `wake: "manual"`, or the lane was
   * disposed, terminated or has failed closed. Then call `drain()` yourself.
   *
   * Never calls `onRecord` before it returns. It keeps watching when a producer
   * is disposed and serves the next one; `terminate()` ends it. A throwing `onRecord` ends the watch; the
   * record stays for `drain()`, and the error surfaces as an unhandled rejection
   * (in Node that ends the process by default). A sleeping consumer does not keep
   * a Node process alive.
   */
  watch(): boolean;
  /**
   * Stop watching. A delivery that is running finishes first: called inside
   * `onRecord`, the records that were there when it began still arrive. Later ones
   * stay for `drain()` or the next `watch()`.
   */
  unwatch(): void;
  /** True between `watch()` and whatever ended it. */
  readonly watching: boolean;
}

/** The codes a push returns, as read-only properties of {@link mailbox} and of `ctx.mailbox`. */
export interface MailboxCodes {
  /** Accepted. */
  readonly OK: 0;
  /** No room, or no consumer has answered yet. Push it again later. */
  readonly FULL: 1;
  /** Reserved, never returned. */
  readonly SLAB_EXHAUSTED: 2;
  /** `pushSlab()` only: `length` is not an integer in [0, slotWords]. */
  readonly SLOT_TOO_SMALL: 3;
  /** The lane has ended. See {@link MailboxProducer.push}. */
  readonly RETIRED: 4;
  /** The consumer refused the SharedArrayBuffer of a `"shared"` lane. */
  readonly REJECTED: 5;
}

/** Type of {@link WorkerContext.mailbox}. */
export interface ContextMailbox extends MailboxCodes {
  (layout: MailboxLayout, options: MailboxProducerOptions): MailboxProducer;
  <W extends number = 0>(layout: MailboxSlabLayout & { words?: W }, options: MailboxProducerOptions): MailboxSlabProducer<W>;
  <T extends MailboxType>(layout: MailboxLayout & { type: T }, options: MailboxConsumerOptions<T>): MailboxConsumer;
  (layout: MailboxLayout & { type?: undefined }, options: MailboxConsumerOptions<"i32">): MailboxConsumer;
  (layout: MailboxLayout, options: MailboxConsumerOptions): MailboxConsumer;
  <T extends MailboxType>(layout: MailboxSlabLayout & { type: T }, options: MailboxSlabConsumerOptions<T>): MailboxConsumer;
  (layout: MailboxSlabLayout & { type?: undefined }, options: MailboxSlabConsumerOptions<"i32">): MailboxConsumer;
  (layout: MailboxSlabLayout, options: MailboxSlabConsumerOptions): MailboxConsumer;
}

/**
 * Build one end of a lossless, bounded lane with one producer and one consumer,
 * over a {@link WorkerHandle} or a {@link WorkerContext}. Where
 * {@link frameChannel} drops all but the newest frame, a mailbox delivers every
 * accepted record once and in order, and tells the producer when it is full.
 *
 * The records go through a SharedArrayBuffer ring where that is available, and
 * through messages with a credit window of `capacity` records where it is not.
 * Uses reserved `lw:mb:*` typed messages; the raw stream stays free, so it can run
 * beside a `frameChannel` on the same worker.
 *
 * A consumer that can use shared memory allocates 384 bytes when it is built, and throws a
 * RangeError if it cannot.
 */
export declare const mailbox: MailboxCodes & {
  (transport: MailboxTransport, layout: MailboxLayout, options: MailboxProducerOptions): MailboxProducer;
  <W extends number = 0>(transport: MailboxTransport, layout: MailboxSlabLayout & { words?: W }, options: MailboxProducerOptions): MailboxSlabProducer<W>;
  <T extends MailboxType>(transport: MailboxTransport, layout: MailboxLayout & { type: T }, options: MailboxConsumerOptions<T>): MailboxConsumer;
  (transport: MailboxTransport, layout: MailboxLayout & { type?: undefined }, options: MailboxConsumerOptions<"i32">): MailboxConsumer;
  (transport: MailboxTransport, layout: MailboxLayout, options: MailboxConsumerOptions): MailboxConsumer;
  <T extends MailboxType>(transport: MailboxTransport, layout: MailboxSlabLayout & { type: T }, options: MailboxSlabConsumerOptions<T>): MailboxConsumer;
  (transport: MailboxTransport, layout: MailboxSlabLayout & { type?: undefined }, options: MailboxSlabConsumerOptions<"i32">): MailboxConsumer;
  (transport: MailboxTransport, layout: MailboxSlabLayout, options: MailboxSlabConsumerOptions): MailboxConsumer;
};

/** Layout of an {@link mpmc} queue. Both ends must pass the same one. */
export interface MpmcLayout {
  /** Jobs that may be unsettled at once: a power of two in [2, 65536]. */
  capacity: number;
  /**
   * Longest payload of one job, in elements, an integer >= 1. The job table, on
   * shared memory the whole SharedArrayBuffer, is at most 2^30 bytes.
   */
  words: number;
  /** Element type. Default `"i32"`; an i32 queue stores ToInt32 of each value, unchecked. */
  type?: MailboxType;
}

/** Options for main's end, {@link mpmc}. */
export interface MpmcOptions {
  /**
   *  - `"auto"` (default) -- `"shared"` where that is possible, else `"transfer"`.
   *  - `"shared"` -- throws without SharedArrayBuffer and cross-origin isolation.
   *  - `"transfer"` -- each job is a message with a copy of its payload.
   *
   * The worker's end has no such option: it learns the mode from main.
   */
  mode?: "auto" | "shared" | "transfer";
  /** Queue id, an integer in [0, 2^30 - 1]. Default 0. The worker's end uses the same one. */
  id?: number;
  /**
   * For a job that kills its workers, an integer >= 0; left out: no limit. After a
   * terminate() found the job with the dead worker it is issued again at most this
   * often, then it is given up: it runs no more and stays `pending` until
   * settle(). See {@link MpmcQueue.takeExhausted}. An end that left by its own
   * dispose() does not count. The count is kept per ticket value: a new job that
   * gets the same value can inherit it (by reading, not pinned by a test). On shared memory a terminate() can also count
   * against a job that another worker had only just claimed; in mode `"transfer"`
   * it also counts a job that was posted to the dead worker and had not started.
   */
  maxReissues?: number;
}

/** Main's end of a pull-mode queue. See {@link mpmc}. */
export interface MpmcQueue {
  /**
   * Let a worker pull. `handle` is a {@link WorkerHandle}, or anything with
   * `post()` and `on() -> off` whose post() has delivered nothing when it throws.
   * Throws after dispose(), on a destroyed handle, and on a handle that already
   * has a live queue with this id. A join ends with terminate() of the handle:
   * after spawn(), join again.
   *
   * The queue sees no death but terminate() and the worker end's dispose(): where a
   * worker can end by itself, call terminate(). Drain the lost worker's result
   * lane before terminate(). If the worker end's dispose() threw, main may not
   * have heard of it: call that again, or terminate().
   */
  join(handle: MailboxTransport): void;
  /**
   * Copy `length` elements (default `words`) of `src` from `offset` into a job.
   *  - 0: accepted; {@link MpmcQueue.ticket} names the job.
   *  - 1: full, push it again later. Every slot holds a job that is not settled or
   *    counts in {@link MpmcQueue.held}; also for a moment while a worker takes a job, and,
   *    on shared memory, while the recovery from a lost worker is owed.
   *  - 3: `length` is not an integer in [0, words].
   *  - 4: after dispose().
   *
   * Never drops silently: a refusal is a code and leaves nothing behind. `src` and
   * `offset` are not checked, as in {@link MailboxProducer.push}; a `src` of null
   * throws when there is something to copy. At the stack limit push() throws and has
   * queued nothing, or returns 0 and the job is in; a worker that sleeps may then be
   * woken only by the next push(), join() or lost worker.
   */
  push(src: ArrayLike<number>, offset: number, length?: number): 0 | 1 | 3 | 4;
  /**
   * The ticket of the last accepted push, -1 before the first. A ticket is below
   * 2^30, and the value comes back after 2^30 / capacity uses of its slot
   * (1,048,576 at capacity 1024, 16,384 at 65536): see {@link MpmcQueue.settle}.
   */
  readonly ticket: number;
  /**
   * Accept the result of a job. True once per accepted job; anything else is false
   * and counted in `dupes`. A duplicate that arrives after the ticket value has
   * come back (see `ticket`) settles the wrong job. This does not cancel a job: one
   * that has not started can still run, and settle() is false for its result.
   */
  settle(ticket: number): boolean;
  /** Jobs accepted and not settled; null after dispose(). `null` is not zero. */
  readonly pending: number | null;
  /**
   * Slots of settled jobs that push() cannot use yet: a worker still reads the job,
   * or has not taken it from the ring (it can then still run). One that never falls: no
   * worker takes jobs, or one did not call {@link MpmcWorker.done} or did not go on
   * after its onJob threw. Always 0 in mode `"transfer"`.
   */
  readonly held: number;
  /** settle() calls that returned false. */
  readonly dupes: number;
  /** Jobs issued again because their worker was lost. */
  readonly reissued: number;
  /**
   * Worker ends that were sent the shared memory (in mode `"transfer"`, their id)
   * and have not refused it, left or been terminated. One whose post() threw is
   * missing until a later try reaches it: the next join() or lost worker, in mode
   * `"transfer"` also the next push(). An end with another layout refuses: it is
   * not counted, and its `attached` stays false. An end built before join(),
   * whose answer to it could not be posted, stays missing: build a new one in that
   * worker, or terminate(), spawn() and join().
   */
  readonly workers: number;
  /** What this queue uses, fixed at construction. */
  readonly mode: "shared" | "transfer";
  /**
   * The ticket of a job that `maxReissues` has given up, once each, else -1.
   * settle(ticket) ends it; until then it keeps its slot.
   */
  takeExhausted(): number;
  /**
   * End the queue for good: jobs that are not settled are given up, every worker's
   * end is told and is over, the handles are free for another queue. Then push()
   * returns 4, settle() false and join() throws. A listener's removal or a post()
   * that throws stops none of it; the first error is thrown at the end. After a throw
   * call it again: that does what is left, and tells the ends whose post() threw. An
   * end that was not told refuses another queue with this id: join() succeeds,
   * `workers` does not count it, and that end is over then.
   *
   * The shared memory is given back when every thread that used it, main too, has
   * collected garbage or ended; an idle worker may not collect for as long as it lives.
   * The same holds for the old memory after each lost worker.
   */
  dispose(): void;
}

/** Options for the worker's end, `ctx.mpmc()`. `T` is the queue's `type`. */
export interface MpmcWorkerOptions<T extends MailboxType = MailboxType> {
  /** Queue id, as on main. Default 0. */
  id?: number;
  /**
   * Jobs this end may hold unfinished, an integer in [1, capacity]. Default 1. In mode
   * `"transfer"` main sends that many ahead, also while a handler runs: if onJob does its
   * work before it returns, keep it at 1, or a long job holds up the ones behind it
   * while another worker is free.
   */
  inflight?: number;
  /** `"auto"` (default): {@link MpmcWorker.watch} may be used. `"manual"`: `watch()` returns false. */
  wake?: "auto" | "manual";
  /**
   * One job. The payload is `view[offset .. offset + length)`; use `offset`, it is
   * not 0 on shared memory. It is valid until the job is finished. Return nothing:
   * finished. Return `true`: still running, call {@link MpmcWorker.done} with
   * `ticket` later. Any other value, a Promise too (an `async` function), ends the
   * watch and throws; the job stays held as still running. After done() inside the
   * call the return value is ignored.
   *
   * A throw ends the watch; the job stays held and comes again, first, at the next
   * drain() or watch(), with what was written into the view before the throw. That
   * is no lost worker: `maxReissues` does not count it.
   */
  onJob: (view: MailboxView<T>, offset: number, length: number, ticket: number) => void | true;
}

/** The worker's end of a pull-mode queue. */
export interface MpmcWorker {
  /** True from the moment this end has main's memory (in mode `"transfer"`, its id) until it is over. */
  readonly attached: boolean;
  /** True between `watch()` and whatever ended it. */
  readonly watching: boolean;
  /**
   * The job `ticket`, for which onJob returned true, is finished. A ticket that is
   * not held here has no effect. In mode `"transfer"`, when a post() threw, what
   * main has not heard is posted by the next done(), drain() or unwatch(), or by a
   * watch() that returns true, and nothing is lost: call again.
   */
  done(ticket: number): void;
  /**
   * Take jobs on the caller's stack: up to `max` (default capacity), until there is
   * none here or no place is free. A job whose onJob threw comes first. Returns
   * the calls of onJob; 0 when called inside onJob. Throws if `max` is not an
   * integer >= 1. In mode `"transfer"` the jobs have to be asked for, so a first
   * drain() normally returns 0; an end that stops calling keeps up to `inflight`
   * jobs until drain(), unwatch(), dispose() or its death.
   */
  drain(max?: number): number;
  /**
   * Take jobs as they arrive. False, and nothing changes: after dispose() or the
   * end of the queue, with `wake: "manual"`, or without `Atomics.waitAsync` (in
   * both modes). On shared memory the thread is given back after 128 looks at the
   * ring: jobs, not time. An error of onJob ends the watch and surfaces as an
   * unhandled rejection: a Node thread ends with it, a browser worker lives on, and
   * main is not told. In mode `"transfer"` so does the error of a post(): after a job, a
   * message or watch() the end tries again by itself, four times in a row at most,
   * with no delay. A later watch() or drain() goes on with what main has not heard.
   */
  watch(): boolean;
  /**
   * Stop watching. A job whose onJob threw stays held. In mode `"transfer"` jobs that
   * have not started here go back to main.
   */
  unwatch(): void;
  /**
   * Leave the queue. Main counts it as a lost worker: the unsettled jobs this end
   * took run again elsewhere, and `maxReissues` does not count that. If this
   * throws, this end is over, but main may not have heard of it: call it again, or
   * terminate() the worker.
   */
  dispose(): void;
}

/** Type of {@link WorkerContext.mpmc}. */
export interface ContextMpmc {
  <T extends MailboxType>(layout: MpmcLayout & { type: T }, options: MpmcWorkerOptions<T>): MpmcWorker;
  (layout: MpmcLayout & { type?: undefined }, options: MpmcWorkerOptions<"i32">): MpmcWorker;
  (layout: MpmcLayout, options: MpmcWorkerOptions): MpmcWorker;
}

/**
 * Build main's end of a pull-mode queue (since 1.7.0): main
 * pushes jobs, whichever joined worker is free takes the next one. A worker's end
 * is {@link WorkerContext.mpmc}.
 *
 * A job is settled once. When a worker is lost its unsettled jobs are issued
 * again, so a job can run more than once and its result can come twice: inside
 * the window of {@link MpmcQueue.ticket} it runs at least once, unless `maxReissues`
 * or dispose() ends it first, you settle it before it has started (it can still run
 * then), no joined worker takes jobs, or the end that has it stops calling drain() or
 * ends unseen (see {@link MpmcQueue.join}). Results come back on a {@link mailbox}
 * lane of yours, one per worker, with the ticket in the record; pass it to
 * {@link MpmcQueue.settle}. Message types `lw:mq:*` are reserved.
 *
 * The ring follows Dmitry Vyukov's bounded MPMC queue:
 * https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
 */
export declare function mpmc(layout: MpmcLayout, options?: MpmcOptions): MpmcQueue;

/** Options for {@link WorkerHandle.adoptCanvas}. */
export interface AdoptCanvasOptions {
  /** Clamp devicePixelRatio when sizing the transferred bitmap. Default 2. */
  maxDpr?: number;
}

/** Main-side controller returned by {@link WorkerHandle.adoptCanvas}. */
export interface CanvasAdoption {
  /** Re-measure the canvas and forward its size to the worker. */
  resize(): void;
  /** Pause the worker's render loop until a `resume()` from either side or a new canvas, also when the tab is hidden and shown in between. */
  pause(): void;
  /** End a pause. In a hidden tab the loop runs again once the tab is shown. */
  resume(): void;
  /**
   * Disconnect the ResizeObserver and remove the resize/visibility listeners.
   * `resize()`, `pause()` and `resume()` still work after it, until the adoption
   * ends at a second `adoptCanvas()` or at `terminate()`.
   */
  dispose(): void;
}

/** Options for a worker-side render loop ({@link CanvasControl.frame}, {@link WorkerContext.onCanvas}). */
export interface CanvasFrameOptions {
  /** Target frames per second. Overrides `interval`. */
  fps?: number;
  /** Millisecond interval between frames. Default ~16.7 (60fps). */
  interval?: number;
}

/** Worker-side control handed to the {@link WorkerContext.onCanvas} callback. */
export interface CanvasControl {
  /** The transferred OffscreenCanvas. */
  readonly canvas: OffscreenCanvas;
  /** Current bitmap width in device pixels. */
  readonly width: number;
  /** Current bitmap height in device pixels. */
  readonly height: number;
  /** Current devicePixelRatio forwarded from the main thread. */
  readonly dpr: number;
  /**
   * Whether the owning tab is currently visible. A pause does not change it. False in
   * the callback when the canvas is adopted in a hidden tab, and for a control made while
   * the tab is hidden after a canvas came (before the first canvas it reads true).
   */
  readonly visible: boolean;
  /**
   * Register a resize listener, fired after `canvas.width`/`height` is applied (that clears the bitmap, also at an equal size). Returns an off function.
   * A message calls the listeners there at its start and those they add (one level); what an
   * added one adds, and a function that takes itself off and registers again, wait for the next
   * message. One that another listener takes off and registers again is called in that same walk
   * (a second time if it had run already): with listeners `[P, Q]`, where `Q` takes `P` off and
   * registers it again, two messages give P1 Q1 P1 Q2 P2. A throw ends the walk. Added inside the callback, it is dropped at the next canvas;
   * on ANOTHER control, it is dropped when the adding callback runs again, not by the adding
   * control's `dispose()`. Added inside a resize or visibility listener, or after an `await`
   * in the callback, it stays.
   */
  onResize(fn: (width: number, height: number, dpr: number) => void): () => void;
  /**
   * Register a visibility listener: true when the tab is visible and the adoption is not paused. Returns an off function.
   * The same walk and drop rules as {@link CanvasControl.onResize}.
   * While the adoption or the control is paused, the value is false at every call, though the tab
   * is visible (`ctl.visible` is the tab alone); `adoption.pause()` and `resume()` call the
   * listeners, `ctl.pause()` itself does not.
   */
  onVisibility(fn: (visible: boolean) => void): () => void;
  /**
   * Start a render loop that auto-pauses when the owning tab is hidden. Prefers
   * `requestAnimationFrame` (exposed on the worker global alongside OffscreenCanvas)
   * for vsync pacing, falling back to a timer where it's absent or when `fps`/
   * `interval` is given here or to {@link WorkerContext.onCanvas}. The callback
   * receives the delta time in ms, never negative. A new loop replaces the old one:
   * the old one's pending frame or timer is cancelled first. On a disposed control it
   * starts nothing and returns a stop function that does nothing.
   * Returns a stop function, which ends this loop only.
   */
  frame(fn: (dt: number) => void, options?: CanvasFrameOptions): () => void;
  /** Pause the render loop until a `resume()` from either side, or a new canvas. */
  pause(): void;
  /** End a pause. In a hidden tab the loop runs again once the tab is shown. */
  resume(): void;
  /** Stop the loop and remove all listeners; a later `frame()` starts nothing. A listener this control's callback added on another control stays there (use its off function). */
  dispose(): void;
}

/**
 * The control as {@link WorkerContext.onCanvas} returns it. Until the canvas
 * arrives `canvas` is `null`, `width` and `height` are 0 and `dpr` is 1; a
 * `dispose()` before that leaves them so. A {@link CanvasControl} is accepted wherever
 * this type is asked for: name this one in a helper that does not need the canvas.
 */
export interface PendingCanvasControl extends Omit<CanvasControl, "canvas"> {
  /** The transferred OffscreenCanvas, or `null` before it has arrived. */
  readonly canvas: OffscreenCanvas | null;
}

/**
 * Create a worker from a self-contained module function. The function is
 * serialized into a Blob URL -- no separate file, no bundler configuration. It
 * cannot reference anything from the enclosing scope and receives its channel
 * as the single `ctx` argument. The worker is created lazily on spawn().
 */
export declare function defineWorker(
  moduleFn: (ctx: WorkerContext) => void,
  options?: WorkerOptions
): WorkerHandle;

export default defineWorker;
