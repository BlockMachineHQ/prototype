# CPU/fault attribution and bounded durable read-ahead — 2026-09-11

## New evidence

P1 clean-stopped b844ca7 at18:09:49UTC; verified checkpoint SHA256
`14af5852d67e705f43ff4aadd96ff8566a86cc30ec4c234eb92e87e29a1fec36`.
Linux gate passed a1d6a50 and same-store resume used finite CPU timeline settings:
16 selections after1024 successful banks, existing cache/seed settings unchanged.
Tmux `bm-p1-cpu-timeline`, PID3213835. A1 remained the fresh84ee9ba reference.

Sixteen complete schema2 captures, slots446217110–446217125,20,144 tasks, passed
all event/dependency/handler/CPU/rusage validations. Files under logs/ begin
`replay-timeline-3213835-`. Mean dispatch→last-deschedule456.991ms; handler-service
lock DAG437.602ms; CPU-only weighted lock DAG187.903ms. Across all handlers,
CPU was56.7% of recorded wall service. These are instrumented observations and
different weighted models—not a guaranteed250ms removable interval.

Most slow banks have~540–790 major faults on17–24 dependent tasks. Individual
fault-heavy transactions show30–40 major faults,20–35ms native loading,~4–6ms
thread CPU, negligible cache time and no JIT. Fourteen sampled banks' largest
faulting tasks share fee payer `Levytx9LLPzAtDJJD7q813Zsm8zg9e1pb53mGxTKpD7`,
28 requests and mostly distinct account keys; the implementation does not
special-case this key. These are public on-chain identifiers, not entity attribution.

Program-cache subtraction barely changes these paths. One bank instead has a
longer compute-heavy path with essentially no major faults. CPU probes and
rusage boundaries add overhead; fault counts plus native-load wall establish the
specific paging exposure but do not assign every residual nanosecond to disk.

## Candidate

Exact `BM_DURABLE_READAHEAD=1`, default off. Before execution, bounded memory-only
hot/W2 probes skip cached values, cached absence and hot tombstones without
account clones, LRU updates or coordinator durable I/O. Selection reserves128KiB
before scanning up to32768 borrowed key occurrences and collecting/deduplicating
at most512 keys. Busy/poisoned optional probe state is declined.

Up to four helper jobs on the existing execution pool overlap normal transaction
execution. Limits:512 optional durable lookups,16KiB per account and8MiB copied
payload per bank. Store/base/delta bounded APIs validate existing borrowed record
formats and lengths before allocating/copying payloads. Too-large differs from
absence and is skipped; no account layout is guessed.

W2 fill permits reserve maximum entry+payload bytes under the existing soft
watermark before reading; actual occupancy is transferred/refunded under the
shard lock. Helpers retain the hot read guard and W2 shard through I/O/refill,
so staging cannot race a stale refill. Existing required fills can still exceed
soft watermarks; this is not a hard process-memory or kernel-readaround limit.
Absent prefetch results follow the separately configured absence-cache policy.

No prefetched value is handed directly to a transaction. Execution still resolves
scratch, frozen/historical state and current durable data after native dependency
dispatch. Helpers never seed historical/private preimages into unversioned W2.
Optional errors/panics are counted/skipped without clearing preexisting poison.
Cancellation is between calls; scoped helpers join on all returns/unwinds before
freeze/restoration. In-flight I/O is not claimed to be latency-bounded.

## Proof and caveats

Real-SVM fixture proves a dependent cold read begins while its committed
predecessor handler is held. Control/treatment match bank hash, full accounts,
serialized status state, capitalization and native fees including instruction
failure/FeesOnly. Mutation/pin/creation/deletion/recreation, refusal, oversized/error
refunds, poison, cancellation/join and four-helper/512-read bounds are covered.
Long cached-prefix and fully cached32768-occurrence cases perform no unwanted
durable reads; refused selection does not advance its input iterator.

Independent review found a test-only post-send marker race. The marker now
publishes in the pre-send hook after commit/overlap handshake, before the
coordinator can receive completion. It passed five repeats; final full local gate
498 replay passed,7 ignored,46 store passed,1 ignored. Source review GO.

Linux ignored benchmark uses its own synced append-vec, scoped fadvise and mincore
to reject a warm start. It includes selection/helper join but uses a small uniform
fixture and100us sleeps for overlap—not scattered mainnet traffic. Linux compile/
benchmark/live benefit remain pending.

W2 shard holds can delay unrelated colliding keys, and the hot read guard can delay
root staging/cleanup. Existing in-flight required misses are not fully coalesced.
Fixed chunks and bounded lookahead can miss later critical accounts. The canary
must demonstrate lower total wall/critical fault exposure without correctness or
resource regression before promotion. No blanket more-workers claim is made.
