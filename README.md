# Concurrent Fetch-On-Miss Cache

A multithreaded cache in C that fetches missing objects from a slow backing
store without making cache hits wait, merges duplicate misses for the same key
into a single fetch, caps how many fetches run at once, and shuts down cleanly
with no hung threads or leaked memory.

CSC 139 (Operating Systems), Sacramento State, Fall 2026, Project 3.

## What I built and what was provided

**Provided by the instructor** (published here with the instructor's permission):

- `pool.c`, `index.c`: the memory-pool allocator (first-fit/best-fit, splitting,
  coalescing), hash index, and FIFO/clock policy list
- `backing.c`: the simulated backing store, which also detects throttle and
  stampede violations at runtime
- `trace.c`, `main.c`, `cachelab.h`: trace parser, command line, worker dispatcher, and types
- `Makefile`, `tests/check_p3.py`, `test_tr/*.trace`: build, property-based test oracle, and traces
- The first section of `cache.c`: `output_event`, `evict_fifo_select`,
  `evict_clock_select`, `evict_one`, and `allocate_and_insert`

**Written by me:** everything in `cache.c` from the
*Synchronization and in-flight state* section down (about 450 lines, including
the design notes). That covers `struct cache_sync`, the in-flight record and its
helpers, ticket-ordered entry (`wait_for_turn`), `cache_init`, `cache_shutdown`,
`cache_destroy`, `handle_get`, and `handle_put`.

## Build and run

Requirements: Linux, `gcc`, `make`, Python 3, and Valgrind for the dynamic-analysis targets.

```
make
./cachelab 1024 test_tr/stampede.trace 4 -a first -e clock -f 2 --barrier-start
```

Usage:

```
./cachelab <pool_size> <trace_file> <num_clients> -a first|best -e fifo|clock
           [-f max_fetches] [--latency-ms N] [--jitter] [--sync-fetches N] [--barrier-start]
```

Example output: four clients ask for the missing key `A` at once. Only one fetch
runs, and the other three wait for it and then report `COALESCED_HIT`:

```
MISS req=0 client=1 key=A
FETCH_START req=0 client=1 key=A active=1/2
COALESCED_WAIT req=1 client=2 key=A
COALESCED_WAIT req=2 client=0 key=A
COALESCED_WAIT req=3 client=3 key=A
FETCH_DONE req=0 client=1 key=A size=200
ALLOC req=0 client=1 key=A addr=24 size=200
COALESCED_HIT req=3 client=3 key=A
MISS req=4 client=3 key=B
FETCH_START req=4 client=3 key=B active=1/2
HIT req=5 client=1 key=A
COALESCED_HIT req=2 client=0 key=A
COALESCED_HIT req=1 client=2 key=A
FETCH_DONE req=4 client=3 key=B size=100
ALLOC req=4 client=3 key=B addr=248 size=100
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

## Tests

```
make test            # functional, stampede, throttle, parallel-hit, failure, and shutdown checks
make test-stress     # repeated high-contention runs across thread counts and fetch limits
make test-helgrind   # Valgrind Helgrind: data races and lock order
make test-valgrind   # Valgrind Memcheck: leaks and use-after-free
```

Results on Ubuntu 24.04 (gcc 13.3, Valgrind 3.22), building with `-Wall -Wextra -Werror`:

| Target | Result |
| --- | --- |
| `make test` | All P3 cache concurrency checks passed (standard mode) |
| `make test-stress` | All P3 cache concurrency checks passed (stress mode) |
| `make test-helgrind` | `ERROR SUMMARY: 0 errors` on both traces |
| `make test-valgrind` | `All heap blocks were freed -- no leaks are possible`, 0 errors, on both traces |

## Design in brief

The full reasoning is in the design notes at the top of my section of `cache.c`.

- **One mutex, never held during I/O.** `sync->lock` protects all shared state.
  `backing_fetch()` always runs with the lock released, so hits never wait behind a slow fetch.
- **Single flight.** The first thread to miss on a key links an in-flight record
  before it unlocks. Later requests for that key find the record and sleep on its
  condition variable instead of fetching again.
- **Throttle with a counter and condition variable, not a semaphore.** Waiting for a
  fetch slot with `pthread_cond_wait` releases the lock while asleep. `sem_wait`
  would sleep while holding it, which deadlocks once every slot is taken.
- **Reference-counted records.** The fetcher and every waiter hold a reference.
  Whichever thread drops the count to zero frees the record, so nothing reads it after it is freed.
- **Ticket-ordered entry.** `GET` and `PUT` requests enter the cache in trace order
  (see below). `SHUTDOWN` does not take a ticket.
- **Shutdown as a liveness protocol.** Every wait loop also checks `shutdown`. Any
  thread that sees it gives back its slot and reference, emits `ABORT`, and leaves the cache unchanged.

## Why entry is ticket-ordered

A pthread mutex is not fair. A worker that unlocks and immediately takes its next
request can grab the lock again before a sleeping thread wakes up, so a `GET`
that needs a slow fetch can be passed by every later hit. To show the effect, I
disabled only `wait_for_turn` and reran the `parallel_hits` check from the test
suite:

| Version | `parallel_hits` check failed |
| --- | --- |
| Ticket ordering disabled | 14 of 400 runs |
| `cache.c` as submitted | 0 of 400 runs |

In a failing run, one client serves all six hits before the slow `GET` even starts its fetch:

```
PUT req=0 client=2 key=fast_obj size=100
ALLOC req=0 client=2 key=fast_obj addr=24 size=100
HIT req=2 client=2 key=fast_obj
HIT req=3 client=2 key=fast_obj
HIT req=4 client=2 key=fast_obj
HIT req=5 client=2 key=fast_obj
HIT req=6 client=2 key=fast_obj
HIT req=7 client=2 key=fast_obj
MISS req=1 client=1 key=slow_obj
FETCH_START req=1 client=1 key=slow_obj active=1/2
```

With the ticket, request 1 always enters before requests 2 to 7, so hits land
while the slow fetch is in progress. Only this first short step is ordered: a
request that then waits for a fetch slot or an in-flight key releases the lock,
so later requests keep moving.

`SHUTDOWN` is the exception: it doesn't take a ticket. The worker that claims it
calls `cache_shutdown()` directly, so shutdown can take effect before earlier
requests have entered. Those requests then see `shutdown` in `wait_for_turn` and
`ABORT` instead of waiting for a turn that will never come.

## Files

| Path | What it is |
| --- | --- |
| `cache.c` | Concurrency design and request handlers (my code below the provided helpers) |
| `cachelab.h` | Shared types (provided) |
| `pool.c`, `index.c` | Allocator, hash index, policy list (provided) |
| `backing.c` | Simulated backing store with violation detectors (provided) |
| `main.c`, `trace.c` | Worker dispatcher, command line, trace parser (provided) |
| `tests/check_p3.py` | Property-based test oracle (provided) |
| `test_tr/` | Test traces (provided) |
