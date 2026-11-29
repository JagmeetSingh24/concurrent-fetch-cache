#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Synchronization and in-flight state ---------- */

/* Design
 *
 * Lock. One mutex, sync->lock, protects all shared state: the pool, hash
 * index, policy list, clock hand, reference bits, statistics, the in-flight
 * list, active_fetches, and shutdown. Everything done while holding it is a
 * short in-memory update. The one slow step, backing_fetch(), always runs
 * with the lock released, so a hit never waits behind I/O.
 *
 * Entry order. Requests enter the cache in trace order. The dispatcher
 * numbers requests 0, 1, 2, ... as it hands them out, so req->sequence
 * works as a ticket (the ticket lock from lecture): a request waits on
 * turn_cv until every earlier request has entered. A pthread mutex is not
 * fair. A worker that unlocks and immediately takes its next request can
 * grab the lock again before a sleeping waiter wakes up, so a GET that has
 * to start a slow fetch could be passed by every later hit. Only this
 * first short step is ordered: a request that then waits for a slot or an
 * in-flight key releases the lock, so later requests keep moving.
 *
 * In-flight records. Before a fetcher unlocks, it links a record for its
 * key into sync->inflight_head. A later GET for that key finds the record
 * and sleeps on its done_cv instead of fetching again (single flight). The
 * record is linked BEFORE the fetcher waits for a slot, so a second GET for
 * the key coalesces even while the first is still queued for a slot.
 *
 * Throttle. A counter (active_fetches) plus throttle_cv, not a semaphore.
 * The fetcher waits for a slot while it holds sync->lock, and
 * pthread_cond_wait releases that lock while it sleeps. sem_wait would
 * sleep holding the lock: a hold-and-wait deadlock, because the fetchers
 * that own the slots need the lock to give them back. The CV loop can also
 * test shutdown in the same predicate.
 *
 * signal vs. broadcast. A finished fetch frees exactly one slot, and any
 * one waiter can use it: signal throttle_cv. A finished fetch lets every
 * thread waiting on that key proceed: broadcast its done_cv. Shutdown must
 * wake everyone: broadcast all of them.
 *
 * Lifetime. A waiter cannot return from pthread_cond_wait until the
 * fetcher unlocks, so the fetcher must not free the record when it
 * broadcasts. ref_count counts the fetcher plus every waiter; whichever
 * thread drops it to 0 destroys done_cv and frees the record.
 *
 * Shutdown. Every wait loop tests !shutdown. A thread that sees shutdown on
 * entry, after waking, or after backing_fetch() returns gives back its slot
 * and reference, emits ABORT, and leaves the cache unchanged.
 */

/* Outcome of one fetch, published to the threads waiting on it. */
typedef enum {
    STATUS_ACTIVE,                  /* fetch still in progress */
    STATUS_OK,                      /* fetched and inserted into the cache */
    STATUS_FAIL,                    /* backing_fetch() returned an error */
    STATUS_REJECT,                  /* fetched object can never fit */
    STATUS_ABORT                    /* shutdown before the fetch finished */
} fetch_status_t;

/* One record per key being fetched. While a key has a linked record, the
 * key is not in the hash index. */
typedef struct inflight {
    char key[KEY_BUF];
    fetch_status_t status;
    size_t ref_count;               /* fetcher + every thread waiting on it */
    pthread_cond_t done_cv;         /* broadcast when status leaves ACTIVE */
    struct inflight *next;
} inflight_t;

struct cache_sync {
    pthread_mutex_t lock;           /* protects all cache and sync state */
    pthread_cond_t turn_cv;         /* waits for req->sequence == next_seq */
    size_t next_seq;                /* next request allowed to enter */
    pthread_cond_t throttle_cv;     /* waits for active_fetches < max_fetches */
    size_t active_fetches;          /* threads inside backing_fetch() */
    int shutdown;                   /* set once by cache_shutdown */
    inflight_t *inflight_head;      /* keys currently being fetched */
};

/* ---------- Helpers (caller holds sync->lock) ---------- */

/* Ticket wait: enter only after every earlier request has entered.
 * Broadcast, because each waiter holds a different ticket and only the
 * one whose turn it is can proceed. */
static void wait_for_turn(cache_sync_t *sync, request_t *req) {
    while (req->sequence != sync->next_seq && !sync->shutdown)
        pthread_cond_wait(&sync->turn_cv, &sync->lock);

    if (!sync->shutdown) {
        sync->next_seq++;
        pthread_cond_broadcast(&sync->turn_cv);
    }
}

static inflight_t *inflight_find(cache_sync_t *sync, const char *key) {
    for (inflight_t *rec = sync->inflight_head; rec != NULL; rec = rec->next) {
        if (strcmp(rec->key, key) == 0)
            return rec;
    }
    return NULL;
}

/* New record owned by the calling fetcher (ref_count = 1), linked so later
 * arrivals for the same key find it. Returns NULL if malloc fails. */
static inflight_t *inflight_create(cache_sync_t *sync, const char *key) {
    inflight_t *rec = malloc(sizeof(*rec));
    if (rec == NULL)
        return NULL;

    strncpy(rec->key, key, KEY_MAX);
    rec->key[KEY_MAX] = '\0';
    rec->status = STATUS_ACTIVE;
    rec->ref_count = 1;
    pthread_cond_init(&rec->done_cv, NULL);

    rec->next = sync->inflight_head;
    sync->inflight_head = rec;
    return rec;
}

/* Unlinking stops NEW threads from joining a finished fetch. Threads that
 * already hold a reference can still read rec->status. */
static void unlink_from_list(cache_sync_t *sync, inflight_t *rec) {
    inflight_t **pp = &sync->inflight_head;
    while (*pp != NULL) {
        if (*pp == rec) {
            *pp = rec->next;
            rec->next = NULL;
            return;
        }
        pp = &(*pp)->next;
    }
}

/* Drop one reference. Only the thread that takes ref_count to 0 frees the
 * record, so no thread can touch it after it is freed. */
static void release_record(inflight_t *rec) {
    if (--rec->ref_count == 0) {
        pthread_cond_destroy(&rec->done_cv);
        free(rec);
    }
}

static void emit_abort(request_t *req, event_context_t *ev) {
    output_event(ev, "ABORT req=%zu client=%d key=%s",
                 ev->req_seq, ev->client_id, req->key);
}

/* ---------- Cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    memset(cache, 0, sizeof(*cache));

    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0)
        return -1;

    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(cache_entry_t *));
    cache->sync = malloc(sizeof(cache_sync_t));
    if (cache->hash_buckets == NULL || cache->sync == NULL) {
        free(cache->hash_buckets);
        free(cache->sync);
        cache->hash_buckets = NULL;
        cache->sync = NULL;
        pool_destroy(&cache->pool);
        return -1;
    }

    cache->bucket_count = BUCKET_COUNT;
    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = (max_fetches > 0) ? max_fetches : 1;

    cache_sync_t *sync = cache->sync;
    pthread_mutex_init(&sync->lock, NULL);
    pthread_cond_init(&sync->turn_cv, NULL);
    pthread_cond_init(&sync->throttle_cv, NULL);
    sync->next_seq = 0;
    sync->active_fetches = 0;
    sync->shutdown = 0;
    sync->inflight_head = NULL;
    return 0;
}

/* Every wait loop tests !shutdown, so waking every waiter is enough: each
 * one rechecks, sees shutdown, cleans up, and emits ABORT. Records that are
 * no longer linked need no wakeup; their fetch already finished and was
 * broadcast. */
void cache_shutdown(cache_t *cache, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    sync->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);

    pthread_cond_broadcast(&sync->turn_cv);
    pthread_cond_broadcast(&sync->throttle_cv);
    for (inflight_t *rec = sync->inflight_head; rec != NULL; rec = rec->next)
        pthread_cond_broadcast(&rec->done_cv);

    pthread_mutex_unlock(&sync->lock);
}

/* Called after every worker has been joined, so no thread still holds a
 * reference to a record. Any record left on the list is freed here. */
void cache_destroy(cache_t *cache) {
    cache_sync_t *sync = cache->sync;

    if (sync != NULL) {
        inflight_t *rec = sync->inflight_head;
        while (rec != NULL) {
            inflight_t *next = rec->next;
            pthread_cond_destroy(&rec->done_cv);
            free(rec);
            rec = next;
        }
        pthread_cond_destroy(&sync->throttle_cv);
        pthread_cond_destroy(&sync->turn_cv);
        pthread_mutex_destroy(&sync->lock);
        free(sync);
        cache->sync = NULL;
    }

    pool_destroy(&cache->pool);
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
}

/* ---------- GET request handler ---------- */

/* Three paths, chosen under sync->lock:
 *
 *   key cached         HIT
 *   key in flight      COALESCED_WAIT, sleep on that key's record, then
 *                      COALESCED_HIT, COALESCED_FAIL, or ABORT
 *   neither            this thread is the fetcher
 *
 * The fetcher splits its work around backing_fetch():
 *
 *   Phase 1 (locked)              gap (unlocked)     Phase 2 (locked)
 *   MISS, link record, wait  -->  backing_fetch() -->  release slot, unlink,
 *   for a slot, FETCH_START                          resolve outcome, wake
 */
void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    wait_for_turn(sync, req);

    if (sync->shutdown) {
        emit_abort(req, ev);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Path 1: immediate hit. No fetcher holds the lock during I/O, so this
     * never waits for a fetch of another key. */
    cache_entry_t *entry = index_find(cache, req->key);
    if (entry != NULL) {
        entry->reference_bit = 1;
        cache->hits++;
        output_event(ev, "HIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Path 2: another thread is already fetching this key. Join its record
     * instead of starting a second fetch. */
    inflight_t *rec = inflight_find(sync, req->key);
    if (rec != NULL) {
        rec->ref_count++;                       /* keeps rec alive while asleep */
        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);

        while (rec->status == STATUS_ACTIVE && !sync->shutdown)
            pthread_cond_wait(&rec->done_cv, &sync->lock);

        if (sync->shutdown) {
            emit_abort(req, ev);
        } else if (rec->status == STATUS_OK) {
            cache->coalesced_hits++;
            entry = index_find(cache, req->key);    /* may be evicted already */
            if (entry != NULL)
                entry->reference_bit = 1;
            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else {
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        }

        release_record(rec);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Path 3: first miss, so this thread is the fetcher.
     *
     * Step 1: count the miss and link the in-flight record before waiting or
     * unlocking, so every later GET or PUT for this key sees the fetch. */
    cache->misses++;
    output_event(ev, "MISS req=%zu client=%d key=%s",
                 ev->req_seq, ev->client_id, req->key);

    rec = inflight_create(sync, req->key);
    if (rec == NULL) {
        emit_abort(req, ev);                    /* out of memory */
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Step 2: wait for a fetch slot. pthread_cond_wait releases sync->lock
     * while asleep (no hold-and-wait), and the loop rechecks the predicate
     * after every wakeup (Mesa semantics). */
    while (sync->active_fetches >= cache->max_fetches && !sync->shutdown)
        pthread_cond_wait(&sync->throttle_cv, &sync->lock);

    if (sync->shutdown) {
        /* Never start the fetch. Publish ABORT so this key's waiters
         * stop waiting too. */
        unlink_from_list(sync, rec);
        rec->status = STATUS_ABORT;
        pthread_cond_broadcast(&rec->done_cv);
        emit_abort(req, ev);
        release_record(rec);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Step 3: claim the slot. */
    sync->active_fetches++;
    cache->fetches++;
    if (sync->active_fetches > cache->peak_fetches)
        cache->peak_fetches = sync->active_fetches;
    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                 ev->req_seq, ev->client_id, req->key,
                 sync->active_fetches, cache->max_fetches);

    /* Step 4: slow I/O with the lock released, so hits and other fetches
     * keep running. fetched_size and rc are private to this thread. */
    pthread_mutex_unlock(&sync->lock);

    size_t fetched_size = 0;
    int rc = backing_fetch(req->key, &fetched_size);

    pthread_mutex_lock(&sync->lock);

    /* Step 5: give the slot back and wake ONE thread waiting for a slot.
     * Unlink the record so no new thread joins this finished fetch. */
    sync->active_fetches--;
    pthread_cond_signal(&sync->throttle_cv);
    unlink_from_list(sync, rec);

    /* Step 6: re-verify before acting. Shutdown may have started while the
     * lock was released, and after shutdown the cache must not change. */
    if (sync->shutdown) {
        rec->status = STATUS_ABORT;
        emit_abort(req, ev);
    } else if (rc != 0) {
        cache->fetch_fails++;
        rec->status = STATUS_FAIL;
        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);

        if (fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE) {
            cache->rejects++;
            rec->status = STATUS_REJECT;
            output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                         ev->req_seq, ev->client_id, req->key, fetched_size);
        } else if (allocate_and_insert(cache, req, fetched_size, ev) == 0) {
            rec->status = STATUS_OK;
        } else {
            /* Not reachable: once every entry is evicted, the pool is one
             * free block of pool.size - HEADER_SIZE bytes. */
            rec->status = STATUS_REJECT;
        }
    }

    /* Step 7: wake EVERY thread waiting on this key, then drop the fetcher's
     * reference. The last thread out frees the record. */
    pthread_cond_broadcast(&rec->done_cv);
    release_record(rec);
    pthread_mutex_unlock(&sync->lock);
}

/* ---------- PUT request handler ---------- */

/* A PUT for a key that is being fetched waits for that fetch first, so the
 * older fetch cannot insert after this newer PUT and leave two entries for
 * one key. After that, Project 2's PUT rules run under sync->lock. */
void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    wait_for_turn(sync, req);

    /* Step 1: wait out any fetch of this key. The outer loop looks again
     * after every wakeup: if that fetch failed, a new GET may have started
     * another fetch of the same key before this thread got the lock back. */
    inflight_t *rec;
    while (!sync->shutdown && (rec = inflight_find(sync, req->key)) != NULL) {
        rec->ref_count++;
        while (rec->status == STATUS_ACTIVE && !sync->shutdown)
            pthread_cond_wait(&rec->done_cv, &sync->lock);
        release_record(rec);
    }

    if (sync->shutdown) {
        emit_abort(req, ev);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);

    /* Step 2: reject before touching an existing entry, so a rejected update
     * leaves the old object in the cache. */
    if (req->size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, req->size);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* Step 3: an existing key is an UPDATE, not an eviction. Remove the old
     * entry and free its block before allocating the new one. */
    cache_entry_t *old = index_find(cache, req->key);
    if (old != NULL) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     old->requested_size, req->size);

        index_remove(cache, old);
        policy_remove(cache, old);
        cache->occupancy -= old->requested_size;
        pool_free(&cache->pool, old->payload, ev);
    }

    /* Step 4: allocate, evicting until the object fits, and insert. */
    allocate_and_insert(cache, req, req->size, ev);
    pthread_mutex_unlock(&sync->lock);
}
