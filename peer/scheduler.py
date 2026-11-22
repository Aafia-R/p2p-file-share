"""peer/scheduler.py  (Part 2)

Decides WHICH chunk each download worker asks for next.
One Scheduler object is shared by all download workers. Every method takes
the lock, so two workers never get the same chunk.

Two kinds of identity:
    peer id    the real source machine, e.g. "peer3"
    worker id  one thread working for that peer, e.g. "peer3#0" (two per peer)
Chunk ownership (in progress) is tracked per WORKER. What a peer holds, and
which peers failed a chunk, is tracked per real PEER, so a second worker of
the same machine is never counted as "a different source".

A chunk is always in exactly one place:
    pending      still to download
    in progress  handed to a worker, waiting for the reply
    done         received, hash checked and saved
    gave up      failed MAX_RETRIES times (timeouts and bad hashes both count)

How download.py uses it (one loop per worker):

    sched.update_peer(peer_id, have_list)        # after every HAVE reply
    n = sched.next_chunk(worker_id, peer_id)     # None = nothing for this peer now
    sched.mark_done(n)                           # saved and hash checked
    sched.give_back(n, peer_id)                  # request failed
    sched.release_worker(worker_id)              # worker exits: frees its chunk
    sched.remove_peer(peer_id)                   # peer is dead / has no workers left
"""

import threading

from common.settings import MAX_RETRIES, NUM_CHUNKS


def _valid_id(n):
    # bool is a subclass of int, so reject it explicitly
    return isinstance(n, int) and not isinstance(n, bool) and 0 <= n < NUM_CHUNKS


class Scheduler:
    def __init__(self, already_have=(), strategy="in_order"):
        """already_have: chunk ids we hold already (resume after a restart);
        invalid ids are ignored.
        strategy: "in_order" (lowest id first) or "rarest" (rarest-first)."""
        if strategy not in ("in_order", "rarest"):
            raise ValueError("strategy must be 'in_order' or 'rarest'")
        self._strategy = strategy
        self._lock = threading.Lock()
        self._done = {n for n in already_have if _valid_id(n)}
        self._pending = [n for n in range(NUM_CHUNKS) if n not in self._done]
        self._in_progress = {}     # chunk id -> WORKER id working on it
        self._worker_peer = {}     # worker id -> real peer id
        self._attempts = {}        # chunk id -> how many times it was handed out
        self._failed_peers = {}    # chunk id -> set of REAL peer ids that failed it
        self._gave_up = set()
        self._peer_has = {}        # real peer id -> set of chunk ids it holds (HAVE)

    # ------------------------------------------------------------ peers
    def update_peer(self, peer_id, chunk_ids):
        """Store what this peer holds. Call after every HAVE reply."""
        with self._lock:
            self._peer_has[peer_id] = {n for n in chunk_ids if _valid_id(n)}

    def remove_peer(self, peer_id):
        """Forget a dead peer (no more chunks are handed to it). It does NOT
        touch chunks that workers are still waiting for: each worker gives its
        chunk back or releases it itself."""
        with self._lock:
            self._peer_has.pop(peer_id, None)

    def register_worker(self, worker_id, peer_id):
        """Say which real peer a worker belongs to."""
        with self._lock:
            self._worker_peer[worker_id] = peer_id

    # ----------------------------------------------------- internal helpers
    # (only called while the lock is held)
    def _other_peer_can_serve(self, n, peer_id):
        """Is there another REAL peer that has chunk n and has not failed it?"""
        failed = self._failed_peers.get(n, ())
        return any(n in has and p != peer_id and p not in failed
                   for p, has in self._peer_has.items())

    def _holders(self, n):
        return sum(1 for has in self._peer_has.values() if n in has)

    # ---------------------------------------------------------- main API
    def next_chunk(self, worker_id, peer_id):
        """Give this worker a chunk to request from peer_id, or None if there
        is nothing for it right now (sleep a moment and ask again).

        Rules:
          - only chunks the real peer holds
          - a chunk this peer already failed is skipped, so a DIFFERENT real
            peer gets the retry. This peer only retries it if no other peer
            can serve it (a second worker of the same peer does not count).
          - in_order: retries first, then lowest id. rarest: fewest holders.
        """
        with self._lock:
            self._worker_peer.setdefault(worker_id, peer_id)
            has = self._peer_has.get(peer_id)
            if not has:
                return None
            fresh, retry = [], []
            for n in self._pending:
                if n not in has:
                    continue
                if peer_id not in self._failed_peers.get(n, ()):
                    fresh.append(n)
                elif not self._other_peer_can_serve(n, peer_id):
                    retry.append(n)
            candidates = fresh or retry
            if not candidates:
                return None
            if self._strategy == "rarest":
                n = min(candidates, key=self._holders)   # ties keep list order
            else:
                n = candidates[0]
            self._pending.remove(n)
            self._in_progress[n] = worker_id
            self._attempts[n] = self._attempts.get(n, 0) + 1
            return n

    def mark_done(self, n):
        """Chunk n was received, hash checked and saved."""
        with self._lock:
            self._in_progress.pop(n, None)
            if n in self._pending:
                self._pending.remove(n)
            self._done.add(n)

    def give_back(self, n, peer_id=None):
        """A request for chunk n failed (timeout, connection error, bad hash).
        peer_id is the REAL peer that failed it. Returns True if the chunk went
        back to the pending list (retries go to the front), False if it has
        used all MAX_RETRIES attempts and was given up, or if n was not in
        progress."""
        with self._lock:
            if n not in self._in_progress:
                return False
            del self._in_progress[n]
            if peer_id is not None:
                self._failed_peers.setdefault(n, set()).add(peer_id)
            if self._attempts.get(n, 0) >= MAX_RETRIES:
                self._gave_up.add(n)
                return False
            self._pending.insert(0, n)
            return True

    def release_worker(self, worker_id):
        """A worker is exiting (finished, cancelled, crashed or its peer was
        dropped). Free ONLY the chunks this worker owns: they go back to the
        front of the pending list and the interrupted attempt is not counted,
        because the chunk did not fail, the worker just stopped. The peer stays
        available and the other worker's chunks are untouched.
        Returns the chunk ids that were released."""
        with self._lock:
            owned = [n for n, w in self._in_progress.items() if w == worker_id]
            for n in owned:
                del self._in_progress[n]
                self._attempts[n] = max(0, self._attempts.get(n, 1) - 1)
                if n not in self._pending and n not in self._done:
                    self._pending.insert(0, n)
            self._worker_peer.pop(worker_id, None)
            return owned

    # ------------------------------------------------------------ status
    def is_finished(self):
        """Nothing left to do: every chunk is done or given up.
        Check all_done() to see which."""
        with self._lock:
            return not self._pending and not self._in_progress

    def all_done(self):
        """True if every chunk was downloaded successfully."""
        with self._lock:
            return len(self._done) == NUM_CHUNKS

    def is_stuck(self):
        """Chunks are pending, no request is running, and no known peer holds
        any pending chunk. download.py waits a while (HAVE lists refresh and
        new peers may appear), then gives up."""
        with self._lock:
            if not self._pending or self._in_progress:
                return False
            return not any(n in has for n in self._pending
                           for has in self._peer_has.values())

    def failed_chunks(self):
        """Chunks that used up all MAX_RETRIES attempts."""
        with self._lock:
            return sorted(self._gave_up)

    def progress(self):
        """(chunks done, total chunks)"""
        with self._lock:
            return len(self._done), NUM_CHUNKS

    def status(self):
        """Counts for logging."""
        with self._lock:
            return {"done": len(self._done), "pending": len(self._pending),
                    "in_progress": len(self._in_progress),
                    "gave_up": len(self._gave_up)}


# ---------------------------------------------------------------- self-test
# Run from the repo root:  python -m peer.scheduler
if __name__ == "__main__":
    import random
    import time

    N = NUM_CHUNKS
    ALL = range(N)

    def one_left(*peers):
        """Scheduler where only chunk 0 is left, held by the given peers."""
        s = Scheduler(already_have=range(1, N))
        for p in peers:
            s.update_peer(p, [0])
        return s

    # --- already_have: valid ids skipped, invalid ids ignored (bool, float, str...)
    s = Scheduler(already_have=[0, 1, 2])
    assert s.status() == {"done": 3, "pending": N - 3, "in_progress": 0, "gave_up": 0}
    s = Scheduler(already_have=[0, True, False, -1, N, N + 5, "3", 1.0, None])
    assert s.progress() == (1, N), s.progress()          # only the real chunk 0
    assert s.status()["pending"] == N - 1

    # --- unknown peer gets nothing; in order, skipping chunks we have
    s = Scheduler(already_have=[0, 1, 2])
    assert s.next_chunk("ghost#0", "ghost") is None
    s.update_peer("A", ALL)
    assert s.next_chunk("A#0", "A") == 3

    # --- 1. worker-specific release: the chunk becomes available again
    s = one_left("A")
    assert s.next_chunk("A#0", "A") == 0
    assert s.next_chunk("A#1", "A") is None              # nobody else gets it meanwhile
    assert s.release_worker("A#0") == [0]
    assert s.status() == {"done": N - 1, "pending": 1, "in_progress": 0, "gave_up": 0}
    assert s.next_chunk("A#1", "A") == 0

    # --- 2. the other worker is unaffected by a release
    s = Scheduler(already_have=range(2, N))              # chunks 0 and 1 left
    s.update_peer("A", [0, 1])
    c0 = s.next_chunk("A#0", "A"); c1 = s.next_chunk("A#1", "A")
    assert (c0, c1) == (0, 1)
    assert s.release_worker("A#0") == [0]
    assert s.status()["in_progress"] == 1 and s.status()["pending"] == 1
    assert s.next_chunk("A#1", "A") == 0                 # chunk 0 is free again...
    s.mark_done(1)                                       # ...and A#1's own chunk 1 still works
    assert s.progress()[0] == N - 1
    assert s.release_worker("A#9") == []                 # unknown worker: harmless
    assert s.release_worker("A#0") == []                 # releasing twice: harmless
    assert s.status()["in_progress"] == 1

    # --- the peer stays available after one of its workers is released
    s = one_left("A")
    s.next_chunk("A#0", "A"); s.release_worker("A#0")
    assert s.next_chunk("A#1", "A") == 0

    # --- 3. a second worker of the SAME peer is not an alternative source
    s = one_left("A")
    assert s.next_chunk("A#0", "A") == 0
    assert s.give_back(0, "A") is True
    assert s.next_chunk("A#1", "A") == 0                 # no other real peer -> A retries

    # --- 4. a different REAL peer gets priority for a retry
    s = one_left("A", "B")
    assert s.next_chunk("A#0", "A") == 0
    assert s.give_back(0, "A") is True
    assert s.next_chunk("A#0", "A") is None
    assert s.next_chunk("A#1", "A") is None              # A#1 is the same machine
    assert s.next_chunk("B#0", "B") == 0
    s.mark_done(0)
    assert s.is_finished() and s.all_done()

    # --- ...but A retries if B is gone
    s = one_left("A", "B")
    assert s.next_chunk("A#0", "A") == 0
    s.give_back(0, "A")
    s.remove_peer("B")
    assert s.next_chunk("A#1", "A") == 0

    # --- 5. releasing an interrupted chunk does not use up a retry attempt
    s = one_left("A")
    for _ in range(10):                                  # interrupted 10 times
        assert s.next_chunk("A#0", "A") == 0
        assert s.release_worker("A#0") == [0]
    for attempt in range(1, MAX_RETRIES + 1):            # still MAX_RETRIES real failures left
        assert s.next_chunk("A#0", "A") == 0, attempt
        assert s.give_back(0, "A") is (attempt < MAX_RETRIES), attempt

    # --- 6. retry limit: exactly MAX_RETRIES failed attempts, then given up
    assert s.next_chunk("A#0", "A") is None
    assert s.failed_chunks() == [0]
    assert s.is_finished() and not s.all_done()

    # --- stuck detection
    s = Scheduler(already_have=range(1, N))
    assert s.is_stuck()                                  # nobody holds chunk 0
    s.update_peer("B", [0])
    assert not s.is_stuck()
    s.remove_peer("B")
    assert s.is_stuck()
    s.update_peer("B", [0])
    assert s.next_chunk("B#0", "B") == 0
    assert not s.is_stuck()                              # request is running

    # --- retries are handed out first
    s = Scheduler()
    s.update_peer("A", ALL); s.update_peer("B", ALL)
    a, b = s.next_chunk("A#0", "A"), s.next_chunk("B#0", "B")   # 0 and 1
    s.give_back(a, "A")
    assert s.next_chunk("A#0", "A") == b + 1             # A skips 0 (B can serve it)
    assert s.next_chunk("B#1", "B") == a                 # the retry goes to B first

    # --- rarest first vs in order
    for strategy, expected in (("in_order", 0), ("rarest", 2)):
        s = Scheduler(already_have=range(3, N), strategy=strategy)
        s.update_peer("A", [0, 1, 2]); s.update_peer("B", [0, 1]); s.update_peer("C", [0])
        assert s.next_chunk("A#0", "A") == expected, strategy

    # --- duplicate mark_done is harmless
    s = one_left("A")
    n = s.next_chunk("A#0", "A"); s.mark_done(n); s.mark_done(n)
    assert s.progress() == (N, N) and s.give_back(n, "A") is False

    # --- many workers (8 peers x 2): nobody gets the same chunk twice at the
    #     same time, no chunk is attempted more than MAX_RETRIES times, and
    #     workers that quit half way never lose a chunk
    s = Scheduler()
    peers = [f"p{i}" for i in range(8)]
    for p in peers:
        s.update_peer(p, ALL)
    active, errors, guard = set(), [], threading.Lock()
    rng = random.Random(1)

    def worker(pid, slot):
        wid = f"{pid}#{slot}"
        quit_after = rng.choice([None, None, 5])         # some workers quit early
        handled = 0
        try:
            while not s.is_finished():
                if quit_after is not None and handled >= quit_after:
                    break
                n = s.next_chunk(wid, pid)
                if n is None:
                    time.sleep(0.001)
                    continue
                with guard:
                    if n in active:
                        errors.append(f"chunk {n} handed out twice")
                    active.add(n)
                time.sleep(0.0005)
                ok = rng.random() > 0.1                  # 10% of requests fail
                with guard:
                    active.discard(n)
                s.mark_done(n) if ok else s.give_back(n, pid)
                handled += 1
        finally:
            s.release_worker(wid)

    # at least one worker of p0 never quits, so the download can finish
    threads = [threading.Thread(target=worker, args=(p, k)) for p in peers for k in (0, 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # workers that quit early may leave work; finish it with one steady worker
    def steady():
        while not s.is_finished():
            n = s.next_chunk("steady#0", "p0")
            if n is None:
                time.sleep(0.001)
            else:
                s.mark_done(n)

    steady = threading.Thread(target=steady)
    steady.start()
    steady.join()
    st = s.status()
    assert not errors, errors
    assert st["pending"] == 0 and st["in_progress"] == 0
    assert st["done"] + st["gave_up"] == N, st
    assert max(s._attempts.values()) <= MAX_RETRIES

    print("scheduler OK")