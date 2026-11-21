"""peer/scheduler.py  (Part 2)

Decides WHICH chunk each download thread asks for next.
One Scheduler object is shared by all download threads (one thread per peer).
Every method takes the lock, so two threads never get the same chunk.

A chunk is always in exactly one place:
    pending      still to download
    in progress  handed to a thread, waiting for the reply
    done         received, hash checked and saved
    gave up      failed MAX_RETRIES times (timeouts and bad hashes both count)

How download.py uses it (one loop per peer thread):

    sched = Scheduler(already_have=chunk_store.list_chunks())
    ...
    sched.update_peer(peer_id, have_list)        # after every HAVE reply (every 2 s)
    ...
    while not sched.is_finished():
        n = sched.next_chunk(peer_id)
        if n is None:                            # nothing for this peer right now
            time.sleep(0.2)
            continue
        data = request_chunk(peer, n)            # may time out / fail
        if data is good and hash matches:
            chunk_store.save_chunk(n, data)
            sched.mark_done(n)
        else:
            sched.give_back(n, peer_id)          # chunk goes back to the list
    # if the peer itself is dead: sched.remove_peer(peer_id)
"""

import threading

from common.settings import MAX_RETRIES, NUM_CHUNKS


class Scheduler:
    def __init__(self, already_have=(), strategy="in_order"):
        """already_have: chunk ids we hold already (resume after a restart).
        strategy: "in_order" (lowest id first) or "rarest" (rarest-first)."""
        if strategy not in ("in_order", "rarest"):
            raise ValueError("strategy must be 'in_order' or 'rarest'")
        self._strategy = strategy
        self._lock = threading.Lock()
        self._done = set(already_have)
        self._pending = [n for n in range(NUM_CHUNKS) if n not in self._done]
        self._in_progress = {}     # chunk id -> peer id working on it
        self._attempts = {}        # chunk id -> how many times it was handed out
        self._failed_peers = {}    # chunk id -> set of peers that failed it
        self._gave_up = set()
        self._peer_has = {}        # peer id -> set of chunk ids it holds (from HAVE)

    # ------------------------------------------------------------ peers
    def update_peer(self, peer_id, chunk_ids):
        """Store what this peer holds. Call after every HAVE reply."""
        with self._lock:
            self._peer_has[peer_id] = set(chunk_ids)

    def remove_peer(self, peer_id):
        """Forget a dead peer. Its in-flight chunks must be returned with
        give_back() by the thread that was waiting for them."""
        with self._lock:
            self._peer_has.pop(peer_id, None)

    # ----------------------------------------------------- internal helpers
    # (only called while the lock is held)
    def _other_peer_can_serve(self, n, peer_id):
        """Is there another peer that has chunk n and has not failed it?"""
        failed = self._failed_peers.get(n, ())
        return any(n in has and p != peer_id and p not in failed
                   for p, has in self._peer_has.items())

    def _holders(self, n):
        return sum(1 for has in self._peer_has.values() if n in has)

    # ---------------------------------------------------------- main API
    def next_chunk(self, peer_id):
        """Give this peer a chunk to request, or None if there is nothing for
        it right now (the thread should sleep a moment and ask again).

        Rules:
          - only chunks this peer holds
          - a chunk this peer already failed is skipped, so a DIFFERENT peer
            gets the retry. This peer only retries it if no other peer can
            serve it.
          - in_order: retries first, then lowest id. rarest: fewest holders.
        """
        with self._lock:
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
            self._in_progress[n] = peer_id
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
        Returns True if the chunk went back to the pending list (retries go to
        the front), False if it has used all MAX_RETRIES attempts and was
        given up, or if n was not in progress."""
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
        any pending chunk. download.py can keep refreshing HAVE lists for a
        while, then give up."""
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

    # --- already_have is skipped, unknown peer gets nothing
    s = Scheduler(already_have=[0, 1, 2])
    assert s.status() == {"done": 3, "pending": N - 3, "in_progress": 0, "gave_up": 0}
    assert s.next_chunk("ghost") is None
    s.update_peer("A", ALL)
    assert s.next_chunk("A") == 3                      # in order, skips 0-2

    # --- retry limit: exactly MAX_RETRIES attempts, then given up
    s = Scheduler(already_have=range(1, N))            # only chunk 0 left
    s.update_peer("A", [0])
    for attempt in range(1, MAX_RETRIES + 1):
        assert s.next_chunk("A") == 0                  # only peer, so it may retry
        back = s.give_back(0, "A")
        assert back is (attempt < MAX_RETRIES), (attempt, back)
    assert s.next_chunk("A") is None
    assert s.failed_chunks() == [0]
    assert s.is_finished() and not s.all_done()

    # --- a failed chunk goes to a DIFFERENT peer when one exists
    s = Scheduler(already_have=range(1, N))
    s.update_peer("A", [0]); s.update_peer("B", [0])
    assert s.next_chunk("A") == 0
    assert s.give_back(0, "A") is True
    assert s.next_chunk("A") is None                   # B can do it, so A waits
    assert s.next_chunk("B") == 0
    s.mark_done(0)
    assert s.is_finished() and s.all_done()

    # --- ...but A retries if B is gone
    s = Scheduler(already_have=range(1, N))
    s.update_peer("A", [0]); s.update_peer("B", [0])
    assert s.next_chunk("A") == 0
    s.give_back(0, "A")
    s.remove_peer("B")
    assert s.next_chunk("A") == 0

    # --- stuck detection
    s = Scheduler(already_have=range(1, N))
    assert s.is_stuck()                                # nobody holds chunk 0
    s.update_peer("B", [0])
    assert not s.is_stuck()
    s.remove_peer("B")
    assert s.is_stuck()
    s.update_peer("B", [0])
    assert s.next_chunk("B") == 0
    assert not s.is_stuck()                            # request is running

    # --- retries are handed out first
    s = Scheduler()
    s.update_peer("A", ALL); s.update_peer("B", ALL)
    a, b = s.next_chunk("A"), s.next_chunk("B")        # 0 and 1
    s.give_back(a, "A")
    assert s.next_chunk("A") == b + 1                  # A skips 0 (B can serve it)
    assert s.next_chunk("B") == a                      # the retry goes to B first

    # --- rarest first vs in order
    for strategy, expected in (("in_order", 0), ("rarest", 2)):
        s = Scheduler(already_have=range(3, N), strategy=strategy)
        s.update_peer("A", [0, 1, 2]); s.update_peer("B", [0, 1]); s.update_peer("C", [0])
        assert s.next_chunk("A") == expected, strategy

    # --- duplicate mark_done is harmless
    s = Scheduler(already_have=range(1, N))
    s.update_peer("A", [0])
    n = s.next_chunk("A"); s.mark_done(n); s.mark_done(n)
    assert s.progress() == (N, N) and s.give_back(n, "A") is False

    # --- many threads: nobody gets the same chunk twice at the same time,
    #     no chunk is attempted more than MAX_RETRIES times
    s = Scheduler()
    peers = [f"p{i}" for i in range(8)]
    for p in peers:
        s.update_peer(p, ALL)
    active, errors, guard = set(), [], threading.Lock()
    rng = random.Random(1)

    def worker(pid):
        while not s.is_finished():
            n = s.next_chunk(pid)
            if n is None:
                time.sleep(0.001)
                continue
            with guard:
                if n in active:
                    errors.append(f"chunk {n} handed out twice")
                active.add(n)
            time.sleep(0.0005)
            ok = rng.random() > 0.1                    # 10% of requests fail
            with guard:
                active.discard(n)
            s.mark_done(n) if ok else s.give_back(n, pid)

    threads = [threading.Thread(target=worker, args=(p,)) for p in peers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    st = s.status()
    assert not errors, errors
    assert st["pending"] == 0 and st["in_progress"] == 0
    assert st["done"] + st["gave_up"] == N, st
    assert max(s._attempts.values()) <= MAX_RETRIES

    print("scheduler OK")