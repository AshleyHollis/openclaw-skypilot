"""Combine concurrent, exact SkyPilot lookups. Never reuse an earlier snapshot."""
from concurrent.futures import Future
import threading
import time


class ReadGroup:
    def __init__(self, read, window=0.05, *, peer_count=None):
        self.read = read
        self.window = window
        self.peer_count = peer_count
        self.lock = threading.Condition()
        self.pending = {}

    def __call__(self, key):
        with self.lock:
            leader = not self.pending
            answer = self.pending.setdefault(key, Future())
            self.lock.notify()
        if leader:
            time.sleep(self.window)
            # A request that arrived after this cutoff must see a fresh read,
            # even if the earlier request has not returned yet.
            with self.lock:
                if self.peer_count:
                    # Simultaneous SSH clients can reach the API several CPU
                    # scheduling intervals apart. Give already connected peers
                    # up to 250 ms to join, returning early once all are here.
                    target = self.peer_count()
                    self.lock.wait_for(lambda: len(self.pending) >= target, timeout=0.25)
                batch, self.pending = self.pending, {}
            try:
                results = self.read(list(batch))
                if results.keys() != batch.keys():
                    raise ValueError("incomplete read")
            except Exception as e:
                for f in batch.values():
                    f.set_exception(e)
            else:
                for k, f in batch.items():
                    f.set_result(results[k])
        return answer.result()


class StatusReader:
    def __init__(self, sdk, *, peer_count=None):
        self.sdk = sdk
        self.clusters = ReadGroup(self._clusters, peer_count=peer_count)
        self.states = ReadGroup(self._states)

    def _states(self, ids):
        rows = {k: [] for k in ids}
        for row in self.sdk.api_status(request_ids=ids):
            if row.request_id not in rows:
                raise ValueError("unexpected SkyPilot request")
            rows[row.request_id].append(row)
        return rows

    def _clusters(self, names):
        rows = {name: [] for name in names}
        for row in self.sdk.get(self.sdk.status(cluster_names=names)):
            if row["name"] not in rows:
                raise ValueError("unexpected SkyPilot cluster")
            rows[row["name"]].append(row)
        return rows
