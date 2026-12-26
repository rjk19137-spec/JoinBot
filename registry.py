"""Read legacy CSV IDs once. Append unique numeric IDs without rewriting old records."""

import re
import threading
from array import array
from bisect import bisect_left
from functools import lru_cache

from pymongo.errors import DuplicateKeyError


def legacy_ids(rows):
    for row in rows:
        for value in (row["_id"], row.get("id")):
            if not isinstance(value, (str, int)):
                continue
            for match in re.finditer(r"(?:^|,)\s*([0-9]{1,19})\s*(?=,|$)", str(value)):
                uid = int(match[1])
                if 0 < uid < 2**63:
                    yield uid


class Registry:
    def __init__(self, users):
        self.users = users
        self.lock = threading.RLock()
        users.create_index([("registered", 1), ("_id", 1)])
        rows = users.find({"registered": {"$ne": True}}, {"id": 1})
        self.legacy = array("Q", sorted(set(legacy_ids(rows))))

    def known(self, uid):
        pos = bisect_left(self.legacy, uid)
        return pos < len(self.legacy) and self.legacy[pos] == uid

    @lru_cache(maxsize=4096)
    def register(self, uid):
        if not self.known(uid):
            try:
                with self.lock:
                    self.users.update_one({"_id": uid}, {"$setOnInsert": {"registered": True}}, upsert=True)
            except DuplicateKeyError:
                if not self.users.find_one({"_id": uid}, {"_id": 1}):
                    raise
        return True

    def count(self):
        return len(self.legacy) + self.users.count_documents({"registered": True})

    def ids(self):
        # The poller is the only writer. Freeze additions while creating the snapshot.
        with self.lock:
            yield from self.legacy
            for row in self.users.find({"registered": True}, {"_id": 1}).sort("_id", 1).batch_size(1024):
                yield row["_id"]
