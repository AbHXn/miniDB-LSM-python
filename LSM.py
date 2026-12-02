"""A minimal LSM tree key-value store."""
import bisect
import hashlib
import json
import os

TOMBSTONE = None  # JSON null marks a deleted key

class BloomFilter:
    def __init__(self, nbits=8192, nhashes=3, bits=None):
        self.nbits = nbits 
        self.nhashes = nhashes
        self.bits = bits if bits is not None else bytearray(nbits // 8)

    def _positions(self, key):
        h = hashlib.sha256(key.encode()).digest()
        for i in range(self.nhashes):
            yield int.from_bytes(h[i * 4:(i + 1) * 4], "big") % self.nbits

    def add(self, key):
        for p in self._positions(key):
            self.bits[p // 8] |= 1 << (p % 8)

    def might_contain(self, key):
        return all(self.bits[p // 8] & (1 << (p % 8)) for p in self._positions(key))

class SSTable:
    INDEX_EVERY = 16

    def __init__(self, path):
        self.path = path
        self.index_keys = []
        self.index_offsets = []
        self.bloom = BloomFilter()
        self._load_metadata()

    @classmethod
    def write(cls, path, items):
        tmp = path + ".tmp"
        index_keys = []
        index_offsets = []
        bloom = BloomFilter()
        with open(tmp, "wb") as f:
            n = 0
            for k, v in items:
                bloom.add(k)
                if n % cls.INDEX_EVERY == 0:
                    index_keys.append(k)
                    index_offsets.append(f.tell())
                f.write((json.dumps([k, v]) + "\n").encode())
                n += 1
            f.flush()
            os.fsync(f.fileno())
        ifile = os.path.splitext(path)[0] + ".index"
        jd = {
            "index_keys": index_keys,
            "index_offsets": index_offsets,
            "bloom_bits": list(bloom.bits),
            "nbits": bloom.nbits,
            "nhashes": bloom.nhashes
        }
        os.replace(tmp, path)
        with open(ifile, "wb") as f:
            f.write(json.dumps(jd).encode())
            f.flush()
            os.fsync(f.fileno())
        return cls(path)

    def _load_metadata(self):
        ifile = os.path.splitext(self.path)[0] + ".index"
        with open(ifile, "rb") as f:
            jd = json.loads(f.read())
            self.index_keys = jd['index_keys']
            self.index_offsets = jd['index_offsets']
            self.bloom = BloomFilter(
                nbits=jd["nbits"],
                nhashes=jd["nhashes"],
                bits=bytearray(jd["bloom_bits"])
            )

    def get(self, key):
        if not self.index_keys or not self.bloom.might_contain(key):
            return False, None
        i = bisect.bisect_right(self.index_keys, key) - 1
        if i < 0:
            return False, None
        with open(self.path, "rb") as f:
            f.seek(self.index_offsets[i])
            for _ in range(self.INDEX_EVERY):
                line = f.readline()
                if not line:
                    break
                k, v = json.loads(line)
                if k == key:
                    return True, v
                if k > key:
                    break
        return False, None

    def items(self):
        with open(self.path, "rb") as f:
            for line in f:
                k, v = json.loads(line)
                yield k, v

class LSMTree:
    def __init__(self, directory, memtable_limit=1000, compact_at=4):
        self.dir = directory
        os.makedirs(directory, exist_ok=True)

        self.memtable_limit = memtable_limit
        self.memtable = {}
        self.sstables = []  # oldest -> newest
        
        self.compact_at = compact_at
        self.seq = 0
        self._load_sstables()
        self._wal_path = os.path.join(directory, "wal.log")
        self._replay_wal()
        self._wal = open(self._wal_path, "ab")

    def _load_sstables(self):
        names = sorted(n for n in os.listdir(self.dir) if n.endswith(".sst"))
        for n in names:
            self.sstables.append(SSTable(os.path.join(self.dir, n)))
            self.seq = max(self.seq, int(n.split(".")[0]) + 1)

    def _replay_wal(self):
        if not os.path.exists(self._wal_path):
            return
        with open(self._wal_path, "rb+") as f:
            valid_end = 0
            while True:
                line = f.readline()
                if not line:
                    break
                try:
                    k, v = json.loads(line)
                except (ValueError, UnicodeDecodeError):
                    break 
                self.memtable[k] = v
                valid_end = f.tell()
            f.truncate(valid_end)
            f.flush()
            os.fsync(f.fileno())

    def put(self, key, value):
        if value is None:
            raise ValueError("None is reserved for tombstones; use delete()")
        self._write(key, value)

    def delete(self, key):
        self._write(key, TOMBSTONE)

    def get(self, key, default=None):
        if key in self.memtable:
            v = self.memtable[key]
            return default if v is TOMBSTONE else v
        for sst in reversed(self.sstables):
            found, v = sst.get(key)
            if found:
                return default if v is TOMBSTONE else v
        return default

    def scan(self, start=None, end=None):
        merged = {}
        for sst in self.sstables:  # oldest first; newer overwrite
            for k, v in sst.items():
                merged[k] = v
        merged.update(self.memtable)
        for k in sorted(merged):
            if (start is not None and k < start) or (end is not None and k >= end):
                continue
            if merged[k] is not TOMBSTONE:
                yield k, merged[k]

    def flush(self):
        if not self.memtable:
            return
        path = os.path.join(self.dir, f"{self.seq:08d}.sst")
        self.seq += 1
        self.sstables.append(SSTable.write(path, sorted(self.memtable.items())))
        self.memtable.clear()
        self._wal.close()
        open(self._wal_path, "wb").close()  # truncate WAL
        self._wal = open(self._wal_path, "ab")
        if len(self.sstables) >= self.compact_at:
            self.compact()

    def compact(self):
        merged = {}
        for sst in self.sstables:
            for k, v in sst.items():
                merged[k] = v
        live = sorted((k, v) for k, v in merged.items() if v is not TOMBSTONE)
        old = self.sstables
        path = os.path.join(self.dir, f"{self.seq:08d}.sst")
        self.seq += 1
        self.sstables = [SSTable.write(path, live)]
        for s in old:
            os.remove(s.path)

    def close(self):
        self.flush()
        self._wal.close()

    def _write(self, key, value):
        self._wal.write((json.dumps([key, value]) + "\n").encode())
        self._wal.flush()
        os.fsync(self._wal.fileno())
        self.memtable[key] = value
        if len(self.memtable) >= self.memtable_limit:
            self.flush()

if __name__ == "__main__":
    import shutil
    import tempfile

    d = "test"
    try:
        db = LSMTree(d, memtable_limit=50, compact_at=3)
        for i in range(500):
            db.put(f"key{i:04d}", i)
        for i in range(0, 500, 5):
            db.delete(f"key{i:04d}")
        db.put("key0001", "updated")
        assert db.get("key0001") == "updated"
        assert db.get("key0000") is None          # deleted
        assert db.get("key0002") == 2
        assert db.get("nope", "dflt") == "dflt"
        assert len(list(db.scan())) == 400
        assert [k for k, _ in db.scan("key0010", "key0014")] == ["key0011", "key0012", "key0013"]
        # crash recovery: reopen without close() so the WAL is replayed
        db._wal.close()
        db2 = LSMTree(d, memtable_limit=50, compact_at=3)
        assert db2.get("key0001") == "updated" and db2.get("key0000") is None
        assert len(list(db2.scan())) == 400
        db2.close()
        print("all tests passed;", len(db2.sstables), "sstable(s)")
    finally:
       shutil.rmtree(d)
