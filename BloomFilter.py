import hashlib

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
