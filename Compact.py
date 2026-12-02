from concurrent.futures import ProcessPoolExecutor
from BloomFilter import BloomFilter
import os
import json

class Compact:
    INDEX_EVERY = 16

    def __init__(self, wdir, seq, dlimit=500, workers=2):
        self.wdir = wdir
        self.sst_files = []
        self.seq = seq
        self.workers = workers
        self.dlimit = dlimit 
        self._load_sst()

    @staticmethod
    def _seq(path):
        return int(os.path.splitext(os.path.basename(path))[0])

    def _load_data(self, sst_obj):
        if sst_obj.tell() >= os.fstat(sst_obj.fileno()).st_size:
            return []
        data = []
        for _ in range(self.dlimit):
            line = sst_obj.readline()
            if not line:
                break
            key, val = json.loads(line)
            data.append((key, val))
        return data

    def process(self, sst1, sst2):
        if self._seq(sst1) > self._seq(sst2):
            sst1, sst2 = sst2, sst1

        fl = os.path.splitext(sst2)[0]
        tmp = fl + ".tmpcpt"
        index_keys = []
        index_offsets = []
        idx_ptr = 0
        bloom = BloomFilter()

        with open(tmp, "wb") as temp_file:
            with open(sst1, "rb") as s1, open(sst2, "rb") as s2:
                dsst1, dsst2 = [], []
                sst1_index = 0
                sst2_index = 0
                while True:
                    if sst1_index >= len(dsst1):
                        dsst1 = self._load_data(s1)
                        sst1_index = 0
                    if sst2_index >= len(dsst2):
                        dsst2 = self._load_data(s2)
                        sst2_index = 0
                    if not dsst1 and not dsst2:
                        break
                    merged = []
                    while sst1_index < len(dsst1) and sst2_index < len(dsst2):
                        k1, v1 = dsst1[sst1_index]
                        k2, v2 = dsst2[sst2_index]
                        if k1 < k2:
                            merged.append((k1, v1))
                            sst1_index += 1
                        elif k1 > k2:
                            merged.append((k2, v2))
                            sst2_index += 1
                        else: 
                            merged.append((k2, v2))
                            sst1_index += 1
                            sst2_index += 1
                    if not dsst1:
                        merged.extend(dsst2[sst2_index:])
                        sst2_index = len(dsst2)
                    elif not dsst2:
                        merged.extend(dsst1[sst1_index:])
                        sst1_index = len(dsst1)
                    for k, mg in merged:
                        bloom.add(k)
                        if idx_ptr % self.INDEX_EVERY == 0:
                            index_keys.append(k)
                            index_offsets.append(temp_file.tell())
                        temp_file.write((json.dumps([k, mg]) + "\n").encode())
                        idx_ptr += 1
            temp_file.flush()
            os.fsync(temp_file.fileno())
        ifile = fl + ".index"
        itmp = ifile + ".tmp"
        imd = {
            "index_keys": index_keys,
            "index_offsets": index_offsets,
            "bloom_bits": list(bloom.bits),
            "nbits": bloom.nbits,
            "nhashes": bloom.nhashes,
        }
        with open(itmp, "wb") as f:
            f.write(json.dumps(imd).encode())
            f.flush()
            os.fsync(f.fileno())
        os.replace(itmp, ifile)
        os.replace(tmp, sst2) 
        os.remove(sst1) 
        old_idx = os.path.splitext(sst1)[0] + ".index"
        if os.path.exists(old_idx):
            os.remove(old_idx)
        return sst2

    def _load_sst(self):
        files = sorted((
                    os.path.join(self.wdir, file)
                    for file in os.listdir(self.wdir)
                    if file.endswith(".sst")
                ),key=self._seq )
        with ProcessPoolExecutor(max_workers=self.workers) as executor:
            while len(files) > 1:
                futures = [
                    executor.submit(self.process, files[i], files[i + 1])
                    for i in range(0, len(files) - 1, 2)
                ]
                merged = [ft.result() for ft in futures]
                if len(files) % 2:
                    merged.append(files[-1])
                files = merged
        self.sst_files = files

if __name__ == "__main__":
    test = Compact("test", 16)