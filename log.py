import os
import struct

class Log:
    def __init__(self, path, sync=False):
        self.path = path
        self.sync = sync                 # True = force data onto the disk
        self.file = open(path, "ab")     # "ab" = add to the end, binary

    def append_batch(self, payloads):
        data = b""
        for p in payloads:
            data += struct.pack(">I", len(p)) + p   # 4-byte length, then message
        self.file.write(data)            # one write for the whole batch
        self.file.flush()
        if self.sync:
            os.fsync(self.file.fileno())

    def append(self, payload):
        self.append_batch([payload])

    def read_all(self):
        messages = []
        if not os.path.exists(self.path):
            return messages
        with open(self.path, "rb") as f:
            while True:
                header = f.read(4)
                if len(header) < 4:
                    break
                (length,) = struct.unpack(">I", header)
                payload = f.read(length)
                if len(payload) < length:
                    break                # half-written at crash, so ignore
                messages.append(payload)
        return messages