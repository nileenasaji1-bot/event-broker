import os
import time
from broker import Broker

N = 20_000
BATCH = 100
msg = b"x" * 100

def run(name, **kwargs):
    path = kwargs.get("log_path")
    if path and os.path.exists(path):
        os.remove(path)
    b = Broker(N, **kwargs)
    start = time.perf_counter()
    for _ in range(N // BATCH):
        b.publish_batch([msg] * BATCH)
    t = time.perf_counter() - start
    print(f"{name}: {N / t:,.0f} messages/sec")

run("no log          ")
run("log (flush)     ", log_path="bench_a.log")
run("log (fsync)     ", log_path="bench_b.log", sync=True)