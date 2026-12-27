import time
from broker import Broker

N = 200_000   # total messages

# Test 1: one message per call
b = Broker(N)
start = time.perf_counter()
for i in range(N):
    b.publish(i)
t1 = time.perf_counter() - start
print(f"one by one: {N / t1:,.0f} messages/sec")

# Test 2: batches of 100
b = Broker(N)
start = time.perf_counter()
for i in range(0, N, 100):
    b.publish_batch(range(i, i + 100))
t2 = time.perf_counter() - start
print(f"batches of 100: {N / t2:,.0f} messages/sec")