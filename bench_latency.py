import time
import grpc
import broker_pb2
import broker_pb2_grpc

PORTS = [50051, 50052, 50053]
BATCHES = 200
BATCH_SIZE = 100
msg = b"x" * 100

def find_leader():
    for port in PORTS:
        stub = broker_pb2_grpc.BrokerStub(grpc.insecure_channel(f"127.0.0.1:{port}"))
        try:
            r = stub.PublishBatch(broker_pb2.BatchRequest(payloads=[msg]), timeout=3)
        except grpc.RpcError:
            continue
        if r.accepted > 0:
            return stub
    raise SystemExit("no leader found")

stub = find_leader()
batch = broker_pb2.BatchRequest(payloads=[msg] * BATCH_SIZE)

times = []
start = time.perf_counter()
for _ in range(BATCHES):
    t0 = time.perf_counter()
    stub.PublishBatch(batch)
    times.append((time.perf_counter() - t0) * 1000)   # milliseconds
total = time.perf_counter() - start

times.sort()
p50 = times[len(times) // 2]
p99 = times[min(len(times) - 1, int(len(times) * 0.99))]
print(f"3-node cluster: {BATCHES * BATCH_SIZE / total:,.0f} messages/sec")
print(f"latency per batch of {BATCH_SIZE}: p50 {p50:.1f} ms, p99 {p99:.1f} ms, max {times[-1]:.1f} ms")