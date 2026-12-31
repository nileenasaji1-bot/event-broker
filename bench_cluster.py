import time
import grpc
import broker_pb2
import broker_pb2_grpc

PORTS = [50051, 50052, 50053]
N = 2_000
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
batch = broker_pb2.BatchRequest(payloads=[msg] * 100)
start = time.perf_counter()
for _ in range(N // 100):
    stub.PublishBatch(batch)
t = time.perf_counter() - start
print(f"3-node cluster, batches of 100: {N / t:,.0f} messages/sec")