import time
import grpc
import broker_pb2
import broker_pb2_grpc

channel = grpc.insecure_channel("localhost:127.0.0.1")
stub = broker_pb2_grpc.BrokerStub(channel)

N = 20_000
msg = b"x" * 100          # a 100-byte message

# Test 1: one message per gRPC call
start = time.perf_counter()
for _ in range(N):
    stub.Publish(broker_pb2.PublishRequest(payload=msg))
t1 = time.perf_counter() - start
print(f"one by one: {N / t1:,.0f} messages/sec")

# Test 2: batches of 100
batch = broker_pb2.BatchRequest(payloads=[msg] * 100)
start = time.perf_counter()
for _ in range(N // 100):
    stub.PublishBatch(batch)
t2 = time.perf_counter() - start
print(f"batches of 100: {N / t2:,.0f} messages/sec")
