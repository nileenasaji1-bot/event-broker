import grpc
import broker_pb2
import broker_pb2_grpc

channel = grpc.insecure_channel("localhost:50051")
stub = broker_pb2_grpc.BrokerStub(channel)

print(stub.Publish(broker_pb2.PublishRequest(payload=b"order 1")).accepted)

batch = broker_pb2.BatchRequest(payloads=[b"order 2", b"order 3", b"order 4"])
print(stub.PublishBatch(batch).accepted)

for _ in range(5):
    reply = stub.Consume(broker_pb2.ConsumeRequest())
    print(reply.found, reply.payload)