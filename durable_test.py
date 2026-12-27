import sys
import grpc
import broker_pb2
import broker_pb2_grpc

stub = broker_pb2_grpc.BrokerStub(grpc.insecure_channel("127.0.0.1:50051"))

if sys.argv[1] == "put":
    batch = broker_pb2.BatchRequest(payloads=[b"order A", b"order B", b"order C"])
    print("accepted:", stub.PublishBatch(batch).accepted)
else:
    for _ in range(4):
        r = stub.Consume(broker_pb2.ConsumeRequest())
        print(r.found, r.payload)