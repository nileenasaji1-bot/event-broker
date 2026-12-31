import sys
import grpc
import broker_pb2
import broker_pb2_grpc

PORTS = [50051, 50052, 50053]

def stub_for(port):
    return broker_pb2_grpc.BrokerStub(grpc.insecure_channel(f"127.0.0.1:{port}"))

if sys.argv[1] == "put":
    payloads = [f"msg-{i}".encode() for i in range(100)]
    for port in PORTS:
        try:
            reply = stub_for(port).PublishBatch(
                broker_pb2.BatchRequest(payloads=payloads), timeout=3)
        except grpc.RpcError:
            continue
        if reply.accepted > 0:
            print(f"CONFIRMED {reply.accepted} messages (leader is the node on port {port})")
            break
    else:
        print("no node confirmed the messages")

else:   # get
    for port in PORTS:
        stub = stub_for(port)
        try:
            reply = stub.Consume(broker_pb2.ConsumeRequest(), timeout=3)
        except grpc.RpcError:
            continue
        if reply.found:
            got = [reply.payload]
            while True:
                reply = stub.Consume(broker_pb2.ConsumeRequest(), timeout=3)
                if not reply.found:
                    break
                got.append(reply.payload)
            print(f"port {port} (the leader) returned {len(got)} messages")
            print("first:", got[0], "last:", got[-1])
            break
    else:
        print("no messages found")