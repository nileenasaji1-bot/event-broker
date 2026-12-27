from concurrent import futures
import grpc
import broker_pb2
import broker_pb2_grpc
from broker import Broker

class BrokerService(broker_pb2_grpc.BrokerServicer):
    def __init__(self, capacity):
        self.broker = Broker(capacity, log_path="broker.log")

    def Publish(self, request, context):
        ok = self.broker.publish(request.payload)
        return broker_pb2.PublishReply(accepted=ok)

    def PublishBatch(self, request, context):
        count = self.broker.publish_batch(request.payloads)
        return broker_pb2.BatchReply(accepted=count)

    def Consume(self, request, context):
        message = self.broker.consume()
        if message is None:
            return broker_pb2.ConsumeReply(found=False)
        return broker_pb2.ConsumeReply(found=True, payload=message)

def serve():
    # max_workers=1: one request at a time, because the ring buffer
    # is not safe for several threads yet
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    broker_pb2_grpc.add_BrokerServicer_to_server(BrokerService(1_000_000), server)
    server.add_insecure_port("127.0.0.1:50051")
    server.start()
    print("Broker running on 127.0.0.1:50051 (Ctrl+C to stop)")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()