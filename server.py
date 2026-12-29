import sys
from concurrent import futures
import grpc
import broker_pb2
import broker_pb2_grpc
from broker import Broker
from raft import RaftNode

class BrokerService(broker_pb2_grpc.BrokerServicer):
    def __init__(self, capacity, raft, log_path=None):
        self.broker = Broker(capacity, log_path=log_path)
        self.raft = raft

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

    def RequestVote(self, request, context):
        term, granted = self.raft.handle_vote(request)
        return broker_pb2.VoteReply(term=term, vote_granted=granted)

    def Heartbeat(self, request, context):
        term = self.raft.handle_heartbeat(request)
        return broker_pb2.HeartbeatReply(term=term)

def serve(node_id):
    port = 50050 + node_id
    peer_ports = [50051 + i for i in range(3) if 50051 + i != port]
    raft = RaftNode(node_id, peer_ports)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    service = BrokerService(1_000_000, raft, log_path=f"broker{node_id}.log")
    broker_pb2_grpc.add_BrokerServicer_to_server(service, server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    raft.start()
    print(f"Node {node_id} running on 127.0.0.1:{port} (Ctrl+C to stop)")
    server.wait_for_termination()

if __name__ == "__main__":
    serve(int(sys.argv[1]))