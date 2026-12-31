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

    def write(self, payloads):
        """Save on the leader, copy to followers, confirm only if 2 of 3 have it."""
        if not self.raft.is_leader():
            return 0                               # only the leader takes messages
        payloads = list(payloads)
        count = self.broker.publish_batch(payloads)
        if count == 0:
            return 0
        acks = 1 + self.raft.replicate(payloads[:count])   # 1 = the leader itself
        if acks >= 2:
            return count                           # confirmed
        return 0                                   # not safe, so don't confirm

    def Publish(self, request, context):
        return broker_pb2.PublishReply(accepted=self.write([request.payload]) == 1)

    def PublishBatch(self, request, context):
        return broker_pb2.BatchReply(accepted=self.write(request.payloads))

    def Consume(self, request, context):
        if not self.raft.is_leader():
            return broker_pb2.ConsumeReply(found=False)
        message = self.broker.consume()
        if message is None:
            return broker_pb2.ConsumeReply(found=False)
        return broker_pb2.ConsumeReply(found=True, payload=message)

    def AppendEntries(self, request, context):
        term, ok = self.raft.accept_append(request.term, request.leader_id)
        if ok:
            self.broker.publish_batch(list(request.payloads))
        return broker_pb2.AppendReply(term=term, success=ok)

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