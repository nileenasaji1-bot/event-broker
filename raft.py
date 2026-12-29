import random
import threading
import time
import grpc
import broker_pb2
import broker_pb2_grpc

class RaftNode:
    def __init__(self, node_id, peer_ports):
        self.node_id = node_id
        self.state = "follower"
        self.term = 0
        self.voted_for = None
        self.leader_id = None
        self.last_heartbeat = time.time()
        self.last_leader_contact = 0
        self.lock = threading.Lock()
        self.stubs = []
        for port in peer_ports:
            channel = grpc.insecure_channel(
                f"127.0.0.1:{port}",
                options=[("grpc.initial_reconnect_backoff_ms", 200),
                         ("grpc.max_reconnect_backoff_ms", 1000)])
            self.stubs.append(broker_pb2_grpc.BrokerStub(channel))

    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    def new_timeout(self):
        return random.uniform(1.5, 3.0)

    def run(self):
        timeout = self.new_timeout()
        while True:
            time.sleep(0.1)
            with self.lock:
                state = self.state
                waited = time.time() - self.last_heartbeat
            if state == "leader":
                self.send_heartbeats()
                time.sleep(0.4)
            elif waited > timeout:
                self.start_election()
                timeout = self.new_timeout()

    def start_election(self):
        with self.lock:
            self.state = "candidate"
            self.term += 1
            self.voted_for = self.node_id
            self.last_heartbeat = time.time()
            election_term = self.term
        print(f"Node {self.node_id}: starting election for term {election_term}")

        votes = 1                                  # my own vote
        for stub in self.stubs:
            try:
                request = broker_pb2.VoteRequest(term=election_term,
                                                 candidate_id=self.node_id)
                reply = stub.RequestVote(request, timeout=0.5)
            except grpc.RpcError as e:
                print(f"Node {self.node_id}: vote request failed: {e.code()}")
                continue                           # that node is down
            with self.lock:
                if reply.term > self.term:         # someone is ahead of me
                    self.term = reply.term
                    self.state = "follower"
                    self.voted_for = None
                    return
            if reply.vote_granted:
                votes += 1

        with self.lock:
            still_candidate = self.state == "candidate" and self.term == election_term
            if still_candidate and votes >= 2:     # 2 of 3 is a majority
                self.state = "leader"
                self.leader_id = self.node_id
                print(f"Node {self.node_id}: I am the LEADER for term {self.term}")

    def send_heartbeats(self):
        with self.lock:
            term = self.term
        for stub in self.stubs:
            try:
                request = broker_pb2.HeartbeatRequest(term=term,
                                                      leader_id=self.node_id)
                reply = stub.Heartbeat(request, timeout=0.5)
            except grpc.RpcError:
                continue
            with self.lock:
                if reply.term > self.term:         # a newer leader exists
                    self.term = reply.term
                    self.state = "follower"
                    self.voted_for = None
                    self.last_heartbeat = time.time()
                    print(f"Node {self.node_id}: stepping down")

    # ---- called when OTHER nodes talk to me ----

    def handle_vote(self, request):
        with self.lock:
            # a leader is alive, so refuse to vote (stops disruptive restarts)
            if self.state == "leader" or time.time() - self.last_leader_contact < 1.5:
                return self.term, False
            if request.term > self.term:
                self.term = request.term
                self.state = "follower"
                self.voted_for = None
            granted = False
            if request.term == self.term and self.voted_for in (None, request.candidate_id):
                granted = True
                self.voted_for = request.candidate_id
                self.last_heartbeat = time.time()
            return self.term, granted

    def handle_heartbeat(self, request):
        with self.lock:
            if request.term >= self.term:
                self.term = request.term
                self.state = "follower"
                self.last_heartbeat = time.time()
                self.last_leader_contact = time.time()
                if self.leader_id != request.leader_id:
                    self.leader_id = request.leader_id
                    print(f"Node {self.node_id}: following leader {request.leader_id} (term {self.term})")
            return self.term