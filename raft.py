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

    def is_leader(self):
        with self.lock:
            return self.state == "leader"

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
                continue
            with self.lock:
                if reply.term > self.term:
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
                if reply.term > self.term:
                    self.term = reply.term
                    self.state = "follower"
                    self.voted_for = None
                    self.last_heartbeat = time.time()
                    print(f"Node {self.node_id}: stepping down")

    # ---- replication (leader side) ----

    def replicate(self, payloads):
        """Send payloads to the followers. Returns how many followers saved them."""
        with self.lock:
            term = self.term
        acks = 0
        for stub in self.stubs:
            try:
                request = broker_pb2.AppendRequest(term=term,
                                                   leader_id=self.node_id,
                                                   payloads=payloads)
                reply = stub.AppendEntries(request, timeout=1.0)
            except grpc.RpcError:
                continue                           # that follower is down
            if reply.success:
                acks += 1
        return acks

    # ---- called when OTHER nodes talk to me ----

    def accept_append(self, term, leader_id):
        """A leader wants me to save messages. Only accept from a current leader."""
        with self.lock:
            if term < self.term:
                return self.term, False            # old leader, refuse
            self.term = term
            self.state = "follower"
            self.leader_id = leader_id
            self.last_heartbeat = time.time()
            self.last_leader_contact = time.time()
            return self.term, True

    def handle_vote(self, request):
        with self.lock:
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
