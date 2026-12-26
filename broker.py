from collections import deque

class Broker:
    def __init__(self):
        self.queue = deque()

    def publish(self, message):
        self.queue.append(message)

    def consume(self):
        if not self.queue:
            return None
        return self.queue.popleft()

    def size(self):
        return len(self.queue)

broker = Broker()
broker.publish("order 1")
broker.publish("order 2")
print(broker.size())

print(broker.consume())
print(broker.size())