from ring import RingBuffer

class Broker:
    def __init__(self, capacity):
        self.queue = RingBuffer(capacity)

    def publish(self, message):
        return self.queue.publish(message)   # True or False

    def publish_batch(self, messages):
        accepted = 0
        for message in messages:
            if not self.queue.publish(message):
                break                        # buffer full, so stop
            accepted += 1
        return accepted                      # how many got in

    def consume(self):
        return self.queue.consume()

    def size(self):
        return self.queue.size()

broker = Broker(5)
print(broker.publish_batch(["a", "b", "c"]))
print(broker.publish_batch(["d", "e", "f", "g"]))
print(broker.size())