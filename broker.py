from ring import RingBuffer

class Broker:
    def __init__(self, capacity):
        self.queue = RingBuffer(capacity)

    def publish(self, message):
        return self.queue.publish(message)   # True or False

    def consume(self):
        return self.queue.consume()

    def size(self):
        return self.queue.size()

broker = Broker(2)
print(broker.publish("order 1"))
print(broker.publish("order 2"))
print(broker.publish("order 3"))
print(broker.consume())
print(broker.size())