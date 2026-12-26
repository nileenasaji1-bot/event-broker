class RingBuffer:
    def __init__(self, capacity):
        self.slots = [None] * capacity   # empty boxes
        self.capacity = capacity
        self.head = 0                    # next slot to read
        self.tail = 0                    # next slot to write
        self.count = 0                   # messages waiting

    def publish(self, message):
        if self.count == self.capacity:
            return False                 # full, so refuse
        self.slots[self.tail] = message
        self.tail = (self.tail + 1) % self.capacity
        self.count += 1
        return True

    def consume(self):
        if self.count == 0:
            return None
        message = self.slots[self.head]
        self.slots[self.head] = None
        self.head = (self.head + 1) % self.capacity
        self.count -= 1
        return message

ring = RingBuffer(3)
print(ring.publish("A"))
print(ring.publish("B"))
print(ring.publish("C"))
print(ring.publish("D"))
print(ring.consume())
print(ring.publish("D"))