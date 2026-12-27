from ring import RingBuffer
from log import Log

class Broker:
    def __init__(self, capacity, log_path=None, sync=False):
        self.queue = RingBuffer(capacity)
        self.log = None
        if log_path:
            self.log = Log(log_path, sync)
            for message in self.log.read_all():   # restore after a restart
                self.queue.publish(message)

    def publish(self, message):
        if self.queue.size() == self.queue.capacity:
            return False                          # full, so don't even log it
        if self.log:
            self.log.append(message)              # disk first, then memory
        return self.queue.publish(message)

    def publish_batch(self, messages):
        room = self.queue.capacity - self.queue.size()
        accepted = list(messages)[:room]
        if self.log and accepted:
            self.log.append_batch(accepted)       # one disk write
        for message in accepted:
            self.queue.publish(message)
        return len(accepted)

    def consume(self):
        return self.queue.consume()

    def size(self):
        return self.queue.size()
    