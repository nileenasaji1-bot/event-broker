from ring import RingBuffer

def test_fifo_order():
    ring = RingBuffer(3)
    ring.publish("A")
    ring.publish("B")
    assert ring.consume() == "A"
    assert ring.consume() == "B"

def test_full_buffer_refuses():
    ring = RingBuffer(2)
    assert ring.publish("A") is True
    assert ring.publish("B") is True
    assert ring.publish("C") is False      # full, nothing overwritten
    assert ring.consume() == "A"

def test_empty_returns_none():
    ring = RingBuffer(2)
    assert ring.consume() is None

def test_wraps_around():
    ring = RingBuffer(3)
    for m in ["A", "B", "C"]:
        ring.publish(m)
    ring.consume()                          # frees slot 0
    assert ring.publish("D") is True        # tail wraps to slot 0
    assert [ring.consume() for _ in range(3)] == ["B", "C", "D"]