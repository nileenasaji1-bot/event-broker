from broker import Broker

def test_batch_partial_accept():
    b = Broker(5)
    assert b.publish_batch([b"a", b"b", b"c"]) == 3
    assert b.publish_batch([b"d", b"e", b"f", b"g"]) == 2   # only 2 slots left
    assert b.size() == 5

def test_log_recovers_messages(tmp_path):
    path = str(tmp_path / "test.log")
    first = Broker(10, log_path=path)
    first.publish_batch([b"order A", b"order B"])
    # a brand new Broker on the same log file is like a restart after a crash
    second = Broker(10, log_path=path)
    assert second.consume() == b"order A"
    assert second.consume() == b"order B"
    assert second.consume() is None