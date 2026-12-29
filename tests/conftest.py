import pytest
import fakeredis
import main


class FakeRedisAdapter(fakeredis.FakeRedis):

    def eval(self, script, keys=None, args=None):
        keys = keys or []
        args = args or []

        return super().eval(
            script,
            len(keys),
            *(keys + args)
        )


@pytest.fixture(autouse=True)
def use_fake_redis(monkeypatch):
    test_redis = FakeRedisAdapter(decode_responses=True)
    monkeypatch.setattr(main, "redis", test_redis)
    yield
    test_redis.flushall()