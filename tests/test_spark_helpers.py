"""cache()/unpersist() must not fail where persist is unsupported (Databricks serverless)."""
from f1lab.spark import cache, unpersist


class _NoPersist:
    def cache(self):
        raise RuntimeError("[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE")

    def unpersist(self):
        raise RuntimeError("[NOT_SUPPORTED_WITH_SERVERLESS] UNPERSIST")


class _Persist:
    cached = False

    def cache(self):
        self.cached = True
        return self

    def unpersist(self):
        self.cached = False


def test_cache_falls_back_to_dataframe():
    df = _NoPersist()
    assert cache(df) is df
    unpersist(df, df)  # does not raise


def test_cache_uses_persist_when_available():
    df = _Persist()
    assert cache(df) is df and df.cached
    unpersist(df)
    assert not df.cached
