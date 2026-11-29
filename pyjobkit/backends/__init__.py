"""Backend implementations."""

from .memory import MemoryBackend
from .sql.backend import SQLBackend

__all__ = ["MemoryBackend", "SQLBackend"]


def __getattr__(name: str):  # type: ignore[no-untyped-def]
    """Lazy-import optional backends so missing extras don't break import."""

    if name == "RedisBackend":
        from .redis import RedisBackend as _RedisBackend

        return _RedisBackend
    if name == "PackedRingBackend":
        from .ring import PackedRingBackend as _PackedRingBackend

        return _PackedRingBackend
    raise AttributeError(name)
