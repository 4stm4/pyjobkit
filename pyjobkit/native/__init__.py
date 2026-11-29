"""Optional native pieces. Redis / SQL / Memory backends do not use this.

The packed ring is C11 atomics compiled with ``python -m pyjobkit.native``.
"""

from __future__ import annotations

from typing import Any

__all__ = ["JobRing", "Slot", "available"]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from . import ring

        return getattr(ring, name)
    raise AttributeError(name)
