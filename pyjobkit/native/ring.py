"""ctypes wrapper around the packed C job ring."""

from __future__ import annotations

import ctypes
import subprocess
from typing import NamedTuple

from .build import build, lib_path

_LIB: ctypes.CDLL | None | bool = None


class Slot(NamedTuple):
    id: int
    kind: int
    payload_off: int
    payload_len: int


class _JobSlot(ctypes.Structure):
    _fields_ = [
        ("id", ctypes.c_uint64),
        ("kind", ctypes.c_uint32),
        ("payload_off", ctypes.c_uint32),
        ("payload_len", ctypes.c_uint32),
        ("pad", ctypes.c_uint32),
    ]


def _bind(lib: ctypes.CDLL) -> ctypes.CDLL:
    lib.job_ring_footprint.argtypes = [ctypes.c_uint32, ctypes.c_uint32]
    lib.job_ring_footprint.restype = ctypes.c_size_t
    lib.job_ring_init.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_uint32,
        ctypes.c_uint32,
    ]
    lib.job_ring_init.restype = ctypes.c_int
    lib.job_ring_intern.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
    ]
    lib.job_ring_intern.restype = ctypes.c_int32
    lib.job_ring_produce_n.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_uint32,
    ]
    lib.job_ring_produce_n.restype = ctypes.c_uint32
    lib.job_ring_claim.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    lib.job_ring_claim.restype = ctypes.c_uint32
    lib.job_ring_claim_copy.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(_JobSlot),
        ctypes.c_uint32,
    ]
    lib.job_ring_claim_copy.restype = ctypes.c_uint32
    lib.job_ring_qsize.argtypes = [ctypes.c_void_p]
    lib.job_ring_qsize.restype = ctypes.c_uint64
    lib.job_ring_cap.argtypes = [ctypes.c_void_p]
    lib.job_ring_cap.restype = ctypes.c_uint32
    lib.job_ring_peek_next_id.argtypes = [ctypes.c_void_p]
    lib.job_ring_peek_next_id.restype = ctypes.c_uint64
    lib.job_ring_read_payload.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_char_p,
        ctypes.c_uint32,
    ]
    lib.job_ring_read_payload.restype = ctypes.c_int32
    return lib


def _load(*, compile_if_missing: bool = True) -> bool:
    global _LIB
    if _LIB is not None:
        return _LIB is not False
    path = lib_path()
    if not path.is_file() and compile_if_missing:
        try:
            build()
        except (OSError, subprocess.CalledProcessError):
            _LIB = False
            return False
        path = lib_path()
    if not path.is_file():
        _LIB = False
        return False
    try:
        _LIB = _bind(ctypes.CDLL(str(path)))
    except OSError:
        _LIB = False
        return False
    return True


def available() -> bool:
    try:
        return _load()
    except OSError:
        return False


def _lib() -> ctypes.CDLL:
    if not _load():
        raise RuntimeError(
            "packed job ring native library is not available. "
            "Compile it with: python -m pyjobkit.native"
        )
    assert isinstance(_LIB, ctypes.CDLL)
    return _LIB


class JobRing:
    """In-process packed ring. Keep this object alive while using the pointer."""

    def __init__(self, *, cap: int = 1 << 16, arena: int = 1 << 20) -> None:
        lib = _lib()
        footprint = int(lib.job_ring_footprint(cap, arena))
        if footprint <= 0:
            raise ValueError("cap must be a power of two")
        self._buf = ctypes.create_string_buffer(footprint)
        self._ptr = ctypes.addressof(self._buf)
        rc = lib.job_ring_init(self._ptr, footprint, cap, arena)
        if rc != 0:
            raise RuntimeError("job_ring_init failed")
        self.cap = int(lib.job_ring_cap(self._ptr))
        self.size = footprint

    def intern(self, data: bytes) -> tuple[int, int]:
        off = int(_lib().job_ring_intern(self._ptr, data, len(data)))
        if off < 0:
            raise RuntimeError("job_ring intern arena is full")
        return off, len(data)

    def produce_n(
        self,
        n: int,
        *,
        kind: int,
        payload_off: int,
        payload_len: int,
    ) -> int:
        if n <= 0:
            return 0
        return int(
            _lib().job_ring_produce_n(
                self._ptr, int(kind), int(payload_off), int(payload_len), int(n)
            )
        )

    def peek_next_id(self) -> int:
        return int(_lib().job_ring_peek_next_id(self._ptr))

    def claim(self, limit: int) -> int:
        if limit <= 0:
            return 0
        return int(_lib().job_ring_claim(self._ptr, int(limit)))

    def claim_copy(self, limit: int) -> list[Slot]:
        if limit <= 0:
            return []
        buf = (_JobSlot * int(limit))()
        k = int(_lib().job_ring_claim_copy(self._ptr, buf, int(limit)))
        return [
            Slot(buf[i].id, buf[i].kind, buf[i].payload_off, buf[i].payload_len)
            for i in range(k)
        ]

    def read_payload(self, off: int, length: int) -> bytes:
        if length <= 0:
            return b""
        out = ctypes.create_string_buffer(length)
        n = int(_lib().job_ring_read_payload(self._ptr, int(off), out, length))
        if n < 0:
            return b""
        return out.raw[: min(n, length)]

    def qsize(self) -> int:
        return int(_lib().job_ring_qsize(self._ptr))
