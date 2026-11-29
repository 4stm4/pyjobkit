/* Packed job ring: (id, kind, payload pointer) in one memory block.
 *
 * Layout: [header][JobSlot cap][arena]
 * Produce is single-writer: slots are filled, then head is released.
 * Claim is MPMC: CAS on tail. Payload bytes live in the intern arena.
 *
 * This is C11 atomics (ldxr/stxr, lock cmpxchg), not a separate .s file.
 */
#ifndef PYJOBKIT_JOB_RING_H
#define PYJOBKIT_JOB_RING_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

size_t job_ring_footprint(uint32_t cap, uint32_t arena_cap);
int job_ring_init(void *mem, size_t mem_size, uint32_t cap, uint32_t arena_cap);
int32_t job_ring_intern(void *mem, const uint8_t *data, uint32_t len);
uint32_t job_ring_produce_n(
    void *mem, uint32_t kind, uint32_t payload_off, uint32_t payload_len, uint32_t n
);
uint32_t job_ring_claim(void *mem, uint32_t limit);
uint32_t job_ring_claim_copy(void *mem, void *out_slots, uint32_t limit);
uint64_t job_ring_qsize(void *mem);
uint32_t job_ring_cap(void *mem);
uint64_t job_ring_peek_next_id(void *mem);
int32_t job_ring_read_payload(
    void *mem, uint32_t off, uint8_t *out, uint32_t out_cap
);

#ifdef __cplusplus
}
#endif

#endif
