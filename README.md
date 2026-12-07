# In-flight HTTP read coalescing

`Coalescer.join(path)` starts or joins an exact-key read from one origin. The returned `Observation` waits on the shared result with its own optional timeout. An expired wait does not cancel the origin or other observers. A fixed limit on distinct outstanding paths rejects additional keys while allowing callers of an existing key to join. Responses are removed from the coalescer when the origin returns. Configure a trusted origin with read-only GET semantics. All requests use the same outbound headers and only the path and query vary. Origin bodies are capped at 64 KiB. `close()` joins accepted work.

## Origin switching

`switch_origin(origin, probe_path, probe_size, probe_sha256)` sends a real GET to the trusted `(host, port)` candidate. It returns `True` and opens a new generation only when the probe is a complete HTTP 200 whose length and SHA-256 match; any failure returns `False` and leaves the current routing. The probe reserves one of the `capacity` slots and raises `Busy` when none is free.

Every successful switch increments the generation: `join` calls accepted afterwards use the new address, while reads already in flight keep the address they were accepted with. The same path in two generations is never coalesced. `close()` waits for accepted work and rejects `join`, `join_verified` and `switch_origin`; a probe whose flip loses the race with `close()` returns `False`.

## Manifest-pinned reads

`join_verified(path, size, sha256)` coalesces only calls with the same generation, path, byte count (an integer from 0 to 65536; booleans are rejected) and 64-character lowercase hex digest. Invalid arguments raise `ValueError`. A delivered `Reply` is always HTTP 200 with bytes whose length and SHA-256 match the manifest; failures surface as `OriginUnavailable` from `Observation.read`.

If the first GET is a 200 declaring exactly `size` bytes but the body breaks early after a switch to another address, the worker continues from the generation accepted at that moment (later switches do not retarget it). When the old prefix carries the quoted manifest digest as a strong `ETag` and the target generation already accepted the same-manifest new read before the old GET ended, the continuation never issues a full GET: it may reuse that overlapping first full response (even after it ended; a failed shared first response ends the continuation without following its refetch), or append at most one GET requesting the exact missing `Range: bytes=<prefix>-` suffix and verifying the 206 `Content-Range` interval. Without those conditions it may refetch the full artifact once. The complete body is always checksum-verified before delivery, and the original slot is held until the shared result is readable, so continuation works even when all slots are occupied and returns the slot on success or failure.

## Shared slots between gateway processes

`OriginSlots(directory, limit)` shares a pool of origin-work slots between independent gateway processes on one host. `directory` is an existing local directory supplied by the caller; its identity determines the group. `limit` is an integer from 1 to 64 (booleans, floats and strings are rejected with `ValueError`). The first open establishes the limit; later opens must use the same value or raise `ValueError`. Different processes may open the group for the first time concurrently.

`Coalescer(origin, *, capacity=4, slots=None)` adds the group limit to the per-instance `capacity` when `slots` is given. Omitting `slots` keeps the old behaviour. Several instances may be created in one process, and a fresh process may reopen the same group.

Normal reads, manifest-pinned reads and switch probes each occupy one group slot when accepted, before their GET is issued. New work raises `Busy` immediately when either limit is full; it is not queued and no request is sent. Same-key reads accepted by one instance still coalesce even when the group is full, while different instances or processes enter separately even for the same key. A verified read's continuation GETs keep the original lease. An observer's wait timeout does not return the slot; only a work finishing (success or failure) returns it, and the slot is free by the time the result is readable. `close()` waits for the instance's own work and returns only its own slots; other instances in the group continue.

Slots are held by the process that accepted the work. If that process is `SIGKILL`ed, its slots are immediately reusable by the next acquisition, with no lease timeout or manual cleanup, even when it forked a child that never used the component but still holds inherited ordinary file descriptors. Callers are responsible for having such children close inherited network descriptors. A live process keeps its slots despite long waits, other instances closing, or a new process taking over. The limit applies to in-flight gateway work; origin-side processing after a client disconnect ends on the origin.

## Run locally

Python 3.9+ with the standard library. The synthetic demo holds a real loopback GET open while two consumers share it.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
same_key_reads=1 observer_timeout=isolated other_key=busy after_completion=fresh_read
```

`test_switch_verified.py` exercises the two-origin four-slot switch/continuation choreography (both correct and mismatched artifacts), validation, slot accounting, generation isolation and the close/probe race. `test_origin_slots.py` exercises slot-limit validation and directory identity, per-process reuse after `SIGKILL` with a surviving forked child, and the two-slot three-gateway scenario end to end.
