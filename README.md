# In-flight HTTP read coalescing

`Coalescer.join(path)` starts or joins an exact-key read from one origin. The returned `Observation` waits on the shared result with its own optional timeout. An expired wait does not cancel the origin or other observers. A fixed limit on distinct outstanding paths rejects additional keys while allowing callers of an existing key to join. Responses are removed from the coalescer when the origin returns. Configure a trusted origin with read-only GET semantics. All requests use the same outbound headers and only the path and query vary. Origin bodies are capped at 64 KiB. `close()` joins accepted work.

## Origin switching

`switch_origin(origin, probe_path, probe_size, probe_sha256)` sends a real GET to the trusted `(host, port)` candidate. It returns `True` and opens a new generation only when the probe is a complete HTTP 200 whose length and SHA-256 match; any failure returns `False` and leaves the current routing. The probe reserves one of the `capacity` slots and raises `Busy` when none is free.

Every successful switch increments the generation: `join` calls accepted afterwards use the new address, while reads already in flight keep the address they were accepted with. The same path in two generations is never coalesced. `close()` waits for accepted work and rejects `join`, `join_verified` and `switch_origin`; a probe whose flip loses the race with `close()` returns `False`.

## Manifest-pinned reads

`join_verified(path, size, sha256)` coalesces only calls with the same generation, path, byte count (an integer from 0 to 65536; booleans are rejected) and 64-character lowercase hex digest. Invalid arguments raise `ValueError`. A delivered `Reply` is always HTTP 200 with bytes whose length and SHA-256 match the manifest; failures surface as `OriginUnavailable` from `Observation.read`.

If the first GET is a 200 declaring exactly `size` bytes but the body breaks early after a switch to another address, the worker continues from the generation accepted at that moment (later switches do not retarget it). When the old prefix carries the quoted manifest digest as a strong `ETag` and the target generation already accepted the same-manifest new read before the old GET ended, the continuation never issues a full GET: it may reuse that overlapping first full response (even after it ended; a failed shared first response ends the continuation without following its refetch), or append at most one GET requesting the exact missing `Range: bytes=<prefix>-` suffix and verifying the 206 `Content-Range` interval. Without those conditions it may refetch the full artifact once. The complete body is always checksum-verified before delivery, and the original slot is held until the shared result is readable, so continuation works even when all slots are occupied and returns the slot on success or failure.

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

`test_switch_verified.py` exercises the two-origin four-slot switch/continuation choreography (both correct and mismatched artifacts), validation, slot accounting, generation isolation and the close/probe race.
