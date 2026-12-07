# In-flight HTTP read coalescing

`Coalescer.join(path)` starts or joins an exact-key read from one origin. The returned `Observation` waits on the shared result with its own optional timeout. An expired wait does not cancel the origin or other observers. A fixed limit on distinct outstanding paths rejects additional keys while allowing callers of an existing key to join. Responses are removed from the coalescer when the origin returns. Configure a trusted origin with read-only GET semantics. All requests use the same outbound headers and only the path and query vary. Origin bodies are capped at 64 KiB. `close()` joins accepted work.

## Origin switching

`switch_origin(origin, probe_path, probe_size, probe_sha256)` sends a real GET to the trusted `(host, port)` candidate. It returns `True` and opens a new generation only when the probe is a complete HTTP 200 whose length and SHA-256 match; any failure returns `False` and leaves the current routing. The probe reserves one of the `capacity` slots and raises `Busy` when none is free.

Every successful switch increments the generation: `join` calls accepted afterwards use the new address, while reads already in flight keep the address they were accepted with. The same path in two generations is never coalesced. `close()` waits for accepted work and rejects `join`, `join_verified` and `switch_origin`; a probe whose flip loses the race with `close()` returns `False`.

## Negotiated variants and conditional caching

`join_variant(path, language, client_class)` is the variant-aware entry point. `language` is exactly `en` or `fr` and `client_class` exactly `web` or `app`; anything else (including non-strings, booleans and other spellings) raises `ValueError`, and `path` follows the same validation as `join`. Every request to the trusted origin carries `Accept-Language` and `X-Client-Class`.

For each `(generation, path)` the origin's fixed `Vary` set is discovered with a single coalesced `HEAD` (the trusted HEAD returns 200 with the same `Vary`). `Vary` is parsed as comma-separated, case-insensitive HTTP field tokens; the set may be empty, name only `Accept-Language`, only `X-Client-Class`, or both. While grouping is unknown, concurrent calls are all accepted as observers and exactly one HEAD is sent; once the grouping is known every distinct `Vary`-selected representation is dispatched immediately. Calls sharing `(generation, path, Vary-selected values)` coalesce onto one data GET, and later joiners of an in-flight representation attach to it. A data GET whose body later fails never invalidates the `Vary` already learned.

Variant requests use the same per-instance `capacity` and shared `OriginSlots` quotas as the other entries: the HEAD and every data GET occupy a slot while accepted. Unlike the older entries, `join_variant` always returns an `Observation` for valid arguments on an open coalescer; when a *new* representation cannot get a slot its observation fails with `Busy` from `read`, while same-representation joins still share the in-flight work. An observer's wait timeout only ends that observer's wait.

Only a complete HTTP 200 body within the 64 KiB cap is delivered (as `Reply(200, body)`); transport or protocol failures surface as `OriginUnavailable` from `read`. A cacheable 200 carries a strong `ETag` and either `Cache-Control: max-age=N` with integer `N` in `[0, 60]` or `Cache-Control: no-store`. A `max-age` entry is served directly from cache from the moment the full body is received; after expiry the representation is revalidated with its own `If-None-Match`. A valid 304 must carry the matching strong `ETag` and a new valid `max-age`; the gateway returns the cached body as `Reply(200, body)` and renews freshness from the 304 completion (a 304 may omit `Vary`). A first-ever 304 (no cached validator), a mismatched 304, or any revalidation failure never delivers the old body. A `no-store` response completes the shared delivery and removes that representation's cached body and validator, so the next read is a fresh GET without an old `If-None-Match`.

Each instance keeps at most 32 completed representations and 32 path `Vary` entries in LRU maps; eviction is allowed and revisiting an evicted path rediscovers its `Vary`. Every cache key includes the origin generation, so a successful `switch_origin` never shares cached bodies or `Vary` sets with the old generation (in-flight works keep their accepted address). The constructor accepts an optional `variant_clock` zero-argument seconds function; it defaults to `time.monotonic` and may be replaced with a controllable clock in tests. `test_variants.py` exercises the two-slot language-only `/card` choreography (held English headers, independent French fetch, class coalescing, truncated English failure, cache reuse, shared conditional 304 renewal, mismatched-ETag rejection and `no-store` eviction) plus grouping, quota, eviction and generation isolation.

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
