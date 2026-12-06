# In-flight HTTP read coalescing

`Coalescer.join(path)` starts or joins an exact-key read from one origin. The returned `Observation` waits on the shared result with its own optional timeout. An expired wait does not cancel the origin or other observers. A fixed limit on distinct outstanding paths rejects additional keys while allowing callers of an existing key to join. Responses are removed from the coalescer when the origin returns. Configure a trusted origin with read-only GET semantics. All requests use the same outbound headers and only the path and query vary. Origin bodies are capped at 64 KiB. `close()` joins accepted work.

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
