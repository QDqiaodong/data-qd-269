# Byte-range locking for local storage clients

`RangeFile` coordinates storage clients accessing one existing, fixed-size file through one instance. `request(start, stop, exclusive=False)` issues an opaque ticket for a half-open interval. Shared readers may overlap. An exclusive writer conflicts with every overlapping ticket, and a waiting writer blocks later incompatible requests. Disjoint requests can progress. Poll `granted` for eligibility, use `read` or `write` for the locked range, then `release` to unlock or cancel a waiting request.

Writes cover exactly their requested bytes. I/O and ticket state changes are serialized within one coordinator; the protocol assumes all file writes go through that coordinator. Tickets are local to an instance. The demo uses a self-made eight-byte temporary file.

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
Writer waits: True
File: b'ABCD1234'
```
