# Notes

Team: Tazdarbay Meiirzhan (240221), Aidos Mukhamejanov (241584)

**How to run my image:**
From inside the `cdc-lab2` directory, pull the published GHCR image for a commit on `main` and start the 3-node cluster:
```bash
IMAGE=ghcr.io/me11r/cdc-lab2:<commit-sha> docker compose up
```
Or build and run the full test suite locally with `./test.sh`.

**One design decision and why:**
Each node maintains one dedicated FIFO `queue.Queue()` and background worker thread per peer, with a 1-second HTTP timeout and retry loop. This keeps client endpoints (`/say`, `/kv/<key>`, `/transfer`, `/snapshot`) non-blocking even when a peer is partitioned, isolates slow/unreachable peers from healthy ones (no cross-peer head-of-line blocking), guarantees delivery after partitions heal, and enforces strict FIFO channel ordering so Chandy-Lamport markers cannot overtake prior transfers.

**One bug I had, how I found it, and a link to the commit that fixed it:**
In the initial Part 6 implementation, `POST /transfer`, `POST /snapshot`, and `POST /internal/marker` updated `balance` or `snapshots` inside `with lock:`, released `lock`, and only then called `peer_queues[...].put(...)` or `broadcast(...)`. Under concurrent requests, another thread could record a snapshot (seeing the post-debit balance) and push its marker into the peer's FIFO queue before the transfer thread enqueued its `/internal/transfer` message, causing the marker to overtake the transfer and breaking `balances + in_flight == 3000`. Found by auditing lock boundaries across concurrent handlers and fixed by moving queue enqueueing inside `with lock:` in https://github.com/me11r/cdc-lab2/commit/f4cf8e795850dfb8facc24553c6e8471d9af8ace.
