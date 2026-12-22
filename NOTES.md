# Notes

Team: Tazdarbay Meiirzhan, Mukhamejanov Aidos

**How to run my image:**
From inside the `cdc-lab2` directory:
```bash
IMAGE=ghcr.io/me11r/cdc-lab2:3379da048082ad07c94c711daf088ebbd34739f1 docker compose up
```
Or run the full test suite locally with `./test.sh`.

**One design decision and why:**
Each peer has its own dedicated FIFO `queue.Queue()` and background worker thread with a 1-second HTTP timeout. This keeps client endpoints (`/say`, `/kv/<key>`, `/transfer`) fast even during network partitions, guarantees every message is retried until delivered, and preserves FIFO channel ordering so Chandy-Lamport snapshot markers never overtake prior transfers.

**One bug I had, how I found it, and a link to the commit that fixed it:**
Initially, `test.sh` failed to build because the repository did not have a `Dockerfile` yet. Adding `Dockerfile` and implementing the endpoints in `node.py` fixed it in commit `3379da0` (https://github.com/me11r/cdc-lab2/commit/3379da048082ad07c94c711daf088ebbd34739f1).
