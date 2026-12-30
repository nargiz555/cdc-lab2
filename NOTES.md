# Notes

**Team:** Nargiz Amantayeva, Gulzada Marat

**Group:** IT-2402

**How to run my image:**

Run the following commands from the repository
after checking out the published commit:

```bash
export IMAGE=ghcr.io/nargiz555/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker compose up -d
```

The three nodes are available on ports 8001, 8002
and 8003. To stop them, use `docker compose down`.

**One design decision and why:**

We use a separate FIFO message queue for each peer.
Messages are sent in background threads, so clients
do not have to wait when another node is unreachable.
Message IDs prevent duplicates, and automatic retries
deliver messages after the network recovers. FIFO
ordering is also important for snapshot markers.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 6, both snapshot tests initially failed
with RemoteDisconnected errors. The transfer handler
did not declare balance as a global variable, and
the snapshot helper was missing. After correcting
these issues, both snapshot tests passed. The full
test suite also passed all 14 tests.

Fix: https://github.com/nargiz555/cdc-lab2/commit/334fa16

**Planned defense division:**

- Nargiz Amantayeva: Parts 1-3.
- Gulzada Marat: Parts 4-6.
- Both: Part 7.
