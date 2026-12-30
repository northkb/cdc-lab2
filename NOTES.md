# Notes

**Team** — Alikhan Aubakir (solo), IT - 2407

## Run the image

In Ubuntu on WSL with Docker Desktop running, open the repository at the
commit you want to run. The full commit hash selects the published image.

```bash
export IMAGE="ghcr.io/northkb/cdc-lab2:$(git rev-parse HEAD)"
docker compose pull
docker compose up -d
for port in 8001 8002 8003; do
    curl --retry 5 --retry-connrefused "http://127.0.0.1:$port/health"
done
```

Stop the three nodes with `docker compose down`.

## Design decision

Each peer has a separate FIFO queue and a background sender. When one link
fails, its sender retries the same request while the other sender keeps
working. Transfers and snapshot markers share the queue so a marker cannot
overtake a transfer.

## Bug and fix

In `test_causal_order`, node C showed B's answer while the link from A to C
was down. Its log contained only the answer. I added a count of messages
already visible to the sender for each origin. C now buffers the answer
until it has the question and advances both clocks only upon delivery.
The same test passed after [the fix](https://github.com/northkb/cdc-lab2/commit/323e699b11f2e221fb6c3e07add039b6f599f757).
