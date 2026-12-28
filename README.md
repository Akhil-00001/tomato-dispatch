# Tomato

[Deploy the evaluation API to Render](https://render.com/deploy?repo=https://github.com/Akhil-00001/tomato-dispatch)

The free Blueprint enables test actors and the public mock payment secret. Its SQLite database resets on spin-down, restart or redeploy. For durable hosting, use a persistent disk mounted at /data, set DATABASE=/data/tomato.db, disable evaluation and replace the webhook secret.

A single-city delivery API built with FastAPI and SQLite. One process serves HTTP and SSE. A background thread consumes a persistent dispatch queue.

## Run locally

Use Python 3.13. In PowerShell, from the project directory, run

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
$env:JWT_SECRET = python -c "import secrets; print(secrets.token_hex(32))"
$env:ENABLE_EVAL = "1"
$env:WEBHOOK_SECRET = "whsec_aiopen_r2_test"
.\.venv\Scripts\python -m uvicorn main:app
```

Open [Swagger UI](http://127.0.0.1:8000/docs) or [OpenAPI JSON](http://127.0.0.1:8000/openapi.json). With the same environment variables, `docker compose up --build` starts the container with a persistent volume instead. Set a stable JWT secret across restarts. Without one, the app generates a temporary key at startup. The test webhook value is public. Use it and the unauthenticated evaluation route only in an isolated test environment.

## Place and deliver an order

All routes below use the prefix `/api`. Send JSON and `Authorization: Bearer <token>` except for evaluation and the signed webhook. Error responses look like `{"error":{"code":409,"message":"Payment required"}}`.

1. POST `/eval/actors` with `{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.97,"lng":77.59},"rider_capacity":2}`. Each group contains IDs and 24-hour JWTs. The restaurant is at the supplied point. Riders start offline. With evaluation disabled, run `python auth.py` with the server's JWT_SECRET and DATABASE to mint an admin token, then POST the same body to `/admin/actors`.
2. As each rider, POST `/riders/{id}/location` with `{"lat":12.971,"lng":77.591}` every five seconds.
3. As the customer, POST `/orders` with `Idempotency-Key: lunch-1` and `{"restaurant_id":"<id>","total":500,"dropoff":{"lat":12.98,"lng":77.6}}`. Total is a positive integer in minor currency units, supplied by the mock checkout. A retry returns the current order. Changing the payload under the same customer and key returns 409.
4. POST `/payments/webhook` with `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"<id>","amount":500}}`. Send `X-Signature: t=<unix seconds>,v1=<hex digest>`. Compute HMAC-SHA256 over the timestamp, a period and the exact request bytes using WEBHOOK_SECRET. See `payment()` in simulate.py. The timestamp must be within five minutes. Replaying an event cannot pay another order.
5. As the restaurant, POST `/orders/{id}/status` with `{"status":"ACCEPTED"}` after payment, then `{"status":"READY"}`. READY commits the queue entry in the same transaction.
6. As a rider, GET `/riders/{id}/offers`. POST `/riders/{id}/offers/{offerId}/accept` without a body. The assigned rider advances the same status endpoint to PICKED_UP and then DELIVERED. Customers can cancel while PLACED. Restaurants and admins can cancel until pickup with CANCELLED. Refunds are outside the mock payment flow.
7. GET `/orders/{id}` for a snapshot. Customers can POST `/support/ask` with `{"order_id":"<id>","question":"Why is it late?"}`. A small local Naive Bayes classifier chooses a location or delay tool. Both use the authorized snapshot. The response includes a machine-readable delay_reason for operations. The two supported intents cover location and delays. Unknown wording defaults to location when no vocabulary matches.

Subscribe as the customer at any point using

```sh
curl -N -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8000/api/orders/$ID/track"
```

The stream sends an immediate JSON snapshot in an SSE data field, changed snapshots every half second at most, and heartbeat comments. Reconnecting retrieves current state. Fast consecutive changes may coalesce. The stream closes on delivery, cancellation or token expiry. Disable buffering at reverse proxies. ETA assumes 20 km/h along straight-line segments via pickup until collected. A silent rider's location and ETA become null after 60 seconds. An accepted delivery stays assigned to avoid duplicate pickup.

## Dispatch and limits

An indexed latitude range narrows the search before an exact great-circle distance check within 5 km. Each rider has one current location row. Open offers reserve capacity for 30 seconds. The worker prefers the nearest untried eligible rider, then the least recently tried. Empty searches retry after one second. Due times survive restarts.

SQLite WAL permits concurrent readers. BEGIN IMMEDIATE serializes dispatch, acceptance and cancellation writes. A partial unique index prevents overlapping offers for one order. Acceptance checks the lease, rider freshness and load before conditionally setting an empty rider ID. Each active order takes one slot.

Deploy one instance on local persistent storage writable by UID 10001 at /data. The image honors PORT. Keep DATABASE on the same disk as its WAL. The single writer and per-subscriber snapshot reads are scaling limits. Measure peak ping and subscriber traffic before committing to a city-wide SLA. Multiple simultaneous deliveries are supported within capacity. There is no route optimizer or traffic feed.

## Verification

Run `python -m unittest -v` with the dependencies installed. Tests use temporary databases and an ephemeral loopback port. They race workers and accepts, check payment replay, expire leases and exercise SSE over HTTP.

Run `python simulate.py` against a fresh evaluation server with the same WEBHOOK_SECRET. Override URL to change the default http://127.0.0.1:8000. It creates 100 moving riders and 200 customers, pays and dispatches 200 orders, accepts all offers before pickup, and completes delivery. Use a fresh database so unrelated riders cannot reserve offers.
