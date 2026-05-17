# B-009: Async Queue Consumer

**State**: stable
**Language**: Python 3.12+
**Layer**: Worker / Queue

## Intent
Run a long-lived asyncio loop that pulls Share Pack messages from Azure Storage Queue and dispatches them to the workflow orchestrator. Lives in a **separate process** from the HTTP API so queue starvation can never compete with request handling.

## When to use
- Always. The `python -m dbrx_api.worker` process is the only consumer of `sharepack-processing` (and `sync-triggers`).

## When NOT to use
- In-process consumption from the API process — explicitly forbidden by the deployment model. If either uvicorn or worker exits, both die and Azure restarts.

## Structure
```
src/dbrx_api/worker.py
  └── main()
        ├── settings = Settings()                       # same as API
        ├── dd_service = "deltashare-worker"            # log/APM separation
        ├── pool = DomainDBPool(settings.domain_db_connection_string)
        ├── await pool.initialize()                     # runs schema auto-migration
        └── await queue_consumer.run(pool, settings)

workflow/queue/
  ├── queue_client.py        # send-side (API enqueues here)
  └── queue_consumer.py
        └── async def run(pool, settings):
              while True:
                  msgs = await queue.receive_messages(visibility_timeout=...)
                  for m in msgs:
                      try:
                          await dispatch(m, pool, settings)
                          await queue.delete_message(m)
                      except Exception:
                          # leave message → Azure makes it visible again after timeout
                          log.exception(...)

api_layer/startup.sh
  ├── uvicorn app:app &      (PID1)
  ├── python -m dbrx_api.worker &  (PID2)
  └── wait -n                # if EITHER exits, kill the other and exit non-zero
```

## Key invariants
- [ ] Worker and API are sibling processes — never threads inside the API.
- [ ] Both load identical `Settings` and share `domain_db_connection_string`.
- [ ] Visibility timeout > maximum expected dispatch time; orchestrator polling is 60s / 3600s so set queue timeout accordingly.
- [ ] On exception during dispatch: log and **do not delete** the message — Azure redelivers after the visibility timeout.
- [ ] No HTTP server in the worker — never.

## Example (minimal)
```python
async def run(pool, settings):
    client = QueueClient.from_connection_string(settings.azure_queue_connection_string,
                                                settings.azure_queue_name)
    while True:
        for msg in client.receive_messages(visibility_timeout=3600):
            try:
                payload = json.loads(msg.content)
                await dispatch(payload, pool, settings)
                client.delete_message(msg)
            except Exception:
                log.exception("dispatch failed; leaving on queue for redelivery")
        await asyncio.sleep(1)
```

## Test strategy
- In-memory queue stub to drive `dispatch()` calls.
- Integration: send a Share Pack message to a local Azurite queue; assert it's consumed exactly once and removed from the queue.

## Related patterns
- B-001 FastAPI Application Factory (does **not** start the worker — separate process).
- B-004 Workflow Strategy Orchestrator (`dispatch` calls into it).
