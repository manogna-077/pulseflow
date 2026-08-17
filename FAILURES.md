# Known Failures

- If the process crashes after a DM job is created but before the worker completes it, the queued job remains in SQLite and requires the application to restart before processing can continue.

- If the process crashes while a DM request is in flight, the external API may accept the request while the local application does not record the resulting DM ID. The Idempotency-Key reduces the risk of sending the same DM twice.

- The current worker retries temporary API failures up to three attempts. If all attempts fail, the job is marked as failed even if the external service later becomes available.

- The current implementation uses a single SQLite database and in-process worker threads. Multiple deployed application instances could race when processing the same queued job, so production deployment would require a shared database and distributed job locking.