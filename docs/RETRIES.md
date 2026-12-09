# Transient operation retry

The adapter can retry a failed Spark SQL statement or MLV on-demand refresh when
the error message matches an explicitly configured pattern. No patterns are
configured by default.

```yaml
job_retry_on_messages:
  - 're:(?s)(?=.*MLV_RUNTIME_ERROR)(?=.*Unable to execute the materialized lake view)'
enable_job_retry: true
job_retry_max_attempts: 3
job_retry_initial_wait_seconds: 30
job_retry_max_wait_seconds: 300
```

Patterns are case-sensitive plain substrings unless prefixed with `re:`. Total
attempts include the original execution. Matching failures use capped
exponential backoff. Connection-level retry rules also apply.
Use narrow patterns because replaying a non-idempotent SQL statement or API
operation can produce duplicate effects.

**In-process Spark (`method: session`).** For `CREATE TABLE AS SELECT` and
`CREATE OR REPLACE TABLE AS SELECT`, the adapter retries a transient catalog
failure only when Spark's parsed statement and the outer JVM stack show a
catalog read during initial relation resolution, before command execution.
For plain `CREATE TABLE` and `DROP TABLE`, a direct initial `tableExists` check
by the Spark V2 command is also eligible; a failure inside the mutation is not.
These retries need no message pattern. They use `enable_job_retry`,
`job_retry_max_attempts` (including the first execution), and a randomized wait
between half and all of the current exponential delay, capped by
`job_retry_max_wait_seconds`. Fail-fast cancellation interrupts the wait.

A timeout during a Delta post-commit catalog update can mean that the data was
written even though `spark.sql` raised an error. By default the adapter **does
not replay the write or report success**. Check the target's Delta history and its current
catalog location, schema, and properties before deciding whether to repair or
rerun it. An existing table, matching schema, or latest Delta version does not
identify this write when there are concurrent writers. The shared session does
not return a per-statement Delta commit receipt by default.

To let the adapter verify a committed replacement, opt in on a managed Delta
table model: `{{ config(materialized='table', file_format='delta', verify_delta_replace=true) }}`.
Ordinary identity partitions (`partition_by`) and change data feed are supported.
The adapter passes a fresh ID in the statement's Delta `userMetadata` option;
it never changes the shared Spark session's commit metadata. Custom options,
locations, clustering, table comments/properties, and existing session commit
metadata are not supported with this option.

After a post-commit catalog timeout, only reads are retried (up to three probes,
bounded by `job_retry_max_attempts`, independent of the SQL attempts already used).
The latest Delta commit must carry the ID for this replacement. A fresh external
catalog lookup must agree with the committed location, schema, protocol, properties,
version and commit timestamp; the Delta partition columns must match the statement.
A newer writer, unavailable catalog, unsupported feature, or stale catalog record
fails verification. The adapter does **not** repair stale catalog metadata or run
the replacement again. If the original catalog update never took effect, restoring
connectivity alone may not make the model succeed. Spark's catalog alteration
does not take an expected Delta version: repeating it after checking the head
could overwrite a newer writer's catalog record.

Ordinary read plans such as `SELECT`, `SHOW TABLES`, and `DESCRIBE TABLE` retain
their retry policy. Other writes, scripts, unknown plans, and missing
or unrecognized JVM stacks are not evidence that a write is safe to repeat.
Neither custom message patterns, exception-type retries, nor `retry_all` override
that decision. This session-mode check is not a change to Livy transport retries.

While a `streaming_table` model awaits its run, a `metadata_error` status row whose
failure matches a pattern is treated as a transient catalog read. The adapter keeps
polling with the same backoff until `statement_timeout`; any other failure still
fails the model.

---
[Home](../README.md) > [Documentation](./README.md)
