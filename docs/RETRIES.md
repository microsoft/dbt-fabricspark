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

**Without an opt-in, write retries are unchanged.** A timeout during a Delta
post-commit catalog update can mean the data was written even though `spark.sql`
raised an error. If the existing retry policy matches, the adapter can submit
the whole statement again. For a table replacement this can create an extra
Delta version and emit change-feed events for unchanged rows. It can also read
newer source data. A retry is not proof the first write failed.

**Verified replacements (`method: session`).** To opt in on a managed Delta
table model, set `{{ config(materialized='table', file_format='delta', verify_delta_replace=true) }}`.
Ordinary identity partitions (`partition_by`) and change data feed are supported.
The adapter passes a fresh ID in the statement's Delta `userMetadata` option;
it never changes the shared Spark session's commit metadata. Custom options,
locations, clustering, table comments/properties, and existing session commit
metadata are not supported with this option.

For that replacement only, the adapter retries SQL only when Spark's parsed
statement and outer JVM stack prove a transient catalog read during initial
relation resolution, before command execution. These retries need no message
pattern. They use `enable_job_retry`, `job_retry_max_attempts` (including the
first execution), and a randomized wait between half and all of the current
exponential delay, capped by `job_retry_max_wait_seconds`. Fail-fast
cancellation interrupts the wait. A message pattern, exception type or
`retry_all` cannot cause the adapter to repeat an ambiguous opted-in write.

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

While a `streaming_table` model awaits its run, a `metadata_error` status row whose
failure matches a pattern is treated as a transient catalog read. The adapter keeps
polling with the same backoff until `statement_timeout`; any other failure still
fails the model.

---
[Home](../README.md) > [Documentation](./README.md)
