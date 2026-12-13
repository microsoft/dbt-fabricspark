# Transient operation retry

The adapter can retry a failed Spark SQL statement or MLV on-demand refresh when
the error message matches an explicitly configured pattern. This is disabled by
default because `job_retry_on_messages` is empty.

```yaml
job_retry_on_messages:
  - 're:(?s)(?=.*TableMetadataManagerV202405\.alterTable)(?=.*BlobStorageException)(?=.*Status code 503)(?=.*ServerBusy)'
  - 're:(?s)(?=.*MLV_RUNTIME_ERROR)(?=.*Unable to execute the materialized lake view)'
enable_job_retry: true
job_retry_max_attempts: 3
job_retry_initial_wait_seconds: 30
job_retry_max_wait_seconds: 300
```

Patterns are case-sensitive plain substrings unless prefixed with `re:`. Total
attempts include the original execution. Matching failures use capped
exponential backoff; non-matching failures return immediately without retrying.
Use narrow patterns because replaying a non-idempotent SQL statement or API
operation can produce duplicate effects.

## Disabling statement replay in session mode

To surface a failed SQL execution without resubmitting it, set this on the
active output in `profiles.yml`:

```yaml
method: session
session_statement_retries: false
```

This applies to every dbt worker, including column lookups and tagged Delta
replacements. The default is `true`. Connection retries and polling an already
submitted operation are unchanged. `enable_job_retry: false` alone disables
only configured message-pattern retries, not built-in transient-error retries.

## Delta table replacements in session mode

With `method: session`, a `table` model with `file_format: delta` and no custom
`options` tags its `CREATE OR REPLACE TABLE ... AS SELECT` with a unique Delta
`userMetadata` value. Managed tables with identity partitions or Delta liquid
clustering on top-level columns are supported. Tagging is skipped for a location,
comment, table properties, or an unsupported transform. If the adapter requested
a tag but could not prepare it, the statement can still run; only a proven
pre-write catalog failure permits another submission. If the session sets
`spark.databricks.delta.commitInfo.userMetadata`, the commit keeps that value
instead of the tag, so a failure that is not shown to precede the command fails
the model without running the statement again. When a tagged statement fails
with an error that a rule above would retry:

- If the Spark stack shows the failure happened while resolving relations in the
  catalog, before the command ran, the statement is retried as usual. This includes
  `Failed to get database metadata` when the linked socket timeout and the wrapper
  both identify the same top-level OneLake lookup. The message alone is not enough.
- Otherwise the adapter first reads the table's Delta history and catalog
  record, retrying those reads with jittered backoff up to the same attempt limit.
  - The latest commit carries the tag and the catalog matches it: the model
    succeeds without running the statement again. The adapter reads Delta detail
    by the resolved table's physical location and checks its ID, rather than
    asking the catalog to resolve the name again for `DESCRIBE DETAIL`.
    Fabric can add `delta.targetFileSize.adaptive` without listing it in the
    write's operation parameters; the setting must still agree with the catalog.
    For clustered tables, the ordered columns must match the request, commit,
    physical table and catalog. Fabric's own catalog revision fields must agree
    between the resolved and fresh bindings; they do not exempt user properties.
  - No commit carries the tag: the retry continues. If the table is not
    registered, the model fails, because a new table's commit can precede its
    registration at a location the adapter cannot verify.
  - The commit carries the tag but the catalog record is stale: if the analyzed
    query, including views and subqueries, reads only other Delta tables, by
    Delta table ID rather than path, and runs no user-defined code, the adapter
    runs **one** fresh full replacement with a new
    tag. It reads current source data and adds another Delta version and
    change-feed events.
  - A newer commit, unreadable history, a stale catalog after the fresh
    replacement, or a query that cannot safely run again fails the model
    without resubmitting the statement.

The adapter does not lock the table. Another writer or maintenance job that
commits to the target during the run makes verification fail rather than
succeed, so schedule them apart. Statements for which no receipt was requested
keep the configured retry behavior, which can replay a write that already committed.

While a `streaming_table` model awaits its run, a `metadata_error` status row whose
failure matches a pattern is treated as a transient catalog read. The adapter keeps
polling with the same backoff until `statement_timeout`; any other failure still
fails the model.

---
[Home](../README.md) > [Documentation](./README.md)
