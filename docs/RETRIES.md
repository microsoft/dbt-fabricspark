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
exponential backoff. A non-matching failure skips this policy but may still
qualify for built-in transient-error retries or the configured `retry_all` fallback.
Use narrow patterns because replaying a non-idempotent SQL statement or API
operation can produce duplicate effects.

## Disabling statement replay in session mode

To surface a failed SQL execution without resubmitting it, set this on the
active output in `profiles.yml`:

```yaml
method: session
session_statement_retries: false
```

This applies to every dbt worker, including column lookups, pre-write catalog
failures, and tagged Delta replacements. The default is `true`. Connection
retries and polling an already submitted operation are unchanged.
This also skips Delta history verification for tagged replacements. A replacement
may report an error even if it committed; check the target table's Delta history
before retrying manually.

`enable_job_retry: false` alone does not disable built-in transient-error retries.

## Catalog failures before a write

A retryable failure gets a separate, larger budget when the adapter can prove
that resubmitting the statement cannot repeat a write:

- In session mode, the Spark stack shows the failure happened while the driver's
  top-level analysis read the OneLake catalog or listed Delta-log metadata,
  before the command ran (see the next section). This includes retryable ABFS
  `listPath` and `getPathStatus` failures through `AzureLogStoreWildfire.listFrom`
  and Delta initial-snapshot loading. A storage error message or `_delta_log`
  URL alone is not proof; data reads, writes, commits and nested command analysis
  do not qualify.
- The statement is `CREATE DATABASE|SCHEMA|NAMESPACE IF NOT EXISTS`, which is
  idempotent.

A failure that only `retry_all` would retry does not get this budget, but it is
still retried without Delta history checks.

```yaml
analysis_retry: true
analysis_retry_max_attempts: 8
analysis_retry_window_seconds: 3600
```

These failures are retried without Delta history checks, with up to
`analysis_retry_max_attempts` total submissions. No retry starts if its delay
would end later than `analysis_retry_window_seconds` after the first such
failure. The window is checked again just before each resubmission, after any
backpressure wait, so a late wake-up never starts a statement outside it.
Statements already running are never cancelled. Delays are jittered between
half of and the full capped exponential delay from
`job_retry_initial_wait_seconds` and `job_retry_max_wait_seconds`.
A statement keeps one attempt count across its failures, so any other failure
keeps its own limit, receipt checks and fail-closed behavior. The two budgets
never add up or multiply. `enable_job_retry: false` or `analysis_retry: false`
disables this path.

Two further controls reduce catalog load; both are on by default:

- `namespace_cache` runs `CREATE ... IF NOT EXISTS` once per namespace per dbt
  invocation. A statement qualifies only if it has no bindings and, apart from
  dbt query comments, it is exactly one such statement with plain or
  backtick-quoted name parts.
  Namespaces are compared by those exact name parts. Concurrent callers wait
  for the running statement and share its outcome unless the cache is cleared
  meanwhile. Failures are not remembered.
  Any `DROP DATABASE|SCHEMA|NAMESPACE` statement or schema-not-found error
  clears the cache, so the next statement runs for real. A `USE` or
  `SET CATALOG|SCHEMA` statement turns the cache off for the rest of the
  invocation.
- `catalog_backpressure` halves the number of statements submitted concurrently
  after each catalog failure of the kinds above, down to
  `catalog_backpressure_min_concurrency` (default 16). The limit doubles, up to
  `threads`, only after `catalog_backpressure_restore_seconds` (default 120)
  without another such failure and at least as many successful statements as
  the current limit. Running statements are never interrupted, and each change
  is logged.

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
  catalog, before the command ran, the statement is retried under the budget above
  (or as usual when `analysis_retry` is off). This includes a `Future timed out`
  catalog metadata wait and `Failed to get database metadata` when the linked
  socket timeout and the wrapper both identify the same top-level OneLake lookup.
  The message alone is not enough.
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
    change-feed events. Like any resubmission, it waits for backpressure and
    does not start after an open pre-write retry window has ended.
  - A newer commit, unreadable history, a stale catalog after the fresh
    replacement or when the window ended before it, or a query that cannot
    safely run again fails the model without resubmitting the statement.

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
