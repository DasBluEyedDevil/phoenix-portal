# Metric unit repair (#552)

Repairs stored metrics that are **proven** to be at the legacy scale (1/10 of
their label), and bounds `velocity_loss_pct` to 0-100. The migration
`20261226090000_metric_unit_repair.sql` only installs the functions. Nothing
changes until an operator runs step 4 or 5.

## What counts as proof

Only the row's own `metric_unit_version = 1` (for telemetry, the sample's own
marker). A missing marker, the parent's marker, the row's age and the size of a
value are not proof. Those values are counted as **ambiguous** and never changed.

| Count | Meaning |
|---|---|
| `proven_legacy` | Marked 1. The repair multiplies by 10 and marks the row 2. |
| `corrected` | Marked 2. |
| `ambiguous` | No marker, or watts whose `power_method` is not `PAIRED_CABLE_WORK_V1`. |
| `unavailable` | NULL. Stays NULL. |

## Steps

Run as the database owner. The order matters: an older `mobile-sync-push` still
stores rows marked 1 and negative losses.

1. Before the migration, take the counts (read-only):
   `supabase/scripts/preview_metric_units.sql` and `preview_velocity_loss.sql`.
2. Apply the migration, then deploy `mobile-sync-push`.
3. Dry run. Nothing is written:

   ```sql
   SELECT private.repair_metric_units();
   SELECT private.clamp_velocity_loss();
   ```
4. If `proven_legacy` is above 0, repair the units. Keep the returned `run_id`:

   ```sql
   SELECT private.repair_metric_units(true);
   ```
5. If `below_0` or `above_100` is above 0, bound the losses. This is a separate
   run with its own `run_id`:

   ```sql
   SELECT private.clamp_velocity_loss(true);
   ```
6. Repeat step 3. `proven_legacy`, `below_0` and `above_100` must be 0.

Both functions can be run again at any time; a run with nothing to do returns
`run_id: null`. Each run is one transaction, so an error changes nothing: run it
again. `canceling statement due to lock timeout` means a push was writing one of
the same sessions. The repair gives up after 0.5 seconds so that the push does not fail.

Repaired sessions get a new `updated_at`, so phones receive them again on their
next pull and data-sharing webhooks may send them.

## Rollback

```sql
SELECT private.rollback_metric_repair(<run_id>);
```

This restores the exact previous values and markers. A session pushed after the
repair is left alone, even if the push stored the same number, and is counted
under `skipped`.

Runs are in `private.metric_repair_runs`, and values before and after are in
`private.metric_repair_ledger`. Ledger rows are deleted with their workout or
account. When a rollback is no longer wanted, delete the run; its ledger rows go
with it.
