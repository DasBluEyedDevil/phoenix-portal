-- Issue #552: read-only counts, for a database without
-- 20261226090000_metric_unit_repair.sql. Same query as private.velocity_loss_inventory()
-- (tests/security/metric-unit-preview.test.ts keeps them identical). Counts only.
  SELECT count(*) FILTER (WHERE velocity_loss_pct < 0) AS below_0,
         count(*) FILTER (WHERE velocity_loss_pct > 100 AND velocity_loss_pct <> 'NaN') AS above_100,
         count(*) FILTER (WHERE velocity_loss_pct BETWEEN 0 AND 100) AS in_range,
         count(*) FILTER (WHERE velocity_loss_pct = 'NaN') AS not_a_number,
         count(*) FILTER (WHERE velocity_loss_pct IS NULL) AS unavailable
    FROM public.workout_sessions;
