-- Issue #552: repair of stored metric units, and bounds for velocity loss.
--
-- THIS MIGRATION CHANGES NO STORED ROW. It installs owner-only functions that
-- the operator runs after the matching mobile-sync-push is deployed. Until
-- then the old push still stores rows marked 1 and negative losses, so a
-- repair run at migration time would have to be run again anyway. Steps:
-- docs/runbooks/metric-unit-repair.md.
--
--   private.metric_unit_inventory()          counts per table and field
--   private.repair_metric_units(p_apply)     x10 for PROVEN legacy values
--   private.clamp_velocity_loss(p_apply)     bounds loss to 0-100, scales nothing
--   private.rollback_metric_repair(p_run_id) undoes one run of either
--
-- Both writers default to a dry run. Each applied run is one transaction and
-- records the values before and after in private.metric_repair_ledger.
--
-- The only proof of legacy units is the row's (for telemetry, the sample's) own
-- metric_unit_version = 1. A missing marker, a parent's marker, row age and
-- magnitude prove nothing: those rows are counted as ambiguous and left alone.
-- Values and marker change together (1 -> 2), so no row can be scaled twice.
--
-- updated_at advances on repaired sessions (sessions_updated_at trigger), and on
-- the session of a repaired rep, so pulls redeliver the corrected values.
-- client_updated_at, the last-write-wins key, is left alone.
--
-- The writers set extra_float_digits = 1. The hosted default (0) prints a real
-- with 6 digits, so the ledger could not restore the original value exactly.
--
-- They also set lock_timeout below deadlock_timeout (1s). guard_workout_tombstone
-- takes an advisory lock after the row lock here, but before it in a session
-- upsert, so the two can deadlock. The repair must be the one that gives up:
-- it can be run again, while a cancelled push is a failed sync for a user.
--
-- Idempotent DDL; safe to re-run.

BEGIN;

SET LOCAL lock_timeout = '10s';

CREATE TABLE IF NOT EXISTS private.metric_repair_runs (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind text NOT NULL CHECK (kind IN ('units', 'velocity_loss')),
  counts_before jsonb NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now(),
  rolled_back_at timestamptz
);

-- row_id is the session, the rep summary, or the set (for set_telemetry).
-- session_id ties the values to their workout: deleting the workout or the
-- account deletes them here too.
CREATE TABLE IF NOT EXISTS private.metric_repair_ledger (
  run_id bigint NOT NULL REFERENCES private.metric_repair_runs(id) ON DELETE CASCADE,
  source_table text NOT NULL CHECK (source_table IN ('workout_sessions', 'rep_summaries', 'set_telemetry')),
  row_id uuid NOT NULL,
  session_id uuid NOT NULL REFERENCES public.workout_sessions(id) ON DELETE CASCADE,
  before jsonb NOT NULL,
  after jsonb NOT NULL,
  restored_at timestamptz,
  PRIMARY KEY (run_id, source_table, row_id)
);
CREATE INDEX IF NOT EXISTS metric_repair_ledger_session_idx
  ON private.metric_repair_ledger (session_id);

ALTER TABLE private.metric_repair_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE private.metric_repair_ledger ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE private.metric_repair_runs, private.metric_repair_ledger
  FROM PUBLIC, anon, authenticated, service_role;

-- ---------------------------------------------------------------------------
-- Counts. supabase/scripts/preview_metric_units.sql is the same query, for a
-- database without this migration; a test keeps the two identical.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION private.metric_unit_inventory()
RETURNS TABLE (
  source_table text, field text,
  proven_legacy bigint, corrected bigint, ambiguous bigint, unavailable bigint
)
LANGUAGE sql STABLE SECURITY INVOKER SET search_path = '' AS $inventory$
  WITH stored_values AS (
    SELECT 'workout_sessions' AS source_table, 'avg_velocity_mps' AS field,
           s.avg_velocity_mps IS NOT NULL AS has_value, s.metric_unit_version AS marker
      FROM public.workout_sessions s
    UNION ALL
    SELECT 'rep_summaries', f.field, f.has_value, f.marker
      FROM public.rep_summaries r
      CROSS JOIN LATERAL (VALUES
        ('mean_velocity_mps', r.mean_velocity_mps IS NOT NULL, r.metric_unit_version),
        ('peak_velocity_mps', r.peak_velocity_mps IS NOT NULL, r.metric_unit_version),
        ('rom_mm', r.rom_mm IS NOT NULL, r.metric_unit_version),
        -- Watts of an unknown method have no known scale, whatever the marker.
        ('power_watts', r.power_watts IS NOT NULL,
          CASE WHEN r.power_method = 'PAIRED_CABLE_WORK_V1' THEN r.metric_unit_version END),
        ('peak_power_watts', r.peak_power_watts IS NOT NULL,
          CASE WHEN r.power_method = 'PAIRED_CABLE_WORK_V1' THEN r.metric_unit_version END)
      ) AS f(field, has_value, marker)
    UNION ALL
    SELECT 'set_telemetry', f.field, f.has_value, u.marker
      FROM public.set_telemetry t
      CROSS JOIN LATERAL unnest(t.velocity_mps, t.position_mm, t.metric_unit_versions) AS u(vel, pos, marker)
      CROSS JOIN LATERAL (VALUES
        ('velocity_mps', u.vel IS NOT NULL), ('position_mm', u.pos IS NOT NULL)
      ) AS f(field, has_value)
    UNION ALL
    -- The sources below have no marker column, so no value in them is proven.
    SELECT 'rep_telemetry_legacy', f.field, f.has_value, NULL::smallint
      FROM public.rep_telemetry_legacy l
      CROSS JOIN LATERAL (VALUES
        ('velocity_mps', l.velocity_mps IS NOT NULL), ('position_mm', l.position_mm IS NOT NULL)
      ) AS f(field, has_value)
    UNION ALL
    SELECT 'session_phase_statistics', f.field, f.has_value, NULL::smallint
      FROM public.session_phase_statistics p
      CROSS JOIN LATERAL (VALUES
        ('concentric_vel_avg', p.concentric_vel_avg IS NOT NULL),
        ('concentric_vel_max', p.concentric_vel_max IS NOT NULL),
        ('concentric_watt_avg', p.concentric_watt_avg IS NOT NULL),
        ('concentric_watt_max', p.concentric_watt_max IS NOT NULL),
        ('eccentric_vel_avg', p.eccentric_vel_avg IS NOT NULL),
        ('eccentric_vel_max', p.eccentric_vel_max IS NOT NULL),
        ('eccentric_watt_avg', p.eccentric_watt_avg IS NOT NULL),
        ('eccentric_watt_max', p.eccentric_watt_max IS NOT NULL)
      ) AS f(field, has_value)
    UNION ALL
    SELECT 'exercise_signatures', 'rom_mm', e.rom_mm IS NOT NULL, NULL::smallint
      FROM public.exercise_signatures e
    UNION ALL
    -- One value per assessment point; its loadKg is a load and is never scaled.
    SELECT 'vbt_assessments', 'load_velocity_data[].meanVelocityMs',
           point.value ->> 'meanVelocityMs' IS NOT NULL, NULL::smallint
      FROM public.vbt_assessments a
      LEFT JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(a.load_velocity_data) = 'array' THEN a.load_velocity_data ELSE '[]' END
      ) AS point ON true
  ), fields(source_table, field) AS (VALUES
    ('exercise_signatures', 'rom_mm'),
    ('rep_summaries', 'mean_velocity_mps'), ('rep_summaries', 'peak_velocity_mps'),
    ('rep_summaries', 'rom_mm'),
    ('rep_summaries', 'power_watts'), ('rep_summaries', 'peak_power_watts'),
    ('rep_telemetry_legacy', 'velocity_mps'), ('rep_telemetry_legacy', 'position_mm'),
    ('session_phase_statistics', 'concentric_vel_avg'), ('session_phase_statistics', 'concentric_vel_max'),
    ('session_phase_statistics', 'concentric_watt_avg'), ('session_phase_statistics', 'concentric_watt_max'),
    ('session_phase_statistics', 'eccentric_vel_avg'), ('session_phase_statistics', 'eccentric_vel_max'),
    ('session_phase_statistics', 'eccentric_watt_avg'), ('session_phase_statistics', 'eccentric_watt_max'),
    ('set_telemetry', 'velocity_mps'), ('set_telemetry', 'position_mm'),
    ('vbt_assessments', 'load_velocity_data[].meanVelocityMs'),
    ('workout_sessions', 'avg_velocity_mps')
  )
  SELECT source_table, field,
         count(*) FILTER (WHERE v.has_value AND v.marker = 1) AS proven_legacy,
         count(*) FILTER (WHERE v.has_value AND v.marker = 2) AS corrected,
         count(*) FILTER (WHERE v.has_value AND v.marker IS NULL) AS ambiguous,
         count(*) FILTER (WHERE NOT v.has_value) AS unavailable
    FROM fields LEFT JOIN stored_values v USING (source_table, field)
   GROUP BY source_table, field
   ORDER BY source_table, field;
$inventory$;

CREATE OR REPLACE FUNCTION private.velocity_loss_inventory()
RETURNS TABLE (below_0 bigint, above_100 bigint, in_range bigint, not_a_number bigint, unavailable bigint)
LANGUAGE sql STABLE SECURITY INVOKER SET search_path = '' AS $inventory$
  SELECT count(*) FILTER (WHERE velocity_loss_pct < 0) AS below_0,
         count(*) FILTER (WHERE velocity_loss_pct > 100 AND velocity_loss_pct <> 'NaN') AS above_100,
         count(*) FILTER (WHERE velocity_loss_pct BETWEEN 0 AND 100) AS in_range,
         count(*) FILTER (WHERE velocity_loss_pct = 'NaN') AS not_a_number,
         count(*) FILTER (WHERE velocity_loss_pct IS NULL) AS unavailable
    FROM public.workout_sessions;
$inventory$;

-- ---------------------------------------------------------------------------
-- Unit repair
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION private.repair_metric_units(p_apply boolean DEFAULT false)
RETURNS jsonb
LANGUAGE plpgsql SECURITY INVOKER SET search_path = '' SET extra_float_digits = 1
SET lock_timeout = '500ms' AS $$
DECLARE
  v_inventory jsonb;
  v_run bigint;
  v_sessions integer;
  v_reps integer;
  v_samples integer;
BEGIN
  IF p_apply THEN
    -- One repair at a time. Then lock the parents first, in id order, as
    -- replace_session_children does, so a concurrent push waits or goes first.
    PERFORM pg_advisory_xact_lock(hashtextextended('private.metric_repair', 0));
    PERFORM 1 FROM public.workout_sessions w
     WHERE w.metric_unit_version = 1
        OR w.id IN (
          SELECT e.session_id
            FROM public.exercises e JOIN public.sets s ON s.exercise_id = e.id
           WHERE EXISTS (SELECT 1 FROM public.rep_summaries r
                          WHERE r.set_id = s.id AND r.metric_unit_version = 1)
              OR EXISTS (SELECT 1 FROM public.set_telemetry t
                          WHERE t.set_id = s.id AND 1 = ANY (t.metric_unit_versions)))
     ORDER BY w.id FOR UPDATE;
  END IF;

  SELECT jsonb_agg(to_jsonb(i)) INTO v_inventory FROM private.metric_unit_inventory() i;
  IF NOT p_apply THEN
    RETURN jsonb_build_object('applied', false, 'inventory', v_inventory);
  END IF;

  INSERT INTO private.metric_repair_runs (kind, counts_before)
    VALUES ('units', v_inventory) RETURNING id INTO v_run;

  -- real goes through text: a direct real -> numeric cast always keeps only 6
  -- digits, and mobile-sync-push scales the full decimal.
  WITH src AS (
    SELECT s.id, s.avg_velocity_mps FROM public.workout_sessions s
     WHERE s.metric_unit_version = 1 FOR UPDATE
  ), upd AS (
    UPDATE public.workout_sessions w
       SET avg_velocity_mps = (src.avg_velocity_mps::text::numeric * 10)::real,
           metric_unit_version = 2
      FROM src WHERE w.id = src.id
    RETURNING w.id,
      jsonb_build_object('avg_velocity_mps', src.avg_velocity_mps, 'metric_unit_version', 1) AS before,
      jsonb_build_object('avg_velocity_mps', w.avg_velocity_mps, 'metric_unit_version', w.metric_unit_version,
        'child_write_token', w.child_write_token) AS after
  )
  INSERT INTO private.metric_repair_ledger (run_id, source_table, row_id, session_id, before, after)
    SELECT v_run, 'workout_sessions', upd.id, upd.id, upd.before, upd.after FROM upd;
  GET DIAGNOSTICS v_sessions = ROW_COUNT;

  WITH src AS (
    SELECT r.id, e.session_id, r.mean_velocity_mps, r.peak_velocity_mps, r.rom_mm,
           r.power_watts, r.peak_power_watts,
           CASE WHEN r.power_method = 'PAIRED_CABLE_WORK_V1' THEN 10 ELSE 1 END AS power_scale
      FROM public.rep_summaries r
      JOIN public.sets s ON s.id = r.set_id
      JOIN public.exercises e ON e.id = s.exercise_id
     WHERE r.metric_unit_version = 1 FOR UPDATE OF r
  ), upd AS (
    UPDATE public.rep_summaries r
       SET mean_velocity_mps = src.mean_velocity_mps * 10,
           peak_velocity_mps = src.peak_velocity_mps * 10,
           rom_mm = src.rom_mm * 10,
           power_watts = src.power_watts * src.power_scale,
           peak_power_watts = src.peak_power_watts * src.power_scale,
           metric_unit_version = 2
      FROM src WHERE r.id = src.id
    RETURNING r.id, src.session_id,
      jsonb_build_object('mean_velocity_mps', src.mean_velocity_mps, 'peak_velocity_mps', src.peak_velocity_mps,
        'rom_mm', src.rom_mm, 'power_watts', src.power_watts, 'peak_power_watts', src.peak_power_watts,
        'metric_unit_version', 1) AS before,
      jsonb_build_object('mean_velocity_mps', r.mean_velocity_mps, 'peak_velocity_mps', r.peak_velocity_mps,
        'rom_mm', r.rom_mm, 'power_watts', r.power_watts, 'peak_power_watts', r.peak_power_watts,
        'metric_unit_version', r.metric_unit_version) AS after
  )
  INSERT INTO private.metric_repair_ledger (run_id, source_table, row_id, session_id, before, after)
    SELECT v_run, 'rep_summaries', upd.id, upd.session_id, upd.before, upd.after FROM upd;
  GET DIAGNOSTICS v_reps = ROW_COUNT;

  WITH src AS (
    SELECT t.set_id, e.session_id, t.velocity_mps, t.position_mm, t.metric_unit_versions
      FROM public.set_telemetry t
      JOIN public.sets s ON s.id = t.set_id
      JOIN public.exercises e ON e.id = s.exercise_id
     WHERE 1 = ANY (t.metric_unit_versions) FOR UPDATE OF t
  ), scaled AS (
    SELECT src.*, x.velocities, x.positions, x.versions
      FROM src CROSS JOIN LATERAL (
        SELECT array_agg(CASE WHEN u.marker = 1 THEN u.vel * 10 ELSE u.vel END ORDER BY u.ord) AS velocities,
               array_agg(CASE WHEN u.marker = 1 THEN u.pos * 10 ELSE u.pos END ORDER BY u.ord) AS positions,
               array_agg(CASE WHEN u.marker = 1 THEN 2::smallint ELSE u.marker END ORDER BY u.ord) AS versions
          FROM unnest(src.velocity_mps, src.position_mm, src.metric_unit_versions)
            WITH ORDINALITY AS u(vel, pos, marker, ord)
      ) x
  ), upd AS (
    UPDATE public.set_telemetry t
       SET velocity_mps = scaled.velocities, position_mm = scaled.positions,
           metric_unit_versions = scaled.versions, updated_at = now()
      FROM scaled WHERE t.set_id = scaled.set_id
    RETURNING t.set_id, scaled.session_id,
      jsonb_build_object('velocity_mps', to_jsonb(scaled.velocity_mps), 'position_mm', to_jsonb(scaled.position_mm),
        'metric_unit_versions', to_jsonb(scaled.metric_unit_versions)) AS before,
      jsonb_build_object('velocity_mps', to_jsonb(t.velocity_mps), 'position_mm', to_jsonb(t.position_mm),
        'metric_unit_versions', to_jsonb(t.metric_unit_versions)) AS after
  ), ledger AS (
    INSERT INTO private.metric_repair_ledger (run_id, source_table, row_id, session_id, before, after)
      SELECT v_run, 'set_telemetry', upd.set_id, upd.session_id, upd.before, upd.after FROM upd
    RETURNING before
  )
  SELECT count(*) INTO v_samples
    FROM ledger CROSS JOIN LATERAL jsonb_array_elements_text(ledger.before -> 'metric_unit_versions') AS m(marker)
   WHERE m.marker = '1';

  IF v_sessions + v_reps + v_samples = 0 THEN
    DELETE FROM private.metric_repair_runs WHERE id = v_run;
    v_run := NULL;
  END IF;

  -- Reps are pulled with their session, so its cursor has to move as well.
  UPDATE public.workout_sessions w SET updated_at = now()
   WHERE w.id IN (SELECT l.session_id FROM private.metric_repair_ledger l
                   WHERE l.run_id = v_run AND l.source_table = 'rep_summaries');

  RETURN jsonb_build_object('applied', true, 'run_id', v_run, 'inventory', v_inventory,
    'repaired', jsonb_build_object('workout_sessions', v_sessions, 'rep_summaries', v_reps,
                                   'telemetry_samples', v_samples));
END;
$$;

-- ---------------------------------------------------------------------------
-- Velocity loss
-- ---------------------------------------------------------------------------
-- A percentage has no unit scale, so the marker is irrelevant here. NaN is
-- counted and left alone: it has no nearest bound.
CREATE OR REPLACE FUNCTION private.clamp_velocity_loss(p_apply boolean DEFAULT false)
RETURNS jsonb
LANGUAGE plpgsql SECURITY INVOKER SET search_path = '' SET extra_float_digits = 1
SET lock_timeout = '500ms' AS $$
DECLARE
  v_inventory jsonb;
  v_run bigint;
  v_clamped integer;
BEGIN
  IF p_apply THEN
    PERFORM pg_advisory_xact_lock(hashtextextended('private.metric_repair', 0));
  END IF;
  SELECT to_jsonb(i) INTO v_inventory FROM private.velocity_loss_inventory() i;
  IF NOT p_apply THEN
    RETURN jsonb_build_object('applied', false, 'inventory', v_inventory);
  END IF;

  INSERT INTO private.metric_repair_runs (kind, counts_before)
    VALUES ('velocity_loss', v_inventory) RETURNING id INTO v_run;

  WITH src AS (
    SELECT s.id, s.velocity_loss_pct FROM public.workout_sessions s
     WHERE s.velocity_loss_pct <> 'NaN' AND s.velocity_loss_pct NOT BETWEEN 0 AND 100
     ORDER BY s.id FOR UPDATE
  ), upd AS (
    UPDATE public.workout_sessions w
       SET velocity_loss_pct = CASE WHEN src.velocity_loss_pct < 0 THEN 0 ELSE 100 END
      FROM src WHERE w.id = src.id
    RETURNING w.id,
      jsonb_build_object('velocity_loss_pct', src.velocity_loss_pct) AS before,
      jsonb_build_object('velocity_loss_pct', w.velocity_loss_pct, 'child_write_token', w.child_write_token) AS after
  )
  INSERT INTO private.metric_repair_ledger (run_id, source_table, row_id, session_id, before, after)
    SELECT v_run, 'workout_sessions', upd.id, upd.id, upd.before, upd.after FROM upd;
  GET DIAGNOSTICS v_clamped = ROW_COUNT;

  IF v_clamped = 0 THEN
    DELETE FROM private.metric_repair_runs WHERE id = v_run;
    v_run := NULL;
  END IF;
  RETURN jsonb_build_object('applied', true, 'run_id', v_run, 'inventory', v_inventory, 'clamped', v_clamped);
END;
$$;

-- ---------------------------------------------------------------------------
-- Rollback
-- ---------------------------------------------------------------------------
-- Restores a row only while it still holds exactly what the run wrote. A row
-- written since then (or replaced under a new id) is skipped and counted. For a
-- session that includes child_write_token, which every push replaces: a newer
-- push can store the same number, typically a real loss of 0.
CREATE OR REPLACE FUNCTION private.rollback_metric_repair(p_run_id bigint)
RETURNS jsonb
LANGUAGE plpgsql SECURITY INVOKER SET search_path = '' SET extra_float_digits = 1
SET lock_timeout = '500ms' AS $$
DECLARE
  v_kind text;
  v_restored integer;
  v_skipped integer;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('private.metric_repair', 0));
  SELECT r.kind INTO v_kind FROM private.metric_repair_runs r WHERE r.id = p_run_id;
  IF v_kind IS NULL THEN
    RAISE EXCEPTION 'metric repair run % does not exist', p_run_id USING ERRCODE = 'P0002';
  END IF;
  PERFORM 1 FROM public.workout_sessions w
   WHERE w.id IN (SELECT l.session_id FROM private.metric_repair_ledger l
                   WHERE l.run_id = p_run_id AND l.restored_at IS NULL)
   ORDER BY w.id FOR UPDATE;

  IF v_kind = 'velocity_loss' THEN
    WITH restored AS (
      UPDATE public.workout_sessions w
         SET velocity_loss_pct = (l.before ->> 'velocity_loss_pct')::real
        FROM private.metric_repair_ledger l
       WHERE l.run_id = p_run_id AND l.restored_at IS NULL AND l.row_id = w.id
         AND l.after = jsonb_build_object('velocity_loss_pct', w.velocity_loss_pct,
                                          'child_write_token', w.child_write_token)
      RETURNING w.id
    )
    UPDATE private.metric_repair_ledger l SET restored_at = now()
      FROM restored WHERE l.run_id = p_run_id AND l.row_id = restored.id;
    GET DIAGNOSTICS v_restored = ROW_COUNT;
  ELSE
    WITH sessions AS (
      UPDATE public.workout_sessions w
         SET avg_velocity_mps = (l.before ->> 'avg_velocity_mps')::real,
             metric_unit_version = (l.before ->> 'metric_unit_version')::smallint
        FROM private.metric_repair_ledger l
       WHERE l.run_id = p_run_id AND l.restored_at IS NULL
         AND l.source_table = 'workout_sessions' AND l.row_id = w.id
         AND l.after = jsonb_build_object('avg_velocity_mps', w.avg_velocity_mps,
                                          'metric_unit_version', w.metric_unit_version,
                                          'child_write_token', w.child_write_token)
      RETURNING l.source_table, l.row_id
    ), reps AS (
      UPDATE public.rep_summaries r
         SET mean_velocity_mps = (l.before ->> 'mean_velocity_mps')::numeric,
             peak_velocity_mps = (l.before ->> 'peak_velocity_mps')::numeric,
             rom_mm = (l.before ->> 'rom_mm')::numeric,
             power_watts = (l.before ->> 'power_watts')::numeric,
             peak_power_watts = (l.before ->> 'peak_power_watts')::numeric,
             metric_unit_version = (l.before ->> 'metric_unit_version')::smallint
        FROM private.metric_repair_ledger l
       WHERE l.run_id = p_run_id AND l.restored_at IS NULL
         AND l.source_table = 'rep_summaries' AND l.row_id = r.id
         AND l.after = jsonb_build_object('mean_velocity_mps', r.mean_velocity_mps,
           'peak_velocity_mps', r.peak_velocity_mps, 'rom_mm', r.rom_mm, 'power_watts', r.power_watts,
           'peak_power_watts', r.peak_power_watts, 'metric_unit_version', r.metric_unit_version)
      RETURNING l.source_table, l.row_id
    ), telemetry AS (
      UPDATE public.set_telemetry t
         SET velocity_mps = ARRAY(SELECT x.v::numeric FROM jsonb_array_elements_text(l.before -> 'velocity_mps')
                                    WITH ORDINALITY AS x(v, ord) ORDER BY x.ord),
             position_mm = ARRAY(SELECT x.v::numeric FROM jsonb_array_elements_text(l.before -> 'position_mm')
                                    WITH ORDINALITY AS x(v, ord) ORDER BY x.ord),
             metric_unit_versions = ARRAY(SELECT x.v::smallint
                                    FROM jsonb_array_elements_text(l.before -> 'metric_unit_versions')
                                    WITH ORDINALITY AS x(v, ord) ORDER BY x.ord),
             updated_at = now()
        FROM private.metric_repair_ledger l
       WHERE l.run_id = p_run_id AND l.restored_at IS NULL
         AND l.source_table = 'set_telemetry' AND l.row_id = t.set_id
         AND l.after = jsonb_build_object('velocity_mps', to_jsonb(t.velocity_mps),
           'position_mm', to_jsonb(t.position_mm), 'metric_unit_versions', to_jsonb(t.metric_unit_versions))
      RETURNING l.source_table, l.row_id
    ), restored AS (
      SELECT * FROM sessions UNION ALL SELECT * FROM reps UNION ALL SELECT * FROM telemetry
    )
    UPDATE private.metric_repair_ledger l SET restored_at = now()
      FROM restored
     WHERE l.run_id = p_run_id AND l.source_table = restored.source_table AND l.row_id = restored.row_id;
    GET DIAGNOSTICS v_restored = ROW_COUNT;

    UPDATE public.workout_sessions w SET updated_at = now()
     WHERE w.id IN (SELECT l.session_id FROM private.metric_repair_ledger l
                     WHERE l.run_id = p_run_id AND l.source_table = 'rep_summaries' AND l.restored_at = now());
  END IF;

  SELECT count(*) INTO v_skipped FROM private.metric_repair_ledger l
   WHERE l.run_id = p_run_id AND l.restored_at IS NULL;
  UPDATE private.metric_repair_runs r SET rolled_back_at = now() WHERE r.id = p_run_id;
  RETURN jsonb_build_object('run_id', p_run_id, 'restored', v_restored, 'skipped', v_skipped);
END;
$$;

REVOKE ALL ON FUNCTION private.metric_unit_inventory(), private.velocity_loss_inventory(),
  private.repair_metric_units(boolean), private.clamp_velocity_loss(boolean),
  private.rollback_metric_repair(bigint)
  FROM PUBLIC, anon, authenticated, service_role;

COMMIT;
