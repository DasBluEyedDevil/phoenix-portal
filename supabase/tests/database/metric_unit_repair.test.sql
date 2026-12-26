-- Issue #552: private.repair_metric_units / clamp_velocity_loss /
-- rollback_metric_repair, defined by 20261226090000_metric_unit_repair.sql.
-- Calls the real functions. Counts are compared with a baseline, so other rows
-- in the database do not matter.
BEGIN;
CREATE EXTENSION IF NOT EXISTS pgtap WITH SCHEMA extensions;
SET LOCAL search_path = public, extensions;
SELECT plan(39);

INSERT INTO auth.users (id, email) VALUES
  ('55200000-0000-4000-8000-000000000001', 'metric-552@example.invalid');

CREATE TEMP TABLE inv_before AS SELECT * FROM private.metric_unit_inventory();

-- s1 legacy, s2 corrected, s3 unknown (looks legacy: old and tiny), s4 legacy
-- without a velocity. client_updated_at and updated_at are fixed in the past.
INSERT INTO public.workout_sessions
  (id, user_id, started_at, avg_velocity_mps, velocity_loss_pct, peak_force_n,
   heaviest_lift_kg, metric_unit_version, client_updated_at, updated_at)
SELECT ('55210000-0000-4000-8000-00000000000' || n)::uuid,
       '55200000-0000-4000-8000-000000000001', '2024-01-01', v, loss, 900, 40, m,
       '2026-01-01', '2026-01-01'
FROM (VALUES (1, 0.12345679::real, -12.3456789::real, 1), (2, 0.7, 25, 2), (3, 0.07, 140, NULL),
             (4, NULL, NULL, 1)) AS s(n, v, loss, m);
INSERT INTO public.exercises (id, session_id, user_id, name, muscle_group, order_index)
SELECT ('55220000-0000-4000-8000-00000000000' || n)::uuid,
       ('55210000-0000-4000-8000-00000000000' || n)::uuid,
       '55200000-0000-4000-8000-000000000001', 'Row', 'Back', 0 FROM generate_series(1, 3) n;
INSERT INTO public.sets (id, exercise_id, user_id, set_number, actual_reps, weight_kg)
SELECT ('55230000-0000-4000-8000-00000000000' || n)::uuid,
       ('55220000-0000-4000-8000-00000000000' || n)::uuid,
       '55200000-0000-4000-8000-000000000001', 1, 1, 20 FROM generate_series(1, 3) n;

-- All reps sit in the UNKNOWN session s3: a parent proves nothing about them.
-- r1 legacy + paired power, r2 legacy + unavailable power, r3 legacy + power of
-- unknown method, r4 corrected, r5 unknown.
INSERT INTO public.rep_summaries
  (id, set_id, user_id, rep_number, mean_velocity_mps, peak_velocity_mps, rom_mm,
   mean_force_n, asymmetry_pct, tut_ms, power_method, power_watts, peak_power_watts, metric_unit_version)
SELECT ('55240000-0000-4000-8000-00000000000' || n)::uuid,
       '55230000-0000-4000-8000-000000000003', '55200000-0000-4000-8000-000000000001',
       n, 0.05, 0.09, 41.7, 200, 4, 2500, method, w, pw, m
FROM (VALUES (1, 'PAIRED_CABLE_WORK_V1', 11, 15, 1), (2, 'UNAVAILABLE', NULL, NULL, 1),
             (3, 'LEGACY_UNKNOWN_V0', 11, 15, 1), (4, 'PAIRED_CABLE_WORK_V1', 11, 15, 2),
             (5, 'PAIRED_CABLE_WORK_V1', 11, 15, NULL)) AS r(n, method, w, pw, m);

-- One set mixing legacy, corrected and unknown samples; a legacy sample
-- without a position; and an all-unknown set.
INSERT INTO public.rep_telemetry
  (id, set_id, user_id, timestamp_ms, force_n, velocity_mps, position_mm, cable, metric_unit_version)
SELECT ('55250000-0000-4000-8000-00000000000' || n)::uuid,
       ('55230000-0000-4000-8000-00000000000' || CASE WHEN n = 5 THEN 1 ELSE 3 END)::uuid,
       '55200000-0000-4000-8000-000000000001', n, 100, -0.05, p, 'A', m
FROM (VALUES (1, 5, 1), (2, 5, 2), (3, 5, NULL), (4, NULL, 1), (5, 5, NULL)) AS t(n, p, m);

INSERT INTO public.vbt_assessments (user_id, exercise_id, estimated_1rm_kg, load_velocity_data, created_at)
SELECT '55200000-0000-4000-8000-000000000001', id, 100,
       '[{"loadKg":40,"meanVelocityMs":0.05},{"loadKg":60,"meanVelocityMs":0.03}]', '2024-01-01'
FROM public.exercise_catalog LIMIT 1;

-- Everything the repair must not touch, plus everything it may.
CREATE TEMP VIEW state AS
  SELECT 's' || right(id::text, 1) AS k,
         -- float8 shows every bit of a real; the hosted extra_float_digits hides some.
         jsonb_build_array(avg_velocity_mps::float8, metric_unit_version) AS metrics,
         jsonb_build_array(peak_force_n, heaviest_lift_kg, started_at, client_updated_at) AS other
    FROM public.workout_sessions WHERE user_id = '55200000-0000-4000-8000-000000000001'
  UNION ALL
  SELECT 'r' || right(id::text, 1),
         jsonb_build_array(mean_velocity_mps, peak_velocity_mps, rom_mm, power_watts, peak_power_watts, metric_unit_version),
         jsonb_build_array(mean_force_n, asymmetry_pct, tut_ms, power_method, set_id)
    FROM public.rep_summaries WHERE user_id = '55200000-0000-4000-8000-000000000001'
  UNION ALL
  SELECT 't' || right(id::text, 1),
         jsonb_build_array(velocity_mps, position_mm, metric_unit_version),
         jsonb_build_array(force_n, timestamp_ms, cable, set_id)
    FROM public.rep_telemetry WHERE user_id = '55200000-0000-4000-8000-000000000001'
  UNION ALL
  SELECT 'a', load_velocity_data, to_jsonb(estimated_1rm_kg)
    FROM public.vbt_assessments WHERE user_id = '55200000-0000-4000-8000-000000000001';
CREATE TEMP TABLE original AS SELECT * FROM state;

-- ---------------------------------------------------------------------------
-- Dry run
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE dry AS SELECT private.repair_metric_units() AS result;
SELECT is((SELECT result->>'applied' FROM dry), 'false', 'the default call is a dry run');
SELECT is((SELECT jsonb_array_length(result->'inventory') FROM dry),
  (SELECT count(*)::int FROM private.metric_unit_inventory()), 'the dry run reports the whole inventory');
SELECT is_empty('SELECT * FROM state EXCEPT SELECT * FROM original', 'the dry run writes no metric');
SELECT is((SELECT count(*)::int FROM private.metric_repair_ledger), 0, 'the dry run writes no ledger row');

SELECT results_eq(
  $$ SELECT i.source_table, i.field, i.proven_legacy - b.proven_legacy, i.corrected - b.corrected,
            i.ambiguous - b.ambiguous, i.unavailable - b.unavailable
       FROM private.metric_unit_inventory() i JOIN inv_before b USING (source_table, field)
      WHERE (i.proven_legacy, i.corrected, i.ambiguous, i.unavailable)
        IS DISTINCT FROM (b.proven_legacy, b.corrected, b.ambiguous, b.unavailable)
      ORDER BY i.source_table COLLATE "C", i.field COLLATE "C" $$,
  $$ VALUES
    ('rep_summaries', 'mean_velocity_mps', 3::bigint, 1::bigint, 1::bigint, 0::bigint),
    ('rep_summaries', 'peak_power_watts', 1, 1, 2, 1),
    ('rep_summaries', 'peak_velocity_mps', 3, 1, 1, 0),
    ('rep_summaries', 'power_watts', 1, 1, 2, 1),
    ('rep_summaries', 'rom_mm', 3, 1, 1, 0),
    ('set_telemetry', 'position_mm', 1, 1, 2, 1),
    ('set_telemetry', 'velocity_mps', 2, 1, 2, 0),
    ('vbt_assessments', 'load_velocity_data[].meanVelocityMs', 0, 0, 2, 0),
    ('workout_sessions', 'avg_velocity_mps', 1, 1, 1, 1) $$,
  'the inventory separates legacy, corrected, ambiguous and unavailable values');
SELECT is((SELECT string_agg(DISTINCT source_table, ' ' ORDER BY source_table) FROM private.metric_unit_inventory()),
  'exercise_signatures rep_summaries rep_telemetry_legacy session_phase_statistics set_telemetry vbt_assessments workout_sessions',
  'the inventory covers every table holding a scaled field, including those without a marker');

-- ---------------------------------------------------------------------------
-- Repair, twice
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE run1 AS SELECT private.repair_metric_units(true) AS result;
SELECT is((SELECT result->'repaired' FROM run1),
  '{"workout_sessions":2,"rep_summaries":3,"telemetry_samples":2}'::jsonb, 'only the proven legacy rows are repaired');
CREATE TEMP TABLE repaired AS SELECT * FROM state;
SELECT is((SELECT metrics FROM state WHERE k = 's1'), jsonb_build_array(1.2345679::real::float8, 2),
  'legacy session velocity x10, to the digit mobile-sync-push stores for the same value');
SELECT is((SELECT metrics FROM state WHERE k = 's4'), '[null, 2]', 'a null velocity stays null');
SELECT is((SELECT metrics FROM state WHERE k = 'r1'), '[0.5, 0.9, 417, 110, 150, 2]', 'legacy rep x10, with paired power');
SELECT is((SELECT metrics FROM state WHERE k = 'r2'), '[0.5, 0.9, 417, null, null, 2]', 'unavailable power stays null');
SELECT is((SELECT metrics FROM state WHERE k = 'r3'), '[0.5, 0.9, 417, 11, 15, 2]', 'power of unknown method is not scaled');
SELECT is((SELECT metrics FROM state WHERE k = 't1'), '[-0.5, 50, 2]', 'legacy sample x10, sign kept');
SELECT is((SELECT metrics FROM state WHERE k = 't4'), '[-0.5, null, 2]', 'a null position stays null');
SELECT is_empty(
  $$ SELECT k, metrics FROM state WHERE k IN ('s2','s3','r4','r5','t2','t3','t5','a')
     EXCEPT SELECT k, metrics FROM original $$,
  'corrected and unknown rows keep their values, beside legacy rows or not');
SELECT is_empty('SELECT k, other FROM state EXCEPT SELECT k, other FROM original',
  'loads, forces, percentages, timestamps and the LWW clock do not change');
SELECT ok((SELECT bool_and(updated_at > '2026-01-01') FROM public.workout_sessions
    WHERE id IN ('55210000-0000-4000-8000-000000000001', '55210000-0000-4000-8000-000000000003')),
  'the pull cursor moves for a repaired session and for the parent of a repaired rep');
SELECT is((SELECT updated_at FROM public.workout_sessions WHERE id = '55210000-0000-4000-8000-000000000002'),
  '2026-01-01'::timestamptz, 'a session with nothing repaired is not redelivered');

CREATE TEMP TABLE run2 AS SELECT private.repair_metric_units(true) AS result;
SELECT is((SELECT result->'repaired' FROM run2),
  '{"workout_sessions":0,"rep_summaries":0,"telemetry_samples":0}'::jsonb, 'a second run repairs nothing');
SELECT is((SELECT result->>'run_id' FROM run2), NULL, 'an empty run leaves no ledger run');
SELECT is_empty('SELECT * FROM state EXCEPT SELECT * FROM repaired', 'a second run changes no value');

-- ---------------------------------------------------------------------------
-- Velocity loss, separately
-- ---------------------------------------------------------------------------
SELECT is((SELECT array_agg(velocity_loss_pct ORDER BY id) FROM public.workout_sessions
  WHERE user_id = '55200000-0000-4000-8000-000000000001'), ARRAY[-12.3456789, 25, 140, NULL]::real[],
  'the unit repair does not touch velocity loss');
SELECT is((SELECT private.clamp_velocity_loss()->>'applied'), 'false', 'the clamp is a dry run by default');
CREATE TEMP TABLE loss1 AS SELECT private.clamp_velocity_loss(true) AS result;
SELECT is((SELECT array_agg(velocity_loss_pct ORDER BY id) FROM public.workout_sessions
  WHERE user_id = '55200000-0000-4000-8000-000000000001'), ARRAY[0, 25, 100, NULL]::real[],
  'loss is bounded for legacy and unknown rows; valid and null loss are kept');
SELECT is_empty('SELECT * FROM state EXCEPT SELECT * FROM repaired', 'the clamp scales nothing');
SELECT is((SELECT private.clamp_velocity_loss(true)->>'clamped'), '0', 'a second clamp changes nothing');

-- ---------------------------------------------------------------------------
-- Rollback
-- ---------------------------------------------------------------------------
-- A newer write to r2 must survive the rollback of the older repair.
UPDATE public.rep_summaries SET rom_mm = 500 WHERE id = '55240000-0000-4000-8000-000000000002';
CREATE TEMP TABLE undo AS
  SELECT private.rollback_metric_repair((SELECT (result->>'run_id')::bigint FROM run1)) AS result;
SELECT is((SELECT result FROM undo), jsonb_build_object('run_id', (SELECT result->'run_id' FROM run1),
  'restored', 5, 'skipped', 1), 'rollback restores the run and reports the row it must not overwrite');
SELECT is_empty($$ SELECT * FROM state WHERE k <> 'r2' EXCEPT SELECT * FROM original $$,
  'rollback restores the exact original values and markers');
SELECT is((SELECT metrics FROM state WHERE k = 'r2'), '[0.5, 0.9, 500, null, null, 2]', 'the newer write is kept');
SELECT is((SELECT velocity_loss_pct FROM public.workout_sessions WHERE id = '55210000-0000-4000-8000-000000000001'),
  0::real, 'rolling back units leaves the loss clamp in place');
SELECT lives_ok($$ SELECT private.rollback_metric_repair((SELECT (result->>'run_id')::bigint FROM loss1)) $$,
  'the clamp rolls back on its own');
SELECT is((SELECT array_agg(velocity_loss_pct ORDER BY id) FROM public.workout_sessions
  WHERE user_id = '55200000-0000-4000-8000-000000000001'), ARRAY[-12.3456789, 25, 140, NULL]::real[], 'loss is restored');

SELECT is((SELECT count(*)::int FROM pg_proc p CROSS JOIN LATERAL unnest(p.proconfig) c
   WHERE p.oid IN ('private.repair_metric_units(boolean)'::regprocedure, 'private.clamp_velocity_loss(boolean)'::regprocedure,
                   'private.rollback_metric_repair(bigint)'::regprocedure)
     AND c LIKE 'lock_timeout=%' AND split_part(c, '=', 2)::interval > '0'
     AND split_part(c, '=', 2)::interval < current_setting('deadlock_timeout')::interval), 3,
  'every writer gives up its lock wait before a deadlock could cancel a push');
SELECT throws_ok('SELECT private.rollback_metric_repair(-1)', 'P0002', NULL, 'an unknown run is an error');

-- Repairing after a rollback gives the same values as the first repair.
DO $$ BEGIN PERFORM private.repair_metric_units(true); END $$;
SELECT is_empty($$ SELECT * FROM state WHERE k <> 'r2' EXCEPT SELECT * FROM repaired $$, 'the repair can be repeated after a rollback');

-- A newer push that stores the same number as the clamp is still a newer write.
CREATE TEMP TABLE loss2 AS SELECT private.clamp_velocity_loss(true) AS result;
DO $$ BEGIN PERFORM public.upsert_workout_session_lww(jsonb_build_array(jsonb_build_object(
  'id', '55210000-0000-4000-8000-000000000001', 'user_id', '55200000-0000-4000-8000-000000000001',
  'started_at', '2024-01-01', 'velocity_loss_pct', 0, 'client_updated_at', '2026-06-01',
  'child_write_token', '55260000-0000-4000-8000-000000000001'))); END $$;
SELECT is((SELECT private.rollback_metric_repair((result->>'run_id')::bigint) - 'run_id' FROM loss2),
  '{"restored":1,"skipped":1}'::jsonb, 'a push that stored the same loss is skipped');
SELECT is((SELECT array_agg(velocity_loss_pct ORDER BY id) FROM public.workout_sessions
  WHERE user_id = '55200000-0000-4000-8000-000000000001'), ARRAY[0, 25, 140, NULL]::real[],
  'the pushed loss is kept and the other session is restored');

-- ---------------------------------------------------------------------------
-- Ledger privacy
-- ---------------------------------------------------------------------------
SELECT is_empty($$
  SELECT r, f FROM unnest(ARRAY['anon','authenticated','service_role']) r,
    unnest(ARRAY['private.metric_unit_inventory()', 'private.repair_metric_units(boolean)',
      'private.clamp_velocity_loss(boolean)', 'private.rollback_metric_repair(bigint)']) f
   WHERE has_function_privilege(r, f, 'execute')
  UNION ALL
  SELECT r, t FROM unnest(ARRAY['anon','authenticated','service_role']) r,
    unnest(ARRAY['private.metric_repair_runs', 'private.metric_repair_ledger']) t
   WHERE has_table_privilege(r, t, 'select,insert,update,delete') $$,
  'only the database owner can run the repair or read its ledger');
DELETE FROM public.workout_sessions WHERE user_id = '55200000-0000-4000-8000-000000000001';
SELECT is((SELECT count(*)::int FROM private.metric_repair_ledger), 0, 'deleting a workout deletes its rollback values');

SELECT * FROM finish();
ROLLBACK;
