-- Issue #552: read-only counts, for a database without
-- 20261226090000_metric_unit_repair.sql. Same query as private.metric_unit_inventory()
-- (tests/security/metric-unit-preview.test.ts keeps them identical). Counts only.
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
