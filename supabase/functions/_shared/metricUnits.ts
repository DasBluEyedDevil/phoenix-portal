/**
 * Metric-unit rules for issue #552 (mobile #1400).
 *
 * `metric_unit_version` describes the row that carries it, and only that row:
 *   1    = legacy: velocity, ROM, position and power are 1/10 of their label
 *   2    = corrected: values are what the label says (m/s, mm, W)
 *   null = unknown. Never scaled, whatever the row's age or magnitude.
 *
 * A row marked 1 is normalized from the INCOMING payload and stored as 2, so
 * retrying the same push stores the same values. Stored values are never an
 * input here. Rows already stored as 1 are repaired by
 * `private.repair_metric_units` (docs/runbooks/metric-unit-repair.md).
 *
 * Loads, forces, timestamps and percentages have no legacy scale.
 */
export type MetricUnitVersion = 1 | 2 | null | undefined;

const LEGACY = 1;
const CORRECTED = 2;
const LEGACY_SCALE = 10;

/**
 * The value in its labelled unit. `toPrecision(15)` drops binary noise
 * (0.07 * 10 = 0.7000000000000001), so the result is the exact decimal shift
 * the database repair computes for the same row.
 */
export function normalizeLegacyMetric<T extends number | null | undefined>(
  value: T,
  marker: MetricUnitVersion,
): T | number {
  if (marker !== LEGACY || typeof value !== 'number') return value;
  return Number((value * LEGACY_SCALE).toPrecision(15));
}

/** The marker to store beside values from `normalizeLegacyMetric`. */
export function storedMetricUnitVersion(marker: MetricUnitVersion): 2 | null {
  return marker === LEGACY || marker === CORRECTED ? CORRECTED : null;
}

/** Bounds a velocity-loss percentage. Independent of the unit marker. */
export function boundVelocityLossPct(value: number | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  return Math.min(100, Math.max(0, value));
}
