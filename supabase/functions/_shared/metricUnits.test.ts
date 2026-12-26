import { assertEquals } from "jsr:@std/assert@1";
import {
  boundVelocityLossPct,
  normalizeLegacyMetric,
  storedMetricUnitVersion,
} from "./metricUnits.ts";

Deno.test("only an explicit legacy marker scales a metric", () => {
  assertEquals(normalizeLegacyMetric(0.07, 1), 0.7);
  assertEquals(normalizeLegacyMetric(-0.05, 1), -0.5);
  assertEquals(normalizeLegacyMetric(0, 1), 0);
  for (const marker of [2, null, undefined] as const) {
    assertEquals(normalizeLegacyMetric(0.07, marker), 0.07);
  }
});

Deno.test("an unavailable metric stays unavailable", () => {
  for (const marker of [1, 2, null, undefined] as const) {
    assertEquals(normalizeLegacyMetric(null, marker), null);
    assertEquals(normalizeLegacyMetric(undefined, marker), undefined);
  }
});

Deno.test("scaling a phone Float is the exact decimal shift", () => {
  // Kotlin sends the shortest decimal of a 32-bit Float. The database repair
  // multiplies that same decimal, so both paths must store one value.
  assertEquals(normalizeLegacyMetric(0.12345679, 1), 1.2345679);
  assertEquals(normalizeLegacyMetric(41.7, 1), 417);
});

Deno.test("a normalized row is stored as corrected; unknown stays unknown", () => {
  assertEquals(storedMetricUnitVersion(1), 2);
  assertEquals(storedMetricUnitVersion(2), 2);
  assertEquals(storedMetricUnitVersion(null), null);
  assertEquals(storedMetricUnitVersion(undefined), null);
});

Deno.test("velocity loss is bounded to 0-100 and never invented", () => {
  assertEquals(
    [-12, -0, 0, 37.5, 100, 140].map(boundVelocityLossPct),
    [0, 0, 0, 37.5, 100, 100],
  );
  assertEquals(boundVelocityLossPct(null), null);
  assertEquals(boundVelocityLossPct(undefined), null);
});
