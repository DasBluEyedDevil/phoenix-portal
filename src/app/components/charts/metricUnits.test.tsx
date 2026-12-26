/**
 * Known-unit fixtures for #552: one physical set, recorded once by a corrected
 * phone (m/s, mm) and once by a legacy phone (1/10 of both). After the ingest
 * rule the charts and the replay must agree on it.
 */
import { render, screen, within } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { buildReplayPhaseAnalytics } from "@/lib/replay-phase-analytics";
import type { RepSummary, TelemetryPointRow } from "@/schemas/telemetry";
import { normalizeLegacyMetric } from "../../../../supabase/functions/_shared/metricUnits.ts";
import { RomTrend } from "./RomTrend";
import { VelocityProfile } from "./VelocityProfile";

// jsdom has no layout; give both charts a width so they draw.
type SizeProps = { children: (size: { width: number }) => ReactNode };
vi.mock("@visx/responsive", () => ({
	ParentSize: ({ children }: SizeProps) => children({ width: 600 }),
}));
vi.mock("@visx/responsive/lib/components/ParentSize", () => ({
	default: ({ children }: SizeProps) => children({ width: 600 }),
}));

// Mean m/s, peak m/s, ROM mm, and the zone each mean belongs to.
const PHYSICAL_REPS = [
	{ mean: 0.2, peak: 0.3, rom: 417, zone: "GRI" },
	{ mean: 0.25, peak: 0.4, rom: 420, zone: "SLO" },
	{ mean: 0.5, peak: 0.7, rom: 430, zone: "MOD" },
	{ mean: 0.75, peak: 0.9, rom: 440, zone: "FAS" },
	{ mean: 1, peak: 1.2, rom: 450, zone: "EXP" },
];

function repSummaries(convert: (physical: number) => number): RepSummary[] {
	return PHYSICAL_REPS.map(({ mean, peak, rom }, i) => ({
		id: `00000000-0000-4000-8000-00000000000${i}`,
		set_id: "00000000-0000-4000-8000-0000000000aa",
		rep_number: i + 1,
		mean_velocity_mps: convert(mean),
		peak_velocity_mps: convert(peak),
		rom_mm: convert(rom),
		mean_force_n: 200,
		peak_force_n: 300,
		power_watts: null,
		peak_power_watts: null,
		power_method: "UNAVAILABLE",
		tut_ms: 2500,
		left_force_avg: 100,
		right_force_avg: 100,
		asymmetry_pct: 0,
		vbt_zone: "",
	}));
}

const corrected = (physical: number) => physical;
const legacyPhone = (physical: number) =>
	Number((physical / 10).toPrecision(9));
const ingestedLegacy = (physical: number) =>
	normalizeLegacyMetric(legacyPhone(physical), 1);

const SOURCES = [
	["a corrected phone", corrected],
	["a normalized legacy phone", ingestedLegacy],
] as const;

describe.each(SOURCES)("charts of a set from %s", (_source, convert) => {
	it("the velocity chart shows m/s and the matching zones", () => {
		const { container } = render(
			<VelocityProfile repSummaries={repSummaries(convert)} />,
		);
		expect(container.querySelector("[role=img]")).toHaveAccessibleName(
			/Peak velocity: 1\.20 m\/s/,
		);
		const rows = within(screen.getByRole("table")).getAllByRole("row");
		expect(rows[0]).toHaveTextContent("Mean Velocity (m/s)");
		expect(rows.slice(1).map((row) => row.textContent)).toEqual([
			"Rep 10.200.30",
			"Rep 20.250.40",
			"Rep 30.500.70",
			"Rep 40.750.90",
			"Rep 51.001.20",
		]);
		const labels = [...container.querySelectorAll("svg text")].map(
			(node) => node.textContent,
		);
		expect(labels).toContain("Velocity (m/s)");
		expect(labels.filter((label) => /^[A-Z]{3}$/.test(label ?? ""))).toEqual(
			PHYSICAL_REPS.map((rep) => rep.zone),
		);
	});

	it("the ROM chart shows millimetres", () => {
		const { container } = render(
			<RomTrend repSummaries={repSummaries(convert)} />,
		);
		expect(container.querySelector("[role=img]")).toHaveAccessibleName(
			/Average ROM: 431 mm/,
		);
		const rows = within(screen.getByRole("table")).getAllByRole("row");
		expect(rows.map((row) => row.textContent)).toEqual([
			"RepROM (mm)",
			"Rep 1417.0",
			"Rep 2420.0",
			"Rep 3430.0",
			"Rep 4440.0",
			"Rep 5450.0",
		]);
		const labels = [...container.querySelectorAll("svg text")].map(
			(node) => node.textContent,
		);
		expect(labels).toContain("ROM (mm)");
	});

	it.each([
		{ travelMm: 0.9, segments: 0 },
		{ travelMm: 1, segments: 1 },
		{ travelMm: 1.1, segments: 1 },
	])("replay counts $travelMm mm of travel as $segments movement(s)", ({
		travelMm,
		segments,
	}) => {
		const sample = (timestamp_ms: number, mm: number): TelemetryPointRow => ({
			timestamp_ms,
			force_n: 200,
			velocity_mps: convert(0.1),
			position_mm: convert(mm),
			cable: "A",
		});
		const replay = buildReplayPhaseAnalytics({
			telemetry: [sample(0, 0), sample(10, travelMm)],
			repSummaries: [],
			repBoundaries: [],
		});
		expect(replay.segments).toHaveLength(segments);
		if (segments === 1) {
			expect(replay.segments[0]).toMatchObject({
				phase: "concentric",
				deltaMm: travelMm,
				avgVelocityMps: 0.1,
				// 200 N over the travel, in joules.
				energyJ: Number(((200 * travelMm) / 1000).toFixed(2)),
			});
		}
	});
});

it("raw legacy values would misread the same set, so ingest must scale them", () => {
	const { container } = render(
		<VelocityProfile repSummaries={repSummaries(legacyPhone)} />,
	);
	const zones = [...container.querySelectorAll("svg text")]
		.map((node) => node.textContent ?? "")
		.filter((label) => /^[A-Z]{3}$/.test(label));
	expect(new Set(zones)).toEqual(new Set(["GRI"]));
});
