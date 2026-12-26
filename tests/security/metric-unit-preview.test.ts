/**
 * The operator previews (#552) run before the migration that installs the same
 * counts as functions. If the two queries differ, the dry run on the issue
 * says nothing about what the repair will do.
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const read = (path: string) => readFileSync(join(process.cwd(), path), "utf8");
const migration = read(
	"supabase/migrations/20261226090000_metric_unit_repair.sql",
);

describe("metric unit previews", () => {
	it.each([
		["metric_unit_inventory", "preview_metric_units"],
		["velocity_loss_inventory", "preview_velocity_loss"],
	])("private.%s() and %s.sql are the same query", (fn, script) => {
		const body = migration
			.split(`FUNCTION private.${fn}()\n`)[1]
			?.split("$inventory$")[1]
			?.trim();
		const preview = read(`supabase/scripts/${script}.sql`);
		const query = preview.slice(preview.search(/^ {2}\S/m)).trim();

		expect(body).toMatch(/^(WITH|SELECT)[\s\S]*;$/);
		expect(query).toBe(body);
	});
});
