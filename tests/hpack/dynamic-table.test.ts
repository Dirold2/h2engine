import { describe, expect, it } from "vitest";
import { HpackDynamicTable, hpackEntrySize } from "../../src/hpack/dynamic-table.js";

describe("HPACK dynamic table", () => {
  it("adds newest entries at index zero", () => {
    const table = new HpackDynamicTable(256);
    table.add({ name: "a", value: "1" });
    table.add({ name: "b", value: "2" });
    expect(table.at(0)).toEqual({ name: "b", value: "2" });
    expect(table.at(1)).toEqual({ name: "a", value: "1" });
  });

  it("accounts for the 32-byte RFC entry overhead", () => {
    expect(hpackEntrySize({ name: "a", value: "b" })).toBe(34);
  });

  it("evicts oldest entries when the table exceeds its maximum size", () => {
    const table = new HpackDynamicTable(70);
    table.add({ name: "a", value: "1" });
    table.add({ name: "b", value: "2" });
    expect(table.length).toBe(2);
    table.add({ name: "c", value: "3" });
    expect(table.entries).toEqual([
      { name: "c", value: "3" },
      { name: "b", value: "2" },
    ]);
    expect(table.size).toBe(68);
  });

  it("clears when an entry cannot fit and when the maximum becomes zero", () => {
    const table = new HpackDynamicTable(64);
    table.add({ name: "name", value: "value" });
    table.add({ name: "x".repeat(40), value: "y" });
    expect(table.length).toBe(0);
    table.add({ name: "a", value: "b" });
    table.setMaxSize(0);
    expect(table.length).toBe(0);
    expect(table.size).toBe(0);
  });
});
