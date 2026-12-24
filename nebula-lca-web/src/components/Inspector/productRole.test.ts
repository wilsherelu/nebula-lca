import { describe, expect, it } from "vitest";
import { canDefineProduct, defaultProductRole } from "./productRole";

describe("inventory product defaults", () => {
  it.each([
    ["input", false, false, false],
    ["input", true, true, false],
    ["output", false, true, true],
    ["output", true, false, false],
  ] as const)("%s waste=%s", (direction, waste, isProduct, isReferenceProduct) => {
    expect(defaultProductRole(direction, false, waste, 0, false)).toEqual({ isProduct, isReferenceProduct });
    expect(defaultProductRole(direction, false, waste, 1, true)).toEqual({ isProduct, isReferenceProduct: false });
    expect(canDefineProduct(direction, true, waste, 1)).toBe(false);
    expect(canDefineProduct(direction, false, waste, -1)).toBe(false);
    expect(canDefineProduct(direction, false, waste, NaN)).toBe(false);
  });
});
