export function canDefineProduct(
  direction: "input" | "output",
  elementary: boolean,
  waste: boolean,
  amount: number
): boolean {
  if (elementary) return false;
  if (!Number.isFinite(amount) || amount < 0) return false;

  if (direction === "input") return waste;
  if (direction === "output") return !waste;
  return false;
}

export function defaultProductRole(
  direction: "input" | "output",
  elementary: boolean,
  waste: boolean,
  amount: number,
  hasReferenceOutput: boolean
): { isProduct: boolean; isReferenceProduct: boolean } {
  const isProduct = canDefineProduct(direction, elementary, waste, amount);
  const isReferenceProduct =
    isProduct && direction === "output" && !hasReferenceOutput;

  return { isProduct, isReferenceProduct };
}
