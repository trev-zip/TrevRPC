/** Accepts a value only if its type is exactly `Expected`. */
export function exact<Expected>() {
  return <Actual>(
    _value: Actual,
    ..._mismatch: (<T>() => T extends Actual ? 1 : 2) extends <T>() => T extends Expected ? 1 : 2
      ? []
      : [never]
  ) => {};
}
