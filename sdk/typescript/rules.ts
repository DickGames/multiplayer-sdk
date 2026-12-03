// The compiler enumerates reachable states locally. Keep callbacks pure.
export type Json =
  null | boolean | number | string | Json[] | { [key: string]: Json };
export type Rules<S extends Json> = {
  players: number;
  initial: S;
  view(state: Readonly<S>, seat: number): Record<string, Json>;
  moves(state: Readonly<S>, seat: number): Record<string, S>;
  timeout?(state: Readonly<S>): { afterMs: number; next: S } | null;
  result(state: Readonly<S>): Record<string, Json> | null;
};
export function defineGame<S extends Json>(rules: Rules<S>): Rules<S> {
  return rules;
}
