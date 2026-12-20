/// <reference types="vite/client" />

declare module "*.cjs" {
  const moduleValue: unknown;
  export default moduleValue;
}

declare module "plotly.js-cartesian-dist-min";

declare module "point-in-polygon" {
  export default function inside(point: [number, number], ring: number[][]): boolean;
}
