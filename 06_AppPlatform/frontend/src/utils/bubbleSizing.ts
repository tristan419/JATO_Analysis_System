const DEFAULT_MAX_DIAMETER = 48;
const DEFAULT_MIN_DIAMETER = 6;

interface LabelPos {
  key: string;
  x: number;
  y: number;
  priority: number;
  sales?: number;
}

export function filterOverlappingLabels(labels: LabelPos[], xRange: number, yRange: number): Set<string> {
  const hidden = new Set<string>();
  if (labels.length <= 1) return hidden;
  const sorted = [...labels].sort((a, b) => b.priority - a.priority || (b.sales ?? 0) - (a.sales ?? 0));
  const placed: Array<{ x: number; y: number }> = [];
  const xThreshold = xRange * 0.022;
  const yThreshold = yRange * 0.028;
  for (const label of sorted) {
    const overlaps = placed.some(
      (p) => Math.abs(p.x - label.x) < xThreshold && Math.abs(p.y - label.y) < yThreshold,
    );
    if (overlaps) {
      hidden.add(label.key);
    } else {
      placed.push({ x: label.x, y: label.y });
    }
  }
  return hidden;
}

export interface BubbleSizingOptions {
  maxDiameter?: number;
  minDiameter?: number;
}

export interface BubbleSizingResult {
  values: number[];
  sizeref: number;
  sizemin: number;
  sizemode: "area";
}

export function buildBubbleSizing(
  input: Array<number | null | undefined>,
  options: BubbleSizingOptions = {},
): BubbleSizingResult {
  const values = input.map((value) => {
    const numeric = Number(value ?? 0);
    return Number.isFinite(numeric) ? Math.max(0, numeric) : 0;
  });
  const maxValue = Math.max(1, ...values);
  const maxDiameter = Math.max(1, options.maxDiameter ?? DEFAULT_MAX_DIAMETER);
  const minDiameter = Math.max(1, options.minDiameter ?? DEFAULT_MIN_DIAMETER);

  return {
    values,
    sizeref: (2 * maxValue) / Math.max(1, maxDiameter * maxDiameter),
    sizemin: minDiameter,
    sizemode: "area",
  };
}
