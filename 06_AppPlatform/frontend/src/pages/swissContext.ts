import weights from "../assets/swiss-canton-weights-2025.json";
import charging from "../assets/swiss-charging.json";
import retail from "../assets/swiss-retail.json";

export const samples = { charging, retail };
export type ContextKey = "population" | "charging" | "retail";
type Entry = { code: string; position: [number, number]; label: string; weight: number };

function sample(rows: (string | number)[][], prefix = ""): Entry[] {
  return rows.map(([x, y, title, code]) => ({
    position: [Number(x), Number(y)], code: String(code), weight: 1,
    label: typeof title === "string" ? prefix + title : "Public charging location",
  }));
}

export const malls = sample(retail.points);
export const districts = sample(retail.districts, "Retail area · ");
export const contextPoints: Record<ContextKey, Entry[]> = {
  population: Object.entries(weights).flatMap(([code, cells]) => cells.map(([x, y, weight]): Entry =>
    ({ code, position: [x, y], label: "", weight }))),
  charging: sample(charging.points),
  retail: [...malls, ...districts],
};
