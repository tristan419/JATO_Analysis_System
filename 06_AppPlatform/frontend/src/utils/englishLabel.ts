import { JATO_COUNTRIES } from "./jatoCountries";

// Translate display values only. Keep the exact JATO keys for filters and requests.
const labels = new Map([
  ["中系", "Chinese"], ["中系2", "Chinese (2)"], ["中国", "China"], ["欧系", "European"],
  ["日系", "Japanese"], ["韩系", "Korean"], ["美系", "American"], ["其他", "Other"], ["未知", "Unknown"],
  ["德系", "German"], ["英系", "British"], ["法系", "French"], ["意系", "Italian"],
  ["动总规整", "Powertrain"], ["动总", "Powertrain"], ["品牌", "Brand"], ["车系", "Model series"],
  ["车型", "Model"], ["国家", "Country"], ["未分类", "Unclassified"], ["全部", "All"],
  ["纯电动", "BEV"], ["插电式混合动力", "PHEV"], ["油电混合", "HEV"], ["汽油", "Petrol"], ["柴油", "Diesel"],
]);
for (const country of JATO_COUNTRIES) labels.set(country.marketScanCountry, country.countryName);

export function englishLabel(value: string): string {
  return labels.get(value) ?? value.replace(/\s*及以上$/, " and above");
}
