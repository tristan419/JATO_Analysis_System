import { useEffect, useState } from "react";
import { api } from "../api/client";

// These options are for requests and administration, never the user's granted scope.
export function useOrderingBrands(enabled: boolean): { options: string[]; error: string } {
  const [options, setOptions] = useState<string[]>([]);
  const [error, setError] = useState("");
  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    setError("");
    void api.getOrderingBrands(controller.signal).then(result => {
      if (!controller.signal.aborted) setOptions(result);
    }).catch(() => {
      if (!controller.signal.aborted) {
        setOptions([]);
        setError("Unable to load brands. Refresh and try again. / 品牌加载失败，请刷新重试。");
      }
    });
    return () => controller.abort();
  }, [enabled]);
  return { options, error };
}
