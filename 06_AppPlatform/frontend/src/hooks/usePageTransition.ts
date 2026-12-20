import { useLayoutEffect, useRef } from "react";

/** Reveal changed content in place; never hide the previous result behind a fade from zero. */
export function usePageTransition(trigger: string, selector: string, duration = 160): void {
  const previous = useRef(trigger);
  useLayoutEffect(() => {
    if (previous.current === trigger) return;
    previous.current = trigger;
    if (window.matchMedia?.("(prefers-reduced-motion: reduce)").matches) return;

    const animation = document.querySelector(selector)?.animate?.(
      [{ opacity: 0.8 }, { opacity: 1 }],
      { duration, easing: "ease-out" },
    );
    return () => animation?.cancel();
  }, [trigger, selector, duration]);
}
