type LoadingSurfaceMode = "banner" | "overlay" | "inline" | "route" | "refresh";

interface LoadingSurfaceProps {
  label: string;
  detail?: string;
  mode?: LoadingSurfaceMode;
  kicker?: string;
  className?: string;
}

export function GridLoadingRows({ label }: { label: string }) {
  return (
    <div className="grid-loading-rows" role="status">
      <span>{label}</span>
    </div>
  );
}

export function LoadingSurface({
  label,
  detail,
  mode = "banner",
  kicker,
  className,
}: LoadingSurfaceProps) {
  if (mode === "route" || mode === "refresh") {
    return (
      <div className={`loading-${mode}`} role="status" aria-live="polite">
        <div className="ojeur-beam" aria-hidden="true" />
        <span>{label}</span>
      </div>
    );
  }
  const Container = mode === "inline" ? "span" : "div";
  const classes = ["loading-surface", `loading-surface-${mode}`, className]
    .filter(Boolean)
    .join(" ");

  return (
    <Container className={classes} role="status" aria-live="polite">
      <span className="ojeur-mark" aria-hidden="true"><i /></span>
      <Container className="loading-surface-copy">
        {kicker && <span className="loading-surface-kicker">{kicker}</span>}
        <strong className="loading-surface-label">{label}</strong>
        {detail && <span className="loading-surface-detail">{detail}</span>}
      </Container>
    </Container>
  );
}
