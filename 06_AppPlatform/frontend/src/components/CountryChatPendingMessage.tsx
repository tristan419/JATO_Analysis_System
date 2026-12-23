import { useEffect, useState } from "react";
import { renderMarkdown } from "../contexts/countryChatHelpers";

const FUN_WAITING_PHRASES = [
  "Reading sales records…",
  "Comparing powertrains, drivetrains and sales channels…",
  "Choosing an analysis model…",
  "Checking national policies and carbon tax rules…",
  "DeepSeek is preparing the report…",
  "Processing a large dataset…",
  "Organizing evidence…",
  "Checking MSRP data…",
];

export function CountryChatPendingMessage({
  question: _question,
  streamingContent = "",
  compact = false,
}: {
  question: string;
  streamingContent?: string;
  compact?: boolean;
}) {
  const [phraseIndex, setPhraseIndex] = useState(0);

  useEffect(() => {
    if (streamingContent) return;
    const timer = window.setInterval(() => {
      setPhraseIndex((i) => (i + 1) % FUN_WAITING_PHRASES.length);
    }, 2000);
    return () => window.clearInterval(timer);
  }, [streamingContent]);

  if (streamingContent) {
    const html = renderMarkdown(streamingContent);
    return (
      <div className={`copilot-loading${compact ? " is-compact" : ""}`}>
        <div className="copilot-loading-kicker">DeepSeek is generating an answer</div>
        <div
          className="copilot-loading-current"
          style={{ maxHeight: 300, overflow: "hidden", fontSize: 13, lineHeight: 1.6 }}
          dangerouslySetInnerHTML={{ __html: html }}
        />
      </div>
    );
  }

  return (
    <div className={`copilot-loading${compact ? " is-compact" : ""}`}>
      <div className="copilot-loading-kicker">Preparing data</div>
      <div className="copilot-loading-current">{FUN_WAITING_PHRASES[phraseIndex]}</div>
      <div className="copilot-loading-steps">
        {FUN_WAITING_PHRASES.slice(0, compact ? 3 : 5).map((phrase, i) => (
          <span
            key={phrase}
            className={[
              "copilot-loading-step",
              i < phraseIndex ? "is-done" : "",
              i === phraseIndex ? "is-active" : "",
            ].filter(Boolean).join(" ")}
          >
            {phrase}
          </span>
        ))}
      </div>
    </div>
  );
}
