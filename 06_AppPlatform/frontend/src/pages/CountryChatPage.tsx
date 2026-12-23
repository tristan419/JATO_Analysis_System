import { englishLabel } from "../utils/englishLabel";
import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { Link } from "react-router-dom";

import { CountryChatAnalysisDeck } from "../components/CountryChatAnalysisDeck";
import { CountryChatGroundedAnswer } from "../components/CountryChatGroundedAnswer";
import { CountryChatPendingMessage } from "../components/CountryChatPendingMessage";
import { ChatInlineCharts } from "../components/ChatInlineCharts";
import { CountryChatModelSelect } from "../components/CountryChatModelSelect";
import { PageLoadingShell } from "../components/PageFeedback";
import {
  buildCountryChatHandoffSearch,
  isCountryChatMobileAccess,
} from "../contexts/countryChatHelpers";
import { useCountryChat } from "../contexts/CountryChatContext";

function formatNumber(value: number | undefined): string {
  if (value === undefined || Number.isNaN(value)) {
    return "-";
  }
  return value.toLocaleString("en-US");
}

function formatDateTime(value: string | null | undefined): string {
  const text = String(value ?? "").trim();
  if (!text) {
    return "-";
  }
  const parsed = new Date(text);
  if (Number.isNaN(parsed.getTime())) {
    return text;
  }
  return new Intl.DateTimeFormat("en-GB", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(parsed);
}

function formatProviderMeta(provider: string | null | undefined, model: string | null | undefined): string {
  const normalizedProvider = String(provider ?? "").trim();
  const providerLabel = {
    fallback: "Evidence summary",
    "external-search": "Retrieved evidence",
    snapshot: "Snapshot evidence",
    deepseek: "DeepSeek",
    gemini: "Gemini",
    nvidia: "NVIDIA",
  }[normalizedProvider] ?? normalizedProvider;
  return [providerLabel, model].filter(Boolean).join(" · ");
}

function useIsMobileAccess(maxWidth = 720) {
  const [isMobileAccess, setIsMobileAccess] = useState(
    () => isCountryChatMobileAccess(
      window.innerWidth,
      window.matchMedia("(pointer: coarse)").matches,
      maxWidth,
    ),
  );

  useEffect(() => {
    const coarsePointerMedia = window.matchMedia("(pointer: coarse)");
    function handleResize() {
      setIsMobileAccess(
        isCountryChatMobileAccess(
          window.innerWidth,
          coarsePointerMedia.matches,
          maxWidth,
        ),
      );
    }

    handleResize();
    window.addEventListener("resize", handleResize);
    coarsePointerMedia.addEventListener("change", handleResize);
    return () => {
      window.removeEventListener("resize", handleResize);
      coarsePointerMedia.removeEventListener("change", handleResize);
    };
  }, [maxWidth]);

  return isMobileAccess;
}

function CopilotSideSection({
  title,
  mobile,
  defaultOpen = false,
  children,
}: {
  title: string;
  mobile: boolean;
  defaultOpen?: boolean;
  children: ReactNode;
}) {
  if (!mobile) {
    return (
      <div className="card copilot-side-card">
        <h3>{title}</h3>
        {children}
      </div>
    );
  }

  return (
    <details className="card copilot-side-card copilot-mobile-section" open={defaultOpen}>
      <summary className="copilot-mobile-section-summary">
        <span>{title}</span>
        <span>Expanded</span>
      </summary>
      <div className="copilot-mobile-section-body">{children}</div>
    </details>
  );
}

export function CountryChatPage() {
  const {
    draft,
    error,
    latestResponse,
    loadingMetadata,
    loadingNewsStatus,
    messages,
    metadata,
    newsStatus,
    promptSuggestions,
    providerSummary,
    refreshingNews,
    refreshCountryNews,
    retryLatestQuestionWithFreshNews,
    selectedCountry,
    selectedChatModel,
    sending,
    setDraft,
    setSelectedCountry,
    sendQuestion,
  } = useCountryChat();
  const transcriptEndRef = useRef<HTMLDivElement | null>(null);
  const isMobileAccess = useIsMobileAccess();
  const [handoffFeedback, setHandoffFeedback] = useState("");

  useEffect(() => {
    transcriptEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages, sending]);

  const snapshot = latestResponse?.contextSnapshot ?? null;
  const streamingContent = sending
    ? [...messages].reverse().find((m) => m.role === "assistant")?.content ?? ""
    : "";
  const pendingQuestion = sending
    ? [...messages]
      .reverse()
      .find((message) => message.role === "user")
      ?.content
      ?? draft
    : "";
  const countryOptions = Array.isArray(metadata?.availableCountries)
    ? metadata.availableCountries
    : [];
  const lastUserQuestion = useMemo(
    () => [...messages]
      .reverse()
      .find((message) => message.role === "user")
      ?.content
      ?? "",
    [messages],
  );
  const handoffQuestion = String(
    draft.trim()
    || latestResponse?.question
    || lastUserQuestion,
  ).trim();
  const handoffUrl = useMemo(() => {
    const search = buildCountryChatHandoffSearch({
      country: selectedCountry,
      chatModel: selectedChatModel,
      question: handoffQuestion,
    });
    return `${window.location.origin}/copilot${search}`;
  }, [handoffQuestion, selectedChatModel, selectedCountry]);
  const hasConversation = messages.length > 0 || sending;
  const visiblePromptSuggestions = isMobileAccess
    ? promptSuggestions.slice(0, 4)
    : promptSuggestions;
  const showPromptSuggestions = visiblePromptSuggestions.length > 0 && (!isMobileAccess || !hasConversation);
  const showMobileQuickActions = isMobileAccess && Boolean(handoffQuestion);

  if (loadingMetadata && !metadata) {
    return <PageLoadingShell label="Preparing country assistant" />;
  }

  async function copyDesktopHandoffLink() {
    if (!handoffQuestion || !navigator.clipboard?.writeText) {
      setHandoffFeedback("This browser cannot copy links. Send the address bar link to your desktop.");
      return;
    }
    try {
      await navigator.clipboard.writeText(handoffUrl);
      setHandoffFeedback("Desktop link copied.");
    } catch (reason: unknown) {
      setHandoffFeedback(
        reason instanceof Error
          ? reason.message
          : "Copy failed. Send the address bar link to your desktop.",
      );
    }
  }

  const contextPanel = (
    <>
      <p>
        {snapshot
          ? `${englishLabel(snapshot.country)} snapshot ready.`
          : "Send a message to see the country summary here."}
      </p>
      {snapshot ? (
        <div className="copilot-kpi-grid">
          <div>
            <span>Brands</span>
            <strong>{formatNumber(snapshot.kpis.brandCount)}</strong>
          </div>
          <div>
            <span>Models</span>
            <strong>{formatNumber(snapshot.kpis.modelCount)}</strong>
          </div>
          <div>
            <span>Versions</span>
            <strong>{formatNumber(snapshot.kpis.versionCount)}</strong>
          </div>
          <div>
            <span>Cumulative sales</span>
            <strong>{formatNumber(snapshot.kpis.cumulativeSales)}</strong>
          </div>
        </div>
      ) : null}
    </>
  );

  const newsPanel = (
    <>
      {loadingNewsStatus ? (
        <p>Checking news sync status…</p>
      ) : newsStatus ? (
        <>
          <div className="copilot-kpi-grid copilot-ops-grid">
            <div>
              <span>Snapshot status</span>
              <strong>{newsStatus.hasSnapshot ? "Ready" : "No snapshot yet"}</strong>
            </div>
            <div>
              <span>Last synced</span>
              <strong>{formatDateTime(newsStatus.syncTimestamp)}</strong>
            </div>
            <div>
              <span>Summary provider</span>
              <strong>{newsStatus.summaryProvider ?? "rss-fallback"}</strong>
            </div>
            <div>
              <span>Stale</span>
              <strong>{newsStatus.stale ? "Yes" : "No"}</strong>
            </div>
            <div>
              <span>Articles</span>
              <strong>{formatNumber(newsStatus.articleCount)}</strong>
            </div>
            <div>
              <span>Source feeds</span>
              <strong>{formatNumber(newsStatus.feedCount)}</strong>
            </div>
          </div>

          <div className="copilot-ops-actions">
            <button
              type="button"
              className="btn btn-sm btn-secondary"
              onClick={() => {
                void refreshCountryNews();
              }}
              disabled={refreshingNews || !selectedCountry}
            >
              {refreshingNews ? "Refreshing online…" : "Refresh news snapshot"}
            </button>
            <button
              type="button"
              className="btn btn-sm btn-primary"
              onClick={() => {
                void retryLatestQuestionWithFreshNews();
              }}
              disabled={refreshingNews || sending || !latestResponse}
            >
              Refresh news and answer again
            </button>
          </div>

          <p className="copilot-toolbar-note">
            Answers use stored snapshots. Refresh the latest news and ask the selected model to answer again. News comes from RSS and Atom feeds, with optional summaries from Gemini.


          </p>

          {newsStatus.providerRoles &&
          newsStatus.providerRoles.length > 0 ? (
            <ul className="copilot-ops-list">
              {newsStatus.providerRoles.map((role) => (
                <li key={`${role.capability}-${role.provider}`}>
                  <strong>{role.capability}</strong>
                  <span>
                    {role.provider}
                    {role.model ? ` · ${role.model}` : ""}
                    {role.mode ? ` · ${role.mode}` : ""}
                  </span>
                </li>
              ))}
            </ul>
          ) : null}
        </>
      ) : (
        <p>News sync information is not available for this country.</p>
      )}
    </>
  );

  const insightsPanel = snapshot?.insightCards && snapshot.insightCards.length > 0 ? (
    <ul className="copilot-insight-list">
      {snapshot.insightCards.map((card) => (
        <li key={card.title} className="copilot-insight-item">
          <span className={`copilot-insight-tone copilot-insight-tone--${card.tone}`} />
          <div className="copilot-insight-body">
            <strong>{card.title}</strong>
            <p>{card.conclusion}</p>
            {card.relatedChartLink ? (
              <Link to={card.relatedChartLink} className="copilot-insight-link">
                View charts →
              </Link>
            ) : null}
          </div>
        </li>
      ))}
    </ul>
  ) : null;

  return (
    <div className={`dashboard-shell copilot-shell${isMobileAccess ? " is-mobile-access" : ""}`}>
      <section className="content copilot-content">
        {isMobileAccess ? (
          <div className="header-card dashboard-hero copilot-hero copilot-hero--mobile">
            <div className="copilot-mobile-hero-head">
              <div className="copilot-mobile-hero-copy">
                <span className="page-kicker">Country Copilot</span>
                <h1>Country assistant</h1>
                <p>Read the findings first, review the evidence and continue on desktop when needed.</p>
              </div>
              <span className={`copilot-status-badge${metadata?.providerAvailable ? " is-ready" : " is-fallback"}`}>
                {providerSummary}
              </span>
            </div>
            <div className="copilot-mobile-hero-meta">
              <span className="copilot-ops-pill">{selectedCountry || "Select country"}</span>
              <span className="copilot-ops-pill">Answer first</span>
              <span className="copilot-ops-pill">Desktop handoff</span>
            </div>
          </div>
        ) : (
          <div className="header-card dashboard-hero copilot-hero">
              <div className="dashboard-hero-head">
                <div className="dashboard-hero-copy">
                  <span className="page-kicker">08 / Country Copilot</span>
                  <h1>Country assistant</h1>
                <div className="dashboard-hero-inline-summary">
                  <span className="selection-ribbon-label">Current mode</span>
                  <span className="selection-ribbon-value">Answers based on country snapshots</span>
                </div>
              </div>
              <div className="dashboard-hero-actions copilot-hero-actions">
                <span className={`copilot-status-badge${metadata?.providerAvailable ? " is-ready" : " is-fallback"}`}>
                  {providerSummary}
                </span>
              </div>
            </div>
              <div className="dashboard-hero-rail">
                <div className="dashboard-hero-chip-row">
                  <span className="dashboard-hero-chip">Country-level answers</span>
                  <span className="dashboard-hero-chip">Overview totals</span>
                  <span className="dashboard-hero-chip">Automatic model rotation</span>
                </div>
              </div>
            </div>
        )}

        <div className="copilot-grid">
          <div className={`card copilot-chat-card${isMobileAccess ? " is-mobile" : ""}`}>
            <div className="copilot-toolbar">
              {isMobileAccess ? (
                <>
                  <div className="copilot-mobile-toolbar-controls">
                    <select
                      className="ccw-country-select"
                      value={selectedCountry}
                      onChange={(event) => setSelectedCountry(event.target.value)}
                      disabled={sending}
                      aria-label="Select country"
                    >
                      {countryOptions.map((item) => (
                        <option key={item.value} value={item.value}>
                          {englishLabel(item.label)}
                        </option>
                      ))}
                    </select>
                    <CountryChatModelSelect compact />
                  </div>
                  <details className="copilot-mobile-disclosure">
                    <summary className="copilot-mobile-disclosure-summary">
                      Mobile view
                    </summary>
                    <div className="copilot-mobile-disclosure-body">
                      Read answers here and continue on your desktop for the full charts and workspace.
                    </div>
                  </details>
                </>
              ) : (
                <>
                  <div className="copilot-toolbar-controls">
                    <label className="copilot-field">
                      <span>Country</span>
                      <select
                        value={selectedCountry}
                        onChange={(event) => setSelectedCountry(event.target.value)}
                        disabled={sending}
                      >
                        {countryOptions.map((item) => (
                          <option key={item.value} value={item.value}>
                            {englishLabel(item.label)}
                          </option>
                        ))}
                      </select>
                    </label>
                    <CountryChatModelSelect />
                  </div>
                  <div className="copilot-toolbar-session">
                    <div className="copilot-toolbar-note">
                      Conversations are shared across assistant views. History is restored by country and model.
                    </div>
                    <div className="copilot-toolbar-meta">
                      <span className="copilot-ops-pill">Page + Widget Shared</span>
                      <span className="copilot-ops-pill">{providerSummary}</span>
                    </div>
                  </div>
                </>
              )}
            </div>

            {showMobileQuickActions ? (
              <div className="copilot-mobile-quick-actions">
                <button
                  type="button"
                  className="btn btn-sm btn-primary"
                  onClick={() => {
                    void copyDesktopHandoffLink();
                  }}
                  disabled={!handoffQuestion}
                >
                  Copy desktop link
                </button>
                <a
                  href={handoffUrl}
                  className="btn btn-sm btn-secondary"
                  target="_blank"
                  rel="noreferrer"
                >
                  Desktop workspace
                </a>
              </div>
            ) : null}
            {handoffFeedback ? (
              <div className="copilot-handoff-feedback">{handoffFeedback}</div>
            ) : null}

            <div className="copilot-transcript">
              {messages.length === 0 ? (
                <div className="copilot-empty-state">
                  <h3>No messages yet</h3>
                  <p>
                    Select a country and ask a question, such as “How have sales changed over the past few years?”
                  </p>
                </div>
              ) : (
                messages.map((message) => (
                  <article
                    key={message.id}
                    className={`copilot-message copilot-message--${message.role}`}
                  >
                    <div className="copilot-message-meta">
                      <span>{message.role === "user" ? "You" : "Assistant"}</span>
                      {message.provider ? (
                        <span>{formatProviderMeta(message.provider, message.model)}</span>
                      ) : null}
                    </div>
                    <CountryChatGroundedAnswer message={message} compact={isMobileAccess} />
                    {message.contextSnapshot ? (
                      <>
                        <ChatInlineCharts
                          snapshot={message.contextSnapshot}
                          intents={message.focusedIntents ?? message.intents}
                          renderHints={message.renderHints}
                          compact={isMobileAccess}
                        />
                        <CountryChatAnalysisDeck
                          message={message}
                          compact={isMobileAccess}
                          defaultExpanded={false}
                        />
                      </>
                    ) : null}
                    {message.providerReason ? (
                      <div className="copilot-message-note">{message.providerReason}</div>
                    ) : null}
                  </article>
                ))
              )}
              {sending ? (
                <article className="copilot-message copilot-message--assistant is-pending">
                  <div className="copilot-message-meta">
                    <span>Assistant</span>
                    <span>working</span>
                  </div>
                  <CountryChatPendingMessage question={pendingQuestion} streamingContent={streamingContent} compact={isMobileAccess} />
                </article>
              ) : null}
              <div ref={transcriptEndRef} />
            </div>

            {showPromptSuggestions ? (
              <div className={`copilot-suggestion-bar${isMobileAccess ? " is-mobile" : ""}`}>
                {visiblePromptSuggestions.map((prompt) => (
                  <button
                    key={prompt}
                    type="button"
                    className="btn btn-sm btn-secondary"
                    onClick={() => setDraft(prompt)}
                  >
                    {prompt}
                  </button>
                ))}
              </div>
            ) : null}

            <div className="copilot-composer">
              <label className="copilot-field copilot-field--stacked">
                <span>Your question</span>
                <textarea
                  value={draft}
                  onChange={(event) => setDraft(event.target.value)}
                  onKeyDown={(event) => {
                    if (!isMobileAccess) {
                      return;
                    }
                    if (
                      event.key === "Enter"
                      && !event.shiftKey
                      && !event.nativeEvent.isComposing
                    ) {
                      event.preventDefault();
                      void sendQuestion();
                    }
                  }}
                  placeholder={isMobileAccess ? "Type a question…" : "Example: What is the powertrain mix in this market?"}
                  rows={isMobileAccess ? 2 : 4}
                  disabled={sending || !selectedCountry}
                />
              </label>
              <div className="copilot-composer-actions">
                {error ? <span className="copilot-error">{error}</span> : null}
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => {
                    void sendQuestion();
                  }}
                  disabled={sending || !selectedCountry || !draft.trim()}
                >
                  {sending ? "Sending…" : "Send question"}
                </button>
              </div>
            </div>
          </div>

          {isMobileAccess ? (
            <div className="copilot-mobile-panels">
              <CopilotSideSection title="Current context" mobile defaultOpen={Boolean(snapshot) && messages.length === 0}>
                {contextPanel}
              </CopilotSideSection>
              <CopilotSideSection title="News sync status" mobile>
                {newsPanel}
              </CopilotSideSection>
              {insightsPanel ? (
                <CopilotSideSection title="Insights" mobile>
                  {insightsPanel}
                </CopilotSideSection>
              ) : null}
            </div>
          ) : (
            <aside className="copilot-side-panel">
              <CopilotSideSection title="Current context" mobile={false}>
                {contextPanel}
              </CopilotSideSection>
              <CopilotSideSection title="News sync status" mobile={false}>
                {newsPanel}
              </CopilotSideSection>
              {insightsPanel ? (
                <CopilotSideSection title="Insights" mobile={false}>
                  {insightsPanel}
                </CopilotSideSection>
              ) : null}
            </aside>
          )}
        </div>
      </section>
    </div>
  );
}
