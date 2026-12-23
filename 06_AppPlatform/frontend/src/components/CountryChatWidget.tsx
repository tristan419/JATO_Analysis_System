import { englishLabel } from "../utils/englishLabel";
import { Suspense, lazy, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useLocation } from "react-router-dom";

import { useCountryChat, useCountryChatOptional } from "../contexts/CountryChatContext";
import { isCountryChatMobileAccess } from "../contexts/countryChatHelpers";
import { AssistantMark } from "./AssistantMark";

type CountryChatContextValue = ReturnType<typeof useCountryChat>;
import { CountryChatGroundedAnswer } from "./CountryChatGroundedAnswer";
import { CountryChatPendingMessage } from "./CountryChatPendingMessage";
import { CountryChatModelSelect } from "./CountryChatModelSelect";

const ChatInlineCharts = lazy(() =>
  import("./ChatInlineCharts").then((module) => ({ default: module.ChatInlineCharts }))
);
const CountryChatAnalysisDeck = lazy(() =>
  import("./CountryChatAnalysisDeck").then((module) => ({ default: module.CountryChatAnalysisDeck }))
);

/* ------------------------------------------------------------------ */
/*  Drag helpers                                                      */
/* ------------------------------------------------------------------ */

interface ResizeState {
  startX: number;
  startY: number;
  originWidth: number;
  originHeight: number;
}

function clampPosition(
  x: number,
  y: number,
  size: number,
): { x: number; y: number } {
  const margin = 8;
  const maxX = window.innerWidth - size - margin;
  const maxY = window.innerHeight - size - margin;
  return {
    x: Math.max(margin, Math.min(x, maxX)),
    y: Math.max(margin, Math.min(y, maxY)),
  };
}

function snapToEdge(
  x: number,
  y: number,
  size: number,
): { x: number; y: number } {
  const midX = window.innerWidth / 2;
  const margin = 16;
  const snappedX =
    x + size / 2 < midX ? margin : window.innerWidth - size - margin;
  return { x: snappedX, y: Math.max(8, Math.min(y, window.innerHeight - size - 8)) };
}

function snappedOffset(snappedX: number, size: number): number {
  // tuck mostly off-screen, leaving only VISIBLE_HINT visible
  if (snappedX <= 20) return VISIBLE_HINT - size;
  return window.innerWidth - VISIBLE_HINT;
}

function clampWidgetSize(width: number, height: number): { width: number; height: number } {
  const maxWidth = Math.max(320, Math.min(760, window.innerWidth - 32));
  const maxHeight = Math.max(380, Math.min(880, window.innerHeight - 32));
  return {
    width: Math.max(320, Math.min(width, maxWidth)),
    height: Math.max(380, Math.min(height, maxHeight)),
  };
}

/* ------------------------------------------------------------------ */
/*  Component                                                         */
/* ------------------------------------------------------------------ */

const FAB_SIZE = 72;
const INITIAL_RIGHT = 20;
const INITIAL_BOTTOM = 24;
const VISIBLE_HINT = 22;       // px visible when auto-hidden at edge
const SNAP_THRESHOLD = 70;     // px from edge to trigger snap
const AUTO_HIDE_MS = 5000;     // ms idle before auto-hiding
const WIDGET_SIZE_PRESETS = [
  { id: "compact", label: "Compact", width: 360, height: 500 },
  { id: "default", label: "Standard", width: 420, height: 620 },
  { id: "expanded", label: "Expanded", width: 520, height: 760 },
] as const;

type WidgetSizePresetId = typeof WIDGET_SIZE_PRESETS[number]["id"];

function formatOpsTime(value: string | null | undefined): string {
  const text = String(value ?? "").trim();
  if (!text) {
    return "Not synced";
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

function nearestWidgetPresetId(
  width: number,
  height: number,
): WidgetSizePresetId {
  return WIDGET_SIZE_PRESETS.reduce(
    (best, preset) => {
      const distance = Math.abs(preset.width - width) + Math.abs(preset.height - height);
      if (distance < best.distance) {
        return { id: preset.id, distance };
      }
      return best;
    },
    { id: "default" as WidgetSizePresetId, distance: Number.POSITIVE_INFINITY },
  ).id;
}

export function CountryChatWidget() {
  const countryChat = useCountryChatOptional();

  // Keep the shell stable during hot reloads or transient boot states.
  // We must guard BEFORE the inner component's hooks run, otherwise React
  // would see a changing hook count if the provider mounts/unmounts.
  if (!countryChat) {
    return null;
  }

  return <CountryChatWidgetInner countryChat={countryChat} />;
}

function CountryChatWidgetInner({ countryChat }: { countryChat: CountryChatContextValue }) {
  const location = useLocation();

  const {
    draft,
    error,
    latestResponse,
    loadingMetadata,
    newsStatus,
    messages,
    metadata,
    promptSuggestions,
    providerSummary,
    refreshingNews,
    refreshCountryNews,
    retryLatestQuestionWithFreshNews,
    selectedCountry,
    sending,
    setDraft,
    setSelectedCountry,
    setWidgetExpanded,
    sendQuestion,
    widgetExpanded,
    widgetWidth,
    widgetHeight,
    setWidgetSize,
  } = countryChat;

  const transcriptEndRef = useRef<HTMLDivElement | null>(null);
  const resizeRef = useRef<ResizeState | null>(null);
  const clampedWidgetSize = useMemo(
    () => clampWidgetSize(widgetWidth, widgetHeight),
    [widgetHeight, widgetWidth],
  );
  const renderedWidgetWidth = clampedWidgetSize.width;
  const renderedWidgetHeight = clampedWidgetSize.height;
  const activeWidgetPreset = useMemo(
    () => nearestWidgetPresetId(renderedWidgetWidth, renderedWidgetHeight),
    [renderedWidgetHeight, renderedWidgetWidth],
  );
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

  /* --- Drag state --- */
  const [fabPos, setFabPos] = useState<{ x: number; y: number }>(() => ({
    x: window.innerWidth - VISIBLE_HINT,
    y: window.innerHeight - FAB_SIZE - INITIAL_BOTTOM,
  }));
  const [dragging, setDragging] = useState(false);
  const [resizing, setResizing] = useState(false);
  const [snapped, setSnapped] = useState(true);
  const autoHideRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const dragRef = useRef<{
    startX: number;
    startY: number;
    originX: number;
    originY: number;
    moved: boolean;
  } | null>(null);

  // Auto-hide timer: after AUTO_HIDE_MS idle while collapsed, snap to edge.
  // Uses functional setFabPos so the timer doesn't restart on position changes.
  useEffect(() => {
    if (autoHideRef.current) clearTimeout(autoHideRef.current);
    if (widgetExpanded || dragging) return;
    autoHideRef.current = setTimeout(() => {
      setFabPos((p) => {
        const edge = snapToEdge(p.x, p.y, FAB_SIZE);
        return { x: snappedOffset(edge.x, FAB_SIZE), y: edge.y };
      });
      setSnapped(true);
    }, AUTO_HIDE_MS);
    return () => { if (autoHideRef.current) clearTimeout(autoHideRef.current); };
  }, [widgetExpanded, dragging]);

  // Unsnap on hover — slide to nearest fully-visible edge, NOT center
  const onFabHover = useCallback(() => {
    if (!snapped || dragging) return;
    setFabPos((p) => ({
      x: p.x > window.innerWidth / 2
        ? window.innerWidth - FAB_SIZE - 16
        : 16,
      y: p.y,
    }));
    setSnapped(false);
  }, [snapped, dragging]);

  const onPointerDown = useCallback(
    (e: React.PointerEvent) => {
      if (widgetExpanded) return;
      dragRef.current = {
        startX: e.clientX,
        startY: e.clientY,
        originX: fabPos.x,
        originY: fabPos.y,
        moved: false,
      };
      setDragging(true);
      e.currentTarget.setPointerCapture(e.pointerId);
    },
    [fabPos, widgetExpanded],
  );

  const onPointerMove = useCallback(
    (e: React.PointerEvent) => {
      if (!dragRef.current) return;
      const dx = e.clientX - dragRef.current.startX;
      const dy = e.clientY - dragRef.current.startY;
      if (Math.abs(dx) > 3 || Math.abs(dy) > 3) {
        dragRef.current.moved = true;
      }
      const next = clampPosition(
        dragRef.current.originX + dx,
        dragRef.current.originY + dy,
        FAB_SIZE,
      );
      setFabPos(next);
    },
    [],
  );

  const onPointerUp = useCallback(
    (e: React.PointerEvent) => {
      if (!dragRef.current) return;
      const wasDrag = dragRef.current.moved;
      const snappedEdge = snapToEdge(fabPos.x, fabPos.y, FAB_SIZE);
      const distFromEdge = Math.min(
        Math.abs(fabPos.x - snappedEdge.x),
        Math.abs(fabPos.x - (window.innerWidth - FAB_SIZE - 16)),
      );
      dragRef.current = null;
      setDragging(false);
      e.currentTarget.releasePointerCapture(e.pointerId);
      if (!wasDrag) {
        setWidgetExpanded(true);
        setSnapped(false);
      } else if (distFromEdge < SNAP_THRESHOLD) {
        setFabPos({ x: snappedOffset(snappedEdge.x, FAB_SIZE), y: snappedEdge.y });
        setSnapped(true);
      } else {
        setFabPos(fabPos);
        setSnapped(false);
      }
    },
    [fabPos, setWidgetExpanded],
  );

  const applyWidgetSize = useCallback(
    (nextWidth: number, nextHeight: number) => {
      const next = clampWidgetSize(nextWidth, nextHeight);
      setWidgetSize(next.width, next.height);
    },
    [setWidgetSize],
  );

  const onResizePointerDown = useCallback(
    (event: React.PointerEvent<HTMLButtonElement>) => {
      resizeRef.current = {
        startX: event.clientX,
        startY: event.clientY,
        originWidth: widgetWidth,
        originHeight: widgetHeight,
      };
      setResizing(true);
      event.currentTarget.setPointerCapture(event.pointerId);
      event.preventDefault();
    },
    [widgetHeight, widgetWidth],
  );

  const onResizePointerMove = useCallback(
    (event: React.PointerEvent<HTMLButtonElement>) => {
      if (!resizeRef.current) {
        return;
      }
      const dx = event.clientX - resizeRef.current.startX;
      const dy = event.clientY - resizeRef.current.startY;
      applyWidgetSize(
        resizeRef.current.originWidth - dx,
        resizeRef.current.originHeight - dy,
      );
    },
    [applyWidgetSize],
  );

  const onResizePointerUp = useCallback(
    (event: React.PointerEvent<HTMLButtonElement>) => {
      resizeRef.current = null;
      setResizing(false);
      event.currentTarget.releasePointerCapture(event.pointerId);
    },
    [],
  );

  const applyWidgetPreset = useCallback(
    (presetId: WidgetSizePresetId) => {
      const preset = WIDGET_SIZE_PRESETS.find((item) => item.id === presetId);
      if (!preset) {
        return;
      }
      applyWidgetSize(preset.width, preset.height);
    },
    [applyWidgetSize],
  );

  useEffect(() => {
    if (
      renderedWidgetWidth !== widgetWidth
      || renderedWidgetHeight !== widgetHeight
    ) {
      setWidgetSize(renderedWidgetWidth, renderedWidgetHeight);
    }
  }, [
    renderedWidgetHeight,
    renderedWidgetWidth,
    setWidgetSize,
    widgetHeight,
    widgetWidth,
  ]);

  useEffect(() => {
    transcriptEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages, sending, widgetExpanded]);

  useEffect(() => {
    function handleViewportResize() {
      setFabPos((current) => clampPosition(current.x, current.y, FAB_SIZE));
      const next = clampWidgetSize(renderedWidgetWidth, renderedWidgetHeight);
      if (
        next.width !== renderedWidgetWidth
        || next.height !== renderedWidgetHeight
      ) {
        setWidgetSize(next.width, next.height);
      }
    }

    window.addEventListener("resize", handleViewportResize);
    return () => window.removeEventListener("resize", handleViewportResize);
  }, [renderedWidgetHeight, renderedWidgetWidth, setWidgetSize]);

  /* Hide on /copilot full-page */
  if (location.pathname === "/copilot") {
    return null;
  }

  if (isCountryChatMobileAccess(window.innerWidth, window.matchMedia("(pointer: coarse)").matches, 768)) {
    return null;
  }

  const countryOptions = Array.isArray(metadata?.availableCountries)
    ? metadata.availableCountries
    : [];
  const unreadCount = messages.filter((m) => m.role === "assistant").length;

  /* ---- Collapsed: FAB bubble ---- */
  if (!widgetExpanded) {
    return (
      <button
        type="button"
        className={`ccw-fab${dragging ? " is-dragging" : ""}${snapped ? " is-snapped" : ""}`}
        style={{
          left: fabPos.x,
          top: fabPos.y,
          opacity: snapped ? 0.38 : 1,
          transition: dragging
            ? "none"
            : "left 0.35s cubic-bezier(0.22,1,0.36,1), top 0.35s cubic-bezier(0.22,1,0.36,1), opacity 0.25s ease",
        }}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onMouseEnter={onFabHover}
        aria-label="Open country assistant"
      >
        <AssistantMark active={false} size={FAB_SIZE - 8} />
        {unreadCount > 0 ? (
          <span className="ccw-fab-badge">{unreadCount > 99 ? "99+" : unreadCount}</span>
        ) : null}
      </button>
    );
  }

  /* ---- Expanded: chat popup ---- */
  const popupRight = Math.max(16, window.innerWidth - fabPos.x - FAB_SIZE);
  const popupBottom = Math.max(16, window.innerHeight - fabPos.y - FAB_SIZE);

  return (
    <aside
      className={`ccw-popup${resizing ? " is-resizing" : ""}`}
      style={{
        right: Math.min(
          popupRight,
          Math.max(16, window.innerWidth - (renderedWidgetWidth + 40)),
        ),
        bottom: popupBottom,
        width: renderedWidgetWidth,
        height: renderedWidgetHeight,
      }}
    >
      {/* header */}
      <header className="ccw-popup-header">
        <div className="ccw-popup-header-main">
          <button
            type="button"
            className="ccw-resize-handle"
            aria-label="Resize the assistant from the top left"
            title="Resize from the top left"
            onPointerDown={onResizePointerDown}
            onPointerMove={onResizePointerMove}
            onPointerUp={onResizePointerUp}
          />
          <div className="ccw-popup-header-info">
            <strong>Country assistant</strong>
            <span className="ccw-popup-provider">{providerSummary}</span>
          </div>
          <div className="ccw-popup-header-actions">
            <Link to="/copilot" className="btn btn-sm btn-secondary" title="Full-screen workspace">
              ⛶
            </Link>
            <button
              type="button"
              className="ccw-close-btn"
              onClick={() => setWidgetExpanded(false)}
              aria-label="Close assistant"
            >
              ✕
            </button>
          </div>
        </div>
        <div className="ccw-popup-toolbar">
          <select
            className="ccw-country-select"
            value={selectedCountry}
            onChange={(e) => setSelectedCountry(e.target.value)}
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
          <div className="ccw-size-control" aria-label="Window size">
            {WIDGET_SIZE_PRESETS.map((preset) => (
              <button
                key={preset.id}
                type="button"
                className={`ccw-size-btn${activeWidgetPreset === preset.id ? " is-active" : ""}`}
                onClick={() => applyWidgetPreset(preset.id)}
                disabled={sending}
                aria-label={`Switch to ${preset.label} window`}
                title={preset.label}
              >
                {preset.label}
              </button>
            ))}
          </div>
        </div>
      </header>

      {/* quick prompts */}
      {promptSuggestions.length > 0 && messages.length === 0 ? (
        <div className="ccw-suggestions">
          {promptSuggestions.slice(0, 3).map((prompt) => (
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

      {/* transcript */}
      <div className="ccw-transcript">
        {loadingMetadata && !metadata ? (
          <div className="ccw-empty">
            <p>Preparing assistant…</p>
          </div>
        ) : messages.length === 0 ? (
          <div className="ccw-empty">
            <p>Ask about market trends, pricing, range or competitors in this country.</p>
          </div>
        ) : (
          messages.map((message) => (
            <article
              key={message.id}
              className={`ccw-msg ccw-msg--${message.role}`}
            >
              <div className="ccw-msg-body">
                <CountryChatGroundedAnswer message={message} compact />
              </div>
              {message.contextSnapshot ? (
                <Suspense fallback={null}>
                  <ChatInlineCharts
                    snapshot={message.contextSnapshot}
                    intents={message.focusedIntents ?? message.intents}
                    renderHints={message.renderHints}
                  />
                  <CountryChatAnalysisDeck message={message} compact />
                </Suspense>
              ) : null}
            </article>
          ))
        )}
        {sending ? (
          <article className="ccw-msg ccw-msg--assistant ccw-msg--pending">
            <CountryChatPendingMessage question={pendingQuestion} streamingContent={streamingContent} compact />
          </article>
        ) : null}
        <div ref={transcriptEndRef} />
      </div>

      {selectedCountry ? (
        <div className="ccw-ops-row">
          <span className={`copilot-ops-pill${newsStatus?.stale ? " is-stale" : ""}`}>
            {newsStatus?.hasSnapshot
              ? `${newsStatus.summaryProvider ?? "snapshot"} · ${formatOpsTime(newsStatus.syncTimestamp)}`
              : "No news snapshot yet"}
          </span>
          <button
            type="button"
            className="btn btn-sm btn-secondary"
            onClick={() => {
              void refreshCountryNews();
            }}
            disabled={refreshingNews || sending}
          >
            {refreshingNews ? "Refreshing…" : "Refresh news"}
          </button>
          {latestResponse ? (
            <button
              type="button"
              className="btn btn-sm btn-primary"
              onClick={() => {
                void retryLatestQuestionWithFreshNews();
              }}
              disabled={refreshingNews || sending}
            >
              Refresh and answer again
            </button>
          ) : null}
        </div>
      ) : null}

      {/* composer */}
      <div className="ccw-composer">
        {error ? <span className="copilot-error ccw-error">{error}</span> : null}
        <div className="ccw-composer-row">
          <textarea
            className="ccw-input"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.shiftKey) {
                e.preventDefault();
                void sendQuestion();
              }
            }}
            placeholder="Ask a question…"
            rows={2}
            disabled={sending || !selectedCountry}
          />
          <button
            type="button"
            className="ccw-send-btn"
            onClick={() => {
              void sendQuestion();
            }}
            disabled={sending || !selectedCountry || !draft.trim()}
            aria-label="Send"
          >
            {sending ? (
              <span className="ccw-spinner" />
            ) : (
              <svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor">
                <path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z" />
              </svg>
            )}
          </button>
        </div>
      </div>
    </aside>
  );
}
