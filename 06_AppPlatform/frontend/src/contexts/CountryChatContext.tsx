import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  startTransition,
  type ReactNode,
} from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { api } from "../api/client";
import type {
  CountryChatChartLink,
  CountryChatGrounding,
  CountryChatExecutionPlan,
  CountryChatMetadataResponse,
  CountryChatModelOption,
  CountryChatNewsOpsStatus,
  CountryChatRenderHint,
  CountryChatResponse,
  CountryChatSnapshot,
  CountryChatTurn,
  CountryCopilotSourcePlan,
  CountryCopilotEvidencePack,
  CountryCopilotGovernanceTrace,
  CountryCopilotStructuredAnswer,
} from "../types/countryChat";
import { getCachedPageValue, setCachedPageValue } from "../utils/pageCache";
import {
  availableChatModels,
  getCountryChatHandoffSearch,
  isKnownChatModelValue,
  buildCountryChatSessionKey,
  getChatModelLabel,
  isKnownCountryValue,
  parseCountryChatHandoffSearch,
  resolveChatModelSelection,
  resolveCountrySelection,
} from "./countryChatHelpers";
import { useSharedFilterScopeOptional } from "./SharedFilterScopeContext";

const CHAT_SESSIONS_CACHE_KEY = "country-chat-sessions-v2";
const CHAT_UI_CACHE_KEY = "country-chat-ui-v2";
const CHAT_CACHE_TTL_MS = 12 * 60 * 60 * 1000;

export interface CountryChatTranscriptMessage extends CountryChatTurn {
  id: string;
  country?: string;
  question?: string;
  provider?: string;
  model?: string | null;
  providerReason?: string | null;
  answerMode?: string | null;
  grounding?: CountryChatGrounding | null;
  chartLinks?: CountryChatChartLink[];
  contextSnapshot?: CountryChatSnapshot;
  intents?: string[];
  focusedIntents?: string[];
  intentRoute?: string;
  renderHints?: CountryChatRenderHint[];
  extractedParams?: Record<string, unknown> | null;
  executionPlan?: CountryChatExecutionPlan | null;
  sourcePlan?: CountryCopilotSourcePlan | null;
  evidencePack?: CountryCopilotEvidencePack | null;
  governanceTrace?: CountryCopilotGovernanceTrace | null;
  structuredAnswer?: CountryCopilotStructuredAnswer | null;
  auditId?: string | null;
  suggestedPrompts?: string[];
}

interface CountryChatSession {
  latestResponse: CountryChatResponse | null;
  messages: CountryChatTranscriptMessage[];
}

type CountryChatSessions = Record<string, CountryChatSession>;

interface CountryChatUiCache {
  drafts: Record<string, string>;
  selectedCountry: string;
  selectedChatModel: string;
  widgetExpanded: boolean;
  widgetWidth?: number;
  widgetHeight?: number;
}

interface CountryChatContextValue {
  draft: string;
  error: string;
  latestResponse: CountryChatResponse | null;
  loadingMetadata: boolean;
  loadingNewsStatus: boolean;
  messages: CountryChatTranscriptMessage[];
  metadata: CountryChatMetadataResponse | null;
  newsStatus: CountryChatNewsOpsStatus | null;
  promptSuggestions: string[];
  providerSummary: string;
  refreshingNews: boolean;
  refreshCountryNews: () => Promise<void>;
  retryLatestQuestionWithFreshNews: () => Promise<void>;
  availableChatModels: CountryChatModelOption[];
  selectedCountry: string;
  selectedChatModel: string;
  sending: boolean;
  setDraft: (value: string) => void;
  setSelectedChatModel: (value: string) => void;
  setSelectedCountry: (country: string) => void;
  setWidgetExpanded: (next: boolean | ((current: boolean) => boolean)) => void;
  sendQuestion: (
    questionOverride?: string,
    options?: { refreshNews?: boolean },
  ) => Promise<void>;
  widgetExpanded: boolean;
  widgetWidth: number;
  widgetHeight: number;
  setWidgetSize: (w: number, h: number) => void;
}

const EMPTY_SESSION: CountryChatSession = {
  latestResponse: null,
  messages: [],
};

const CountryChatContext = createContext<CountryChatContextValue | null>(null);

function injectNewsPayloadIntoSnapshot(
  snapshot: CountryChatSnapshot | undefined,
  payload: {
    marketEvents?: CountryChatSnapshot["marketEvents"];
    newsDigest?: CountryChatSnapshot["newsDigest"];
  },
): CountryChatSnapshot | undefined {
  if (!snapshot) {
    return snapshot;
  }
  return {
    ...snapshot,
    marketEvents: payload.marketEvents ?? snapshot.marketEvents,
    newsDigest: payload.newsDigest ?? snapshot.newsDigest,
  };
}

function mergeNewsPayloadIntoSessions(
  sessions: CountryChatSessions,
  country: string,
  payload: {
    marketEvents?: CountryChatSnapshot["marketEvents"];
    newsDigest?: CountryChatSnapshot["newsDigest"];
  },
): CountryChatSessions {
  const nextSessions: CountryChatSessions = { ...sessions };
  const sessionPrefix = `${country}::`;

  for (const [sessionKey, session] of Object.entries(sessions)) {
    if (!sessionKey.startsWith(sessionPrefix)) {
      continue;
    }
    const latestResponse = session.latestResponse
      ? {
          ...session.latestResponse,
          contextSnapshot: injectNewsPayloadIntoSnapshot(
            session.latestResponse.contextSnapshot,
            payload,
          ) as CountryChatSnapshot,
        }
      : null;
    const messages = [...session.messages];
    for (let index = messages.length - 1; index >= 0; index -= 1) {
      if (messages[index]?.role !== "assistant") {
        continue;
      }
      messages[index] = {
        ...messages[index],
        contextSnapshot: injectNewsPayloadIntoSnapshot(
          messages[index].contextSnapshot,
          payload,
        ),
      };
      break;
    }
    nextSessions[sessionKey] = {
      latestResponse,
      messages,
    };
  }

  return nextSessions;
}

export function CountryChatProvider({ children }: { children: ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();
  const sharedScope = useSharedFilterScopeOptional();
  const preferredCountry = Array.isArray(sharedScope?.selections.country)
    ? sharedScope.selections.country[0] ?? ""
    : "";
  const cachedSessions = useMemo(
    () => getCachedPageValue<CountryChatSessions>(CHAT_SESSIONS_CACHE_KEY) ?? {},
    [],
  );
  const cachedUi = useMemo(
    () => getCachedPageValue<CountryChatUiCache>(CHAT_UI_CACHE_KEY),
    [],
  );

  const [metadata, setMetadata] =
    useState<CountryChatMetadataResponse | null>(null);
  const [loadingMetadata, setLoadingMetadata] = useState(false);
  const [loadingNewsStatus, setLoadingNewsStatus] = useState(false);
  const [refreshingNews, setRefreshingNews] = useState(false);
  const [sending, setSending] = useState(false);
  const [error, setError] = useState("");
  const [newsStatus, setNewsStatus] =
    useState<CountryChatNewsOpsStatus | null>(null);
  const [selectedCountry, setSelectedCountryState] = useState(
    () => cachedUi?.selectedCountry ?? "",
  );
  const [selectedChatModel, setSelectedChatModelState] = useState(
    () => cachedUi?.selectedChatModel ?? "",
  );
  const [widgetExpanded, setWidgetExpanded] = useState(
    () => cachedUi?.widgetExpanded ?? false,
  );
  const [widgetWidth, setWidgetWidth] = useState(
    () => cachedUi?.widgetWidth ?? 400,
  );
  const [widgetHeight, setWidgetHeight] = useState(
    () => cachedUi?.widgetHeight ?? 540,
  );
  const activeHandoffSearch = useMemo(
    () => getCountryChatHandoffSearch(location.pathname, location.search),
    [location.pathname, location.search],
  );
  const shouldLoadMetadata =
    widgetExpanded || location.pathname === "/copilot" || Boolean(activeHandoffSearch);
  const setWidgetSize = useCallback((w: number, h: number) => {
    setWidgetWidth(w);
    setWidgetHeight(h);
  }, []);
  const userPickedRef = useRef(false);
  const chatModelPickedRef = useRef(false);
  const consumedHandoffSearchRef = useRef("");
  const [drafts, setDrafts] = useState<Record<string, string>>(
    () => cachedUi?.drafts ?? {},
  );
  const [sessions, setSessions] = useState<CountryChatSessions>(cachedSessions);

  useEffect(() => {
    if (!shouldLoadMetadata || metadata) {
      return;
    }
    let cancelled = false;
    setLoadingMetadata(true);
    api.countryChatMetadata()
      .then((response) => {
        if (cancelled) {
          return;
        }
        setMetadata(response);
      })
      .catch((reason: unknown) => {
        if (cancelled) {
          return;
        }
        setError(
          reason instanceof Error
            ? reason.message
            : String(reason),
        );
      })
      .finally(() => {
        if (!cancelled) {
          setLoadingMetadata(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [metadata, shouldLoadMetadata]);

  useEffect(() => {
    if (!metadata) {
      return;
    }
    const fallbackCountry = resolveCountrySelection({
      metadata,
      preferredCountry,
      selectedCountry,
      userPicked: userPickedRef.current,
    });

    if (fallbackCountry && fallbackCountry !== selectedCountry) {
      setSelectedCountryState(fallbackCountry);
    }
  }, [metadata, preferredCountry, selectedCountry]);

  useEffect(() => {
    if (!metadata) {
      return;
    }
    const selectedModelForResolution =
      selectedChatModel === "auto" && !chatModelPickedRef.current
        ? ""
        : selectedChatModel;
    const resolvedChatModel = resolveChatModelSelection({
      metadata,
      selectedChatModel: selectedModelForResolution,
    });
    if (resolvedChatModel && resolvedChatModel !== selectedChatModel) {
      setSelectedChatModelState(resolvedChatModel);
    }
  }, [metadata, selectedChatModel]);

  useEffect(() => {
    if (userPickedRef.current) {
      return;
    }
    if (!metadata || !preferredCountry || sending) {
      return;
    }
    if (!isKnownCountryValue(metadata, preferredCountry)) {
      return;
    }
    if (preferredCountry !== selectedCountry) {
      setSelectedCountryState(preferredCountry);
    }
  }, [metadata, preferredCountry, selectedCountry, sending]);

  useEffect(() => {
    if (!activeHandoffSearch) {
      consumedHandoffSearchRef.current = "";
      return;
    }
    if (!metadata) {
      return;
    }
    if (consumedHandoffSearchRef.current === activeHandoffSearch) {
      return;
    }

    const handoff = parseCountryChatHandoffSearch(activeHandoffSearch);
    if (!handoff.country && !handoff.chatModel && !handoff.question) {
      return;
    }

    consumedHandoffSearchRef.current = activeHandoffSearch;

    const nextCountry = handoff.country && isKnownCountryValue(metadata, handoff.country)
      ? handoff.country
      : (selectedCountry || resolveCountrySelection({
        metadata,
        preferredCountry,
        selectedCountry,
        userPicked: userPickedRef.current,
      }));
    const nextChatModel = handoff.chatModel && isKnownChatModelValue(metadata, handoff.chatModel)
      ? handoff.chatModel
      : resolveChatModelSelection({
        metadata,
        selectedChatModel,
      });

    if (nextCountry && nextCountry !== selectedCountry) {
      userPickedRef.current = true;
      setSelectedCountryState(nextCountry);
    }
    if (nextChatModel && nextChatModel !== selectedChatModel) {
      chatModelPickedRef.current = true;
      setSelectedChatModelState(nextChatModel);
    }
    if (handoff.question && nextCountry) {
      const handoffSessionKey = buildCountryChatSessionKey(nextCountry, nextChatModel);
      setDrafts((current) => ({
        ...current,
        [handoffSessionKey]: handoff.question,
      }));
    }
    setError("");
    void navigate({ pathname: location.pathname }, { replace: true });
  }, [
    location.pathname,
    location.search,
    activeHandoffSearch,
    metadata,
    navigate,
    preferredCountry,
    selectedChatModel,
    selectedCountry,
  ]);

  useEffect(() => {
    setCachedPageValue(CHAT_SESSIONS_CACHE_KEY, sessions, CHAT_CACHE_TTL_MS);
  }, [sessions]);

  useEffect(() => {
    setCachedPageValue(
      CHAT_UI_CACHE_KEY,
        {
          drafts,
          selectedCountry,
          selectedChatModel,
          widgetExpanded,
          widgetWidth,
          widgetHeight,
        },
        CHAT_CACHE_TTL_MS,
      );
  }, [
    drafts,
    selectedCountry,
    selectedChatModel,
    widgetExpanded,
    widgetWidth,
    widgetHeight,
  ]);

  const activeSessionKey = useMemo(
    () => buildCountryChatSessionKey(selectedCountry, selectedChatModel),
    [selectedCountry, selectedChatModel],
  );
  const activeSession = useMemo(
    () => (selectedCountry ? sessions[activeSessionKey] ?? EMPTY_SESSION : EMPTY_SESSION),
    [activeSessionKey, selectedCountry, sessions],
  );
  const draft = selectedCountry ? drafts[activeSessionKey] ?? "" : "";
  const chatModelOptions = useMemo(
    () => availableChatModels(metadata),
    [metadata],
  );
  const promptSuggestions = useMemo(() => {
    const fromResponse = activeSession.latestResponse?.suggestedPrompts;
    if (fromResponse?.length) return fromResponse;
    const lastAssistant = [...activeSession.messages].reverse().find(m => m.role === "assistant" && m.suggestedPrompts?.length);
    if (lastAssistant?.suggestedPrompts?.length) return lastAssistant.suggestedPrompts;
    return metadata?.suggestedPrompts ?? [];
  },
    [activeSession.latestResponse, activeSession.messages, metadata],
  );
  const providerSummary = activeSession.latestResponse?.provider
    ? [
        activeSession.latestResponse.provider.toUpperCase(),
        activeSession.latestResponse.model,
      ].filter(Boolean).join(" · ")
    : (metadata?.providerAvailable
      ? getChatModelLabel(metadata, selectedChatModel)
      : (metadata?.providerReason ?? "Using a local answer"));

  const setSelectedCountry = useCallback((country: string) => {
    userPickedRef.current = true;
    setSelectedCountryState(country);
    setError("");
  }, []);

  const setSelectedChatModel = useCallback((value: string) => {
    chatModelPickedRef.current = true;
    setSelectedChatModelState(value);
    setError("");
  }, []);

  const setDraft = useCallback((value: string) => {
    if (!selectedCountry) {
      return;
    }
    setDrafts((current) => ({
      ...current,
      [activeSessionKey]: value,
    }));
  }, [activeSessionKey, selectedCountry]);

  const loadNewsStatus = useCallback(
    async (country: string, mode: "initial" | "silent" = "initial") => {
      if (!country) {
        setNewsStatus(null);
        return;
      }
      if (mode === "initial") {
        setLoadingNewsStatus(true);
      }
      try {
        const response = await api.countryChatNewsStatus(country);
        setNewsStatus(response);
      } catch (reason: unknown) {
        if (mode === "initial") {
          setError(
            reason instanceof Error
              ? reason.message
              : String(reason),
          );
        }
      } finally {
        if (mode === "initial") {
          setLoadingNewsStatus(false);
        }
      }
    },
    [],
  );

  useEffect(() => {
    if (!selectedCountry) {
      setNewsStatus(null);
      return;
    }
    void loadNewsStatus(selectedCountry);
  }, [loadNewsStatus, selectedCountry]);

  const sendQuestion = useCallback(async (
    questionOverride?: string,
    options?: { refreshNews?: boolean },
  ) => {
    const country = selectedCountry;
    const sessionKey = buildCountryChatSessionKey(country, selectedChatModel);
    const question = String(questionOverride ?? drafts[sessionKey] ?? "").trim();
    if (!country || !question || sending) {
      return;
    }

    const currentSession = sessions[sessionKey] ?? EMPTY_SESSION;
    const userMessage: CountryChatTranscriptMessage = {
      id: `user-${Date.now()}`,
      role: "user",
      content: question,
    };
    const history = currentSession.messages.map<CountryChatTurn>((message) => ({
      role: message.role,
      content: message.content,
      extracted_params: message.extractedParams ?? undefined,
      intent_route: message.intentRoute ?? undefined,
    }));

    setSending(true);
    setError("");
    setDrafts((current) => ({
      ...current,
      [sessionKey]: "",
    }));

    const assistantId = `assistant-${Date.now()}`;
    const placeholderMessage: CountryChatTranscriptMessage = {
      id: assistantId,
      role: "assistant",
      content: "",
      country,
      question,
      provider: "deepseek",
      model: null,
      providerReason: null,
      answerMode: null,
      grounding: null,
      chartLinks: [],
      contextSnapshot: undefined,
      intents: [],
      focusedIntents: [],
      intentRoute: undefined,
      renderHints: [],
      extractedParams: null,
      executionPlan: null,
      sourcePlan: null,
      evidencePack: null,
      governanceTrace: null,
      structuredAnswer: null,
      auditId: null,
    };

    setSessions((current) => {
      const previous = current[sessionKey] ?? EMPTY_SESSION;
      return {
        ...current,
        [sessionKey]: {
          ...previous,
          messages: [...previous.messages, userMessage, placeholderMessage],
        },
      };
    });

    let streamedContent = "";

    const updateMessage = (updates: Partial<CountryChatTranscriptMessage>) => {
      setSessions((current) => {
        const previous = current[sessionKey] ?? EMPTY_SESSION;
        return {
          ...current,
          [sessionKey]: {
            ...previous,
            messages: previous.messages.map((m) =>
              m.id === assistantId ? { ...m, ...updates } : m,
            ),
          },
        };
      });
    };

    try {
      await api.countryChatStream(
        { country, question, history, model: selectedChatModel },
        (_statusText) => {
          updateMessage({ answerMode: "thinking" });
        },
        (token) => {
          streamedContent += token;
          updateMessage({ content: streamedContent });
        },
        (meta) => {
          updateMessage({
            provider: (meta.provider as string) || "deepseek",
            model: (meta.model as string) || null,
            intentRoute: (meta.intentRoute as string) || undefined,
            focusedIntents: (meta.focusedIntents as string[]) || [],
          });
        },
        (suggestions) => {
          updateMessage({
            answerMode: "grounded-model",
            suggestedPrompts: suggestions,
          });
        },
        (error) => {
          setError(error);
          updateMessage({
            content: streamedContent || `Could not answer: ${error}`,
            answerMode: "error",
            provider: "fallback",
          });
        },
      );
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      setError(msg);
      updateMessage({
        content: streamedContent || `Network error: ${msg}`,
        answerMode: "error",
        provider: "fallback",
      });
    } finally {
      setSending(false);
      void loadNewsStatus(country, "silent");
    }
  }, [drafts, loadNewsStatus, selectedChatModel, selectedCountry, sending, sessions]);

  const refreshCountryNews = useCallback(async () => {
    const country = selectedCountry;
    if (!country || refreshingNews) {
      return;
    }
    setRefreshingNews(true);
    setError("");
    try {
      const response = await api.countryChatNewsRefresh({
        country,
        persist: true,
      });
      setNewsStatus(response.status);
      setSessions((current) => mergeNewsPayloadIntoSessions(
        current,
        country,
        response.payload,
      ));
    } catch (reason: unknown) {
      setError(
        reason instanceof Error
          ? reason.message
          : String(reason),
      );
    } finally {
      setRefreshingNews(false);
    }
  }, [refreshingNews, selectedCountry]);

  const retryLatestQuestionWithFreshNews = useCallback(async () => {
    const latestQuestion = String(
      activeSession.latestResponse?.question
      ?? [...activeSession.messages]
        .reverse()
        .find((message) => message.role === "user")
        ?.content
      ?? "",
    ).trim();
    if (!latestQuestion) {
      return;
    }
    await sendQuestion(latestQuestion, { refreshNews: true });
  }, [activeSession.latestResponse, activeSession.messages, sendQuestion]);

  const value = useMemo<CountryChatContextValue>(() => ({
    availableChatModels: chatModelOptions,
    draft,
    error,
    latestResponse: activeSession.latestResponse,
    loadingMetadata,
    loadingNewsStatus,
    messages: activeSession.messages,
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
    setSelectedChatModel,
    setSelectedCountry,
    setWidgetExpanded,
    sendQuestion,
    widgetExpanded,
    widgetWidth,
    widgetHeight,
    setWidgetSize,
  }), [
    activeSession.latestResponse,
    activeSession.messages,
    chatModelOptions,
    draft,
    error,
    loadingMetadata,
    loadingNewsStatus,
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
    setSelectedChatModel,
    setSelectedCountry,
    sendQuestion,
    widgetExpanded,
    widgetWidth,
    widgetHeight,
    setWidgetSize,
  ]);

  return (
    <CountryChatContext.Provider value={value}>
      {children}
    </CountryChatContext.Provider>
  );
}

export function useCountryChatOptional() {
  return useContext(CountryChatContext);
}

export function useCountryChat() {
  const context = useCountryChatOptional();
  if (!context) {
    throw new Error("useCountryChat must be used within CountryChatProvider");
  }
  return context;
}
