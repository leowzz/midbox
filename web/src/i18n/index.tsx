import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react";
import { coreMessages, type CoreMessageKey } from "./messages/core";
import { optionMetaMessages, serviceDescMessages } from "./messages/metadata";

export type Locale = "zh" | "en";

export type TranslationParams = Record<string, string | number | undefined>;

export type LocaleMessages<K extends string = string> = Record<Locale, Record<K, string>>;

const STORAGE_KEY = "midbox-locale";

function readInitialLocale(): Locale {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    if (saved === "en" || saved === "zh") return saved;
  } catch {
    // ignore storage errors
  }
  return "zh";
}

export function interpolate(template: string, params?: TranslationParams): string {
  if (!params) return template;
  return template.replace(/\{(\w+)\}/g, (match, key: string) => {
    const val = params[key];
    return val === undefined ? match : String(val);
  });
}

export interface I18nContextValue {
  locale: Locale;
  setLocale: (next: Locale) => void;
  toggleLocale: () => void;
  t: (key: CoreMessageKey, params?: TranslationParams) => string;
  statusLabel: (state: string) => string;
  serviceDescription: (type: string, fallback?: string) => string;
  optionLabel: (serviceType: string, optionKey: string, fallback: string) => string;
  optionDescription: (serviceType: string, optionKey: string, fallback?: string) => string | undefined;
}

const I18nContext = createContext<I18nContextValue | null>(null);

export function I18nProvider({ children }: { children: ReactNode }) {
  const [locale, setLocaleState] = useState<Locale>(readInitialLocale);

  useEffect(() => {
    document.documentElement.lang = locale === "zh" ? "zh-CN" : "en";
    try {
      localStorage.setItem(STORAGE_KEY, locale);
    } catch {
      // ignore storage errors
    }
  }, [locale]);

  const setLocale = useCallback((next: Locale) => {
    setLocaleState(next);
  }, []);

  const toggleLocale = useCallback(() => {
    setLocaleState((prev) => (prev === "zh" ? "en" : "zh"));
  }, []);

  const t = useCallback(
    (key: CoreMessageKey, params?: TranslationParams) => {
      const table = coreMessages[locale];
      const template = table[key] ?? coreMessages.en[key] ?? key;
      return interpolate(template, params);
    },
    [locale],
  );

  const statusLabel = useCallback(
    (state: string) => {
      switch (state) {
        case "running":
          return t("status.running");
        case "stopped":
          return t("status.stopped");
        case "starting":
          return t("status.starting");
        case "error":
          return t("status.error");
        default:
          return state;
      }
    },
    [t],
  );

  const serviceDescription = useCallback(
    (type: string, fallback = "") => {
      if (locale === "en") return fallback || serviceDescMessages.en[type] || "";
      return serviceDescMessages[locale][type] ?? fallback;
    },
    [locale],
  );

  const optionLabel = useCallback(
    (serviceType: string, optionKey: string, fallback: string) => {
      if (locale === "en") return fallback;
      const entry = optionMetaMessages[locale][`${serviceType}.${optionKey}`];
      return entry?.label ?? fallback;
    },
    [locale],
  );

  const optionDescription = useCallback(
    (serviceType: string, optionKey: string, fallback?: string) => {
      if (locale === "en") return fallback;
      const entry = optionMetaMessages[locale][`${serviceType}.${optionKey}`];
      return entry?.description ?? fallback;
    },
    [locale],
  );

  const value = useMemo<I18nContextValue>(
    () => ({
      locale,
      setLocale,
      toggleLocale,
      t,
      statusLabel,
      serviceDescription,
      optionLabel,
      optionDescription,
    }),
    [locale, setLocale, toggleLocale, t, statusLabel, serviceDescription, optionLabel, optionDescription],
  );

  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
}

export function useI18n(): I18nContextValue {
  const ctx = useContext(I18nContext);
  if (!ctx) {
    throw new Error("useI18n must be used within an I18nProvider");
  }
  return ctx;
}

export function useScopedT<K extends string>(
  messages: LocaleMessages<K>,
): (key: K, params?: TranslationParams) => string {
  const { locale } = useI18n();
  return useCallback(
    (key: K, params?: TranslationParams) => {
      const template = messages[locale][key] ?? messages.en[key] ?? key;
      return interpolate(template, params);
    },
    [locale, messages],
  );
}
