import 'dotenv/config';
import express, { type Request, type Response } from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import { GoogleGenAI } from '@google/genai';
import {
  fetchTradingViewCandles,
  fetchTradingViewMarketStatuses,
  getCachedTradingViewStatuses,
  isForexSessionOpenBySchedule,
  listTradingViewMarketsWithStatus,
  TRADINGVIEW_FXCM_MARKETS,
  type DataProvider,
} from './tradingviewFeed.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const isProduction = process.env.NODE_ENV === 'production';

const DEFAULT_NXE_BASE_URL = 'http://138.252.125.215:8765';
const ALLOWED_TIMEFRAMES = new Set([5, 15, 30, 60, 120, 300, 900, 3600]);
const ASSET_PATTERN = /^[A-Za-z0-9_/()\-\s]{1,40}$/;

const ai = new GoogleGenAI({
  apiKey: process.env.GEMINI_API_KEY,
  httpOptions: { headers: { 'User-Agent': 'aistudio-build' } },
});

const modelCooldownUntil = new Map<string, number>();
const candleScanCache = new Map<string, { expiresAt: number; payload: Record<string, unknown> }>();

function parseCooldownMs(errorMessage: string): number {
  const match = errorMessage.match(/retry in\s+(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?/i);
  if (match && (match[1] || match[2] || match[3])) {
    const hours = Number(match[1] || 0);
    const minutes = Number(match[2] || 0);
    const seconds = Number(match[3] || 0);
    const ms = (hours * 3600 + minutes * 60 + seconds) * 1000;
    if (Number.isFinite(ms) && ms > 0) {
      return Math.min(ms, 6 * 60 * 60 * 1000);
    }
  }
  return 5 * 60 * 1000;
}

function isRateLimitError(error: unknown): boolean {
  const msg = error instanceof Error ? error.message : String(error);
  const status = (error as { status?: number })?.status;
  return (
    status === 429 ||
    msg.includes('429') ||
    msg.includes('RESOURCE_EXHAUSTED') ||
    msg.toLowerCase().includes('rate limit') ||
    msg.toLowerCase().includes('quota')
  );
}

function isTransientModelError(error: unknown): boolean {
  const msg = (error instanceof Error ? error.message : String(error)).toLowerCase();
  const status = (error as { status?: number })?.status;
  return (
    status === 503 ||
    status === 500 ||
    status === 504 ||
    msg.includes('503') ||
    msg.includes('504') ||
    msg.includes('unavailable') ||
    msg.includes('high demand') ||
    msg.includes('overloaded') ||
    msg.includes('deadline_exceeded') ||
    msg.includes('timed out') ||
    msg.includes('timeout')
  );
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      const err = new Error(`${label} timed out after ${Math.round(timeoutMs / 1000)}s`);
      (err as Error & { status?: number }).status = 504;
      reject(err);
    }, timeoutMs);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      },
    );
  });
}

interface RawCandle {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
}

interface MarketItem {
  symbol: string;
  name: string;
  payout?: number;
}

interface NxeCandlesResponse {
  ok: boolean;
  provider?: DataProvider;
  exchange?: string;
  tvSymbol?: string;
  asset?: string;
  symbol?: string;
  tf?: number;
  precision?: number;
  price?: number;
  direction?: string;
  remaining_sec?: number;
  server_time?: number;
  count?: number;
  candles?: RawCandle[];
  error?: string;
}

function parseDataProvider(input: unknown): DataProvider {
  return String(input || '').trim().toLowerCase() === 'tradingview' ? 'tradingview' : 'nxe';
}

function getEntryLeadThresholds(tf: number): { minStartLeadSec: number; minDeliveryLeadSec: number } {
  if (tf <= 5) return { minStartLeadSec: 2, minDeliveryLeadSec: 1 };
  if (tf <= 15) return { minStartLeadSec: 5, minDeliveryLeadSec: 2 };
  if (tf <= 30) return { minStartLeadSec: 9, minDeliveryLeadSec: 3 };
  return { minStartLeadSec: 10, minDeliveryLeadSec: 3 };
}

function buildLiveClockMeta(feedServerTime: number, rawTargetCandleTime: number, tf: number) {
  const realServerTime = Date.now() / 1000;
  const providerClockDriftSec = Math.round(realServerTime - feedServerTime);
  const displayTargetCandleTime =
    Math.abs(providerClockDriftSec) > 15
      ? Math.floor(realServerTime / tf) * tf + tf
      : rawTargetCandleTime;
  return {
    realServerTime,
    providerClockDriftSec,
    displayTargetCandleTime,
  };
}

async function fetchCandlesByProvider(
  provider: DataProvider,
  asset: string,
  tf: number,
  bypassCache = false,
): Promise<NxeCandlesResponse> {
  if (provider === 'tradingview') {
    const tvData = await fetchTradingViewCandles(asset, tf, 220, bypassCache);
    return tvData;
  }
  const nxeData = await fetchFromNxe<NxeCandlesResponse>('/api/v1/candles', {
    asset,
    tf,
    limit: 0,
  });
  return {
    ...nxeData,
    provider: 'nxe',
  };
}

function getValidatedNxeBaseUrl(): string | null {
  const raw = (process.env.NXE_BASE_URL || DEFAULT_NXE_BASE_URL).trim();
  try {
    const parsed = new URL(raw);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return null;
    }
    return parsed.origin + parsed.pathname.replace(/\/+$/, '');
  } catch {
    return null;
  }
}

function getNxeApiKey(): string {
  const token = (process.env.NXE_API_KEY || '').trim();
  if (!token || token === 'MY_NXE_API_KEY') {
    return '';
  }
  return token;
}

function parseTimeframe(input: unknown): number | null {
  if (typeof input === 'number' && ALLOWED_TIMEFRAMES.has(input)) {
    return input;
  }
  if (typeof input === 'string') {
    const trimmed = input.trim().toLowerCase();
    const labelMap: Record<string, number> = {
      '5s': 5,
      '15s': 15,
      '30s': 30,
      '1m': 60,
      '2m': 120,
      '5m': 300,
      '15m': 900,
      '1h': 3600,
    };
    if (Object.prototype.hasOwnProperty.call(labelMap, trimmed)) {
      return labelMap[trimmed] ?? null;
    }
    const numeric = Number(trimmed);
    if (Number.isInteger(numeric) && ALLOWED_TIMEFRAMES.has(numeric)) {
      return numeric;
    }
  }
  return null;
}

function sanitizeAsset(input: unknown): string | null {
  if (typeof input !== 'string') {
    return null;
  }
  const trimmed = input.trim();
  if (!ASSET_PATTERN.test(trimmed)) {
    return null;
  }
  return trimmed;
}

function clampPrecision(value: unknown, fallback = 5): number {
  const num = Number(value);
  if (!Number.isFinite(num)) return fallback;
  return Math.max(0, Math.min(10, Math.trunc(num)));
}

function sanitizeCandles(list: unknown): RawCandle[] {
  if (!Array.isArray(list)) return [];
  const clean: RawCandle[] = [];
  for (const item of list) {
    if (!item || typeof item !== 'object') continue;
    const c = item as Partial<RawCandle>;
    if (
      typeof c.time === 'number' &&
      Number.isFinite(c.time) &&
      typeof c.open === 'number' &&
      Number.isFinite(c.open) &&
      typeof c.high === 'number' &&
      Number.isFinite(c.high) &&
      typeof c.low === 'number' &&
      Number.isFinite(c.low) &&
      typeof c.close === 'number' &&
      Number.isFinite(c.close)
    ) {
      clean.push({ time: c.time, open: c.open, high: c.high, low: c.low, close: c.close });
    }
  }
  return clean;
}

function safeParseAiJson<T>(raw: string): T | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const unfenced = trimmed
    .replace(/^```(?:json)?\s*/i, '')
    .replace(/\s*```$/i, '')
    .trim();
  try {
    return JSON.parse(unfenced) as T;
  } catch {
    const start = unfenced.indexOf('{');
    const end = unfenced.lastIndexOf('}');
    if (start >= 0 && end > start) {
      try {
        return JSON.parse(unfenced.slice(start, end + 1)) as T;
      } catch {
        return null;
      }
    }
    return null;
  }
}

async function fetchFromNxe<T>(endpointPath: string, queryParams: Record<string, string | number> = {}): Promise<T> {
  const baseUrl = getValidatedNxeBaseUrl();
  if (!baseUrl) {
    const err = new Error('NXE_BASE_URL is invalid. Configure a valid http or https URL in Settings > Secrets.');
    (err as Error & { code?: string; status?: number }).code = 'NXE_CONFIG_INVALID';
    (err as Error & { status?: number }).status = 500;
    throw err;
  }

  const apiKey = getNxeApiKey();
  if (!apiKey) {
    const err = new Error('NXE_API_KEY is not configured. Add your NXE QX Chart API token in Settings > Secrets.');
    (err as Error & { code?: string; status?: number }).code = 'NXE_KEY_MISSING';
    (err as Error & { status?: number }).status = 503;
    throw err;
  }

  const url = new URL(`${baseUrl}${endpointPath}`);
  for (const [key, value] of Object.entries(queryParams)) {
    url.searchParams.set(key, String(value));
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 12000);

  try {
    const response = await fetch(url.toString(), {
      method: 'GET',
      headers: {
        'X-API-Key': apiKey,
        Accept: 'application/json',
      },
      signal: controller.signal,
    });

    if (!response.ok) {
      const bodyText = await response.text().catch(() => '');
      const message =
        response.status === 401 || response.status === 403
          ? 'NXE API rejected authentication. Verify your NXE_API_KEY in Settings > Secrets.'
          : `NXE API returned status ${response.status}${bodyText ? `: ${bodyText.slice(0, 160)}` : ''}`;
      const err = new Error(message);
      (err as Error & { code?: string; status?: number }).code =
        response.status === 401 || response.status === 403 ? 'NXE_AUTH_FAILED' : 'NXE_UPSTREAM_ERROR';
      (err as Error & { status?: number }).status = 502;
      throw err;
    }

    const data = (await response.json()) as T & { ok?: boolean; error?: string };
    if (data && typeof data === 'object' && 'ok' in data && data.ok === false) {
      const err = new Error(data.error || 'NXE API returned an error response.');
      (err as Error & { code?: string; status?: number }).code = 'NXE_UPSTREAM_ERROR';
      (err as Error & { status?: number }).status = 502;
      throw err;
    }

    return data;
  } catch (error) {
    if ((error as Error & { code?: string }).code) {
      throw error;
    }
    const isAbort = error instanceof Error && error.name === 'AbortError';
    const message = isAbort
      ? 'Timed out waiting for the NXE QX Chart API server.'
      : 'Could not reach the NXE QX Chart API server. Ensure the server is running and accessible.';
    const wrapped = new Error(message);
    (wrapped as Error & { code?: string; status?: number }).code = 'NXE_UNREACHABLE';
    (wrapped as Error & { status?: number }).status = 502;
    throw wrapped;
  } finally {
    clearTimeout(timer);
  }
}

function formatCandleAnatomy(candles: RawCandle[], precision: number): string {
  return candles
    .map((c, idx) => {
      const range = Math.max(c.high - c.low, Number.EPSILON);
      const body = Math.abs(c.close - c.open);
      const upperWick = c.high - Math.max(c.open, c.close);
      const lowerWick = Math.min(c.open, c.close) - c.low;
      const closePos = Math.round(((c.close - c.low) / range) * 100);
      const bodyPct = Math.round((body / range) * 100);
      const color = c.close > c.open ? 'G' : c.close < c.open ? 'R' : 'D';
      const label = idx === candles.length - 1 ? 'LIVE' : `-${candles.length - 1 - idx}`;
      return (
        `${label} | t=${c.time} | O:${c.open.toFixed(precision)} H:${c.high.toFixed(precision)} ` +
        `L:${c.low.toFixed(precision)} C:${c.close.toFixed(precision)} | ${color} ` +
        `body:${bodyPct}% uw:${Math.round((upperWick / range) * 100)}% lw:${Math.round((lowerWick / range) * 100)}% ` +
        `closePos:${closePos}%`
      );
    })
    .join('\n');
}

interface PriceZone {
  price: number;
  totalTouches: number;
  highTouches: number;
  lowTouches: number;
  rejections: number;
  reversals: number;
  breaks: number;
  respectRate: number;
  lastTouchAgo: number;
  strengthScore: number;
  isFlip: boolean;
  label: string;
}

interface HumanStructureAnalysis {
  text: string;
  nearestSupport: number;
  nearestResistance: number;
  supportTouches: number;
  resistanceTouches: number;
  reversalZone: number;
  chopScore: number;
  macroStructure: string;
  horizonAlignment: string;
  runningCandleSummary: string;
  patternCount: number;
  hasStrongLevelReaction: boolean;
  blockedAboveByStrongWall: boolean;
  blockedBelowByStrongWall: boolean;
  isClimaxIntoResLive: boolean;
  isClimaxIntoSupLive: boolean;
  isBullBreakoutLive: boolean;
  isBearBreakoutLive: boolean;
  isSpinningTopLive: boolean;
  trapWarnings: string[];
  liveEdgeScore: number;
  bullEvidence: number;
  bearEvidence: number;
  evidenceBias: 'BULLISH' | 'BEARISH' | 'NEUTRAL';
  hasOrderBlockTouch: boolean;
  hasFvgReaction: boolean;
  hasBreakRetest: boolean;
  isBullishRetestLive: boolean;
  isBearishRetestLive: boolean;
}

function findNearestRoundNumber(
  livePrice: number,
  precision: number,
): { level: number; distance: number; isMajor: boolean } {
  const majorStep = precision >= 4 ? 0.005 : precision === 3 ? 0.5 : precision === 2 ? 5 : precision === 1 ? 50 : 100;
  const minorStep = majorStep / 5; // catches .XX000/.XX100/.XX200/.XX300/.XX500/.XX800 institutional FX numbers
  const majorRounded = Math.round(livePrice / majorStep) * majorStep;
  const minorRounded = Math.round(livePrice / minorStep) * minorStep;
  const distMajor = Math.abs(livePrice - majorRounded);
  const distMinor = Math.abs(livePrice - minorRounded);
  const useMajor = distMajor <= distMinor * 1.35;
  return {
    level: Number((useMajor ? majorRounded : minorRounded).toFixed(precision)),
    distance: useMajor ? distMajor : distMinor,
    isMajor: useMajor,
  };
}

function clusterHorizontalZones(
  history: RawCandle[],
  livePrice: number,
  precision: number,
  avgBarRange: number,
): {
  topSupports: PriceZone[];
  topResistances: PriceZone[];
  nearestReversalZone: PriceZone | null;
} {
  const zoneTol = Math.max(avgBarRange * 0.45, Math.pow(10, -precision) * 2);
  const candidates: Array<{ price: number; side: 'H' | 'L'; index: number; rejected: boolean; reversed: boolean }> = [];

  for (let i = 2; i < history.length - 2; i += 1) {
    const prev2 = history[i - 2];
    const prev1 = history[i - 1];
    const curr = history[i];
    const next1 = history[i + 1];
    const next2 = history[i + 2];
    const range = Math.max(curr.high - curr.low, Number.EPSILON);
    const uw = (curr.high - Math.max(curr.open, curr.close)) / range;
    const lw = (Math.min(curr.open, curr.close) - curr.low) / range;

    const isSwingHigh = curr.high >= prev1.high && curr.high >= next1.high && (curr.high >= prev2.high || curr.high >= next2.high);
    const isSwingLow = curr.low <= prev1.low && curr.low <= next1.low && (curr.low <= prev2.low || curr.low <= next2.low);

    if (isSwingHigh) {
      const reversedDown = next1.close < curr.high && (next1.close < next1.open || next2.close < curr.close);
      candidates.push({ price: curr.high, side: 'H', index: i, rejected: uw >= 0.35, reversed: reversedDown });
    }
    if (isSwingLow) {
      const reversedUp = next1.close > curr.low && (next1.close > next1.open || next2.close > curr.close);
      candidates.push({ price: curr.low, side: 'L', index: i, rejected: lw >= 0.35, reversed: reversedUp });
    }

    // Body reversal flip point (where strong sellers turned to buyers or vice versa)
    const currBull = curr.close > curr.open;
    const nextBull = next1.close > next1.open;
    const currBody = Math.abs(curr.close - curr.open);
    const nextBody = Math.abs(next1.close - next1.open);
    if (currBull !== nextBull && currBody >= avgBarRange * 0.4 && nextBody >= avgBarRange * 0.4) {
      candidates.push({
        price: curr.close,
        side: currBull ? 'H' : 'L',
        index: i,
        rejected: false,
        reversed: true,
      });
    }
  }

  // Cluster close candidates into horizontal SNR zones
  const clusters: Array<{
    prices: number[];
    highTouches: number;
    lowTouches: number;
    rejections: number;
    reversals: number;
    lastIdx: number;
  }> = [];

  for (const pt of candidates) {
    let bestCluster = -1;
    let bestDist = Infinity;
    for (let c = 0; c < clusters.length; c += 1) {
      const avg = clusters[c].prices.reduce((a, b) => a + b, 0) / clusters[c].prices.length;
      const dist = Math.abs(pt.price - avg);
      if (dist <= zoneTol && dist < bestDist) {
        bestDist = dist;
        bestCluster = c;
      }
    }
    if (bestCluster >= 0) {
      const cl = clusters[bestCluster];
      cl.prices.push(pt.price);
      if (pt.side === 'H') cl.highTouches += 1;
      else cl.lowTouches += 1;
      if (pt.rejected) cl.rejections += 1;
      if (pt.reversed) cl.reversals += 1;
      if (pt.index > cl.lastIdx) cl.lastIdx = pt.index;
    } else {
      clusters.push({
        prices: [pt.price],
        highTouches: pt.side === 'H' ? 1 : 0,
        lowTouches: pt.side === 'L' ? 1 : 0,
        rejections: pt.rejected ? 1 : 0,
        reversals: pt.reversed ? 1 : 0,
        lastIdx: pt.index,
      });
    }
  }

  const zones: PriceZone[] = clusters.map((cl) => {
    const center = cl.prices.reduce((a, b) => a + b, 0) / cl.prices.length;
    const totalTouches = cl.prices.length;
    const lastTouchAgo = Math.max(0, history.length - 1 - cl.lastIdx);
    const isFlip = cl.highTouches >= 1 && cl.lowTouches >= 1 && totalTouches >= 3;

    // Count how many recent closed candles cleanly sliced straight through this level vs held it
    let breaks = 0;
    const scanStart = Math.max(1, history.length - 60);
    for (let i = scanStart; i < history.length; i += 1) {
      const c = history[i];
      const bodyCrossed = (c.open < center && c.close > center + zoneTol * 0.25) || (c.open > center && c.close < center - zoneTol * 0.25);
      const bodySize = Math.abs(c.close - c.open);
      if (bodyCrossed && bodySize >= avgBarRange * 0.55) {
        breaks += 1;
      }
    }

    const respectRate = Math.min(
      100,
      Math.max(15, Math.round(((cl.rejections + cl.reversals) / Math.max(totalTouches * 1.2 + breaks * 0.9, 1)) * 100)),
    );
    const recencyBonus = lastTouchAgo <= 18 ? 1.6 : lastTouchAgo <= 45 ? 0.9 : 0.2;
    const strengthScore =
      totalTouches * 1.45 +
      cl.rejections * 1.25 +
      cl.reversals * 1.15 +
      (isFlip ? 2.4 : 0) +
      recencyBonus -
      breaks * 0.85;

    const label =
      breaks >= 3 && totalTouches <= breaks + 1
        ? 'Weak / Sliced'
        : isFlip
          ? 'S↔R Flip'
          : totalTouches >= 4
            ? 'Major Wall'
            : totalTouches >= 3
              ? 'Strong Level'
              : totalTouches === 2
                ? 'Tested Zone'
                : 'Minor Pivot';

    return {
      price: Number(center.toFixed(precision)),
      totalTouches,
      highTouches: cl.highTouches,
      lowTouches: cl.lowTouches,
      rejections: cl.rejections,
      reversals: cl.reversals,
      breaks,
      respectRate,
      lastTouchAgo,
      strengthScore,
      isFlip,
      label,
    };
  });

  const maxSearchDist = avgBarRange * 14;
  const nearZones = zones.filter((z) => Math.abs(z.price - livePrice) <= maxSearchDist || z.totalTouches >= 3);

  const topSupports = nearZones
    .filter((z) => z.price <= livePrice + zoneTol * 0.35)
    .sort((a, b) => {
      const distA = Math.abs(livePrice - a.price) / Math.max(avgBarRange, Number.EPSILON);
      const distB = Math.abs(livePrice - b.price) / Math.max(avgBarRange, Number.EPSILON);
      return b.strengthScore - distB * 0.45 - (a.strengthScore - distA * 0.45);
    })
    .slice(0, 3);

  const topResistances = nearZones
    .filter((z) => z.price >= livePrice - zoneTol * 0.35)
    .sort((a, b) => {
      const distA = Math.abs(a.price - livePrice) / Math.max(avgBarRange, Number.EPSILON);
      const distB = Math.abs(b.price - livePrice) / Math.max(avgBarRange, Number.EPSILON);
      return b.strengthScore - distB * 0.45 - (a.strengthScore - distA * 0.45);
    })
    .slice(0, 3);

  const nearestReversalZone =
    zones
      .filter((z) => z.totalTouches >= 2 && z.respectRate >= 35)
      .sort((a, b) => {
        const distA = Math.abs(a.price - livePrice) / Math.max(avgBarRange, Number.EPSILON);
        const distB = Math.abs(b.price - livePrice) / Math.max(avgBarRange, Number.EPSILON);
        return b.strengthScore - distB * 0.55 - (a.strengthScore - distA * 0.55);
      })[0] ?? null;

  return { topSupports, topResistances, nearestReversalZone };
}

function summarizeRawStructure(
  previousMarket: RawCandle[],
  runningCandle: RawCandle,
  precision: number,
  tf: number,
  remainingSec: number,
): HumanStructureAnalysis {
  const livePrice = runningCandle.close;
  const macro = previousMarket.slice(-180);
  const recent60 = previousMarket.slice(-60);
  const recent20 = previousMarket.slice(-20);
  const recent10 = previousMarket.slice(-10);
  const recent6 = previousMarket.slice(-6);

  const avgRange = (list: RawCandle[]) => {
    if (list.length === 0) return 0;
    let sum = 0;
    for (const c of list) sum += c.high - c.low;
    return sum / list.length;
  };
  const range10 = avgRange(recent10);
  const range20 = avgRange(recent20);
  const rangePrior40 = avgRange(recent60.slice(0, Math.max(1, recent60.length - 20)));
  const rangeRatio = rangePrior40 > 0 ? range10 / rangePrior40 : 1;
  const baseRange = Math.max(range20 || range10, Number.EPSILON);
  const zoneTol = Math.max(baseRange * 0.42, Number.EPSILON);

  // 1. Deep multi-touch horizontal SNR zones across last 180 candles
  const { topSupports, topResistances, nearestReversalZone } = clusterHorizontalZones(
    macro,
    livePrice,
    precision,
    baseRange,
  );
  const fallbackHigh = Math.max(...recent60.slice(-30).map((c) => c.high));
  const fallbackLow = Math.min(...recent60.slice(-30).map((c) => c.low));
  const primarySupport: PriceZone = topSupports[0] ?? {
    price: Number(fallbackLow.toFixed(precision)),
    totalTouches: 1,
    highTouches: 0,
    lowTouches: 1,
    rejections: 0,
    reversals: 0,
    breaks: 0,
    respectRate: 50,
    lastTouchAgo: 0,
    strengthScore: 1,
    isFlip: false,
    label: 'Minor Swing Low',
  };
  const primaryResistance: PriceZone = topResistances[0] ?? {
    price: Number(fallbackHigh.toFixed(precision)),
    totalTouches: 1,
    highTouches: 1,
    lowTouches: 0,
    rejections: 0,
    reversals: 0,
    breaks: 0,
    respectRate: 50,
    lastTouchAgo: 0,
    strengthScore: 1,
    isFlip: false,
    label: 'Minor Swing High',
  };

  // 2. Macro Trend Structure (HH/HL vs LH/LL vs Range Box vs CHoCH/BOS)
  const majorHighs: Array<{ idx: number; price: number }> = [];
  const majorLows: Array<{ idx: number; price: number }> = [];
  for (let i = 3; i < macro.length - 3; i += 1) {
    const c = macro[i];
    const windowSlice = macro.slice(i - 3, i + 4);
    if (windowSlice.every((w) => c.high >= w.high)) majorHighs.push({ idx: i, price: c.high });
    if (windowSlice.every((w) => c.low <= w.low)) majorLows.push({ idx: i, price: c.low });
  }
  const last2Highs = majorHighs.slice(-2);
  const last2Lows = majorLows.slice(-2);
  let macroStructure = 'Sideways / Transition';
  let bosNote = 'No fresh BOS/CHoCH on latest close';
  const lastClosed = previousMarket[previousMarket.length - 1];
  const prevClosed = previousMarket[previousMarket.length - 2];
  const prev2Closed = previousMarket[previousMarket.length - 3];

  if (last2Highs.length === 2 && last2Lows.length === 2) {
    const hh = last2Highs[1].price > last2Highs[0].price;
    const hl = last2Lows[1].price > last2Lows[0].price;
    const lh = last2Highs[1].price < last2Highs[0].price;
    const ll = last2Lows[1].price < last2Lows[0].price;
    if (hh && hl) macroStructure = 'Clean Uptrend (HH/HL)';
    else if (lh && ll) macroStructure = 'Clean Downtrend (LH/LL)';
    else if (!hh && hl) macroStructure = 'Ascending Compression (LH/HL)';
    else if (hh && !hl) macroStructure = 'Expanding Range (HH/LL)';
    else macroStructure = 'Horizontal Range Box';

    if (lastClosed && lastClosed.close > last2Highs[1].price) {
      bosNote = lh
        ? `Fresh Bullish CHoCH (closed above swing high ${last2Highs[1].price.toFixed(precision)})`
        : `Fresh Bullish BOS (closed above swing high ${last2Highs[1].price.toFixed(precision)})`;
    } else if (lastClosed && lastClosed.close < last2Lows[1].price) {
      bosNote = hh
        ? `Fresh Bearish CHoCH (closed below swing low ${last2Lows[1].price.toFixed(precision)})`
        : `Fresh Bearish BOS (closed below swing low ${last2Lows[1].price.toFixed(precision)})`;
    }
  }

  // 3. Multi-Horizon Direction Alignment (60-bar macro vs 20-bar swing vs 6-bar micro vs running candle)
  const netMove = (list: RawCandle[]) => (list.length >= 2 ? list[list.length - 1].close - list[0].open : 0);
  const biasOf = (val: number, threshold: number): 'UP' | 'DOWN' | 'FLAT' =>
    val > threshold ? 'UP' : val < -threshold ? 'DOWN' : 'FLAT';

  const macroBias = biasOf(netMove(recent60), baseRange * 1.4);
  const swingBias = biasOf(netMove(recent20), baseRange * 0.9);
  const microBias = biasOf(netMove(recent6), baseRange * 0.45);
  const liveDir: 'UP' | 'DOWN' | 'FLAT' =
    runningCandle.close > runningCandle.open ? 'UP' : runningCandle.close < runningCandle.open ? 'DOWN' : 'FLAT';

  let horizonAlignment = 'MIXED / TRANSITION';
  if (macroBias === 'UP' && swingBias === 'UP' && microBias === 'UP') {
    horizonAlignment = 'ALIGNED BULLISH (60/20/6 bars up)';
  } else if (macroBias === 'DOWN' && swingBias === 'DOWN' && microBias === 'DOWN') {
    horizonAlignment = 'ALIGNED BEARISH (60/20/6 bars down)';
  } else if (macroBias === 'UP' && swingBias === 'UP' && microBias === 'DOWN') {
    horizonAlignment = 'PULLBACK IN UPTREND (watch support bounce)';
  } else if (macroBias === 'DOWN' && swingBias === 'DOWN' && microBias === 'UP') {
    horizonAlignment = 'PULLBACK IN DOWNTREND (watch resistance reject)';
  } else if (macroBias !== 'FLAT' && swingBias !== 'FLAT' && macroBias !== swingBias) {
    horizonAlignment = 'CONFLICTING HORIZONS (macro vs swing clash)';
  } else if (macroBias === 'FLAT' && swingBias === 'FLAT') {
    horizonAlignment = 'HORIZONTAL BOX / RANGING';
  }

  // 4. Buyer vs Seller Psychology (Body Power + Wick Rejection Pressure)
  let greenBodySum = 0;
  let redBodySum = 0;
  let greenCount = 0;
  let redCount = 0;
  let upperWickSum = 0;
  let lowerWickSum = 0;
  for (const c of recent20) {
    const body = Math.abs(c.close - c.open);
    const uw = c.high - Math.max(c.open, c.close);
    const lw = Math.min(c.open, c.close) - c.low;
    upperWickSum += uw;
    lowerWickSum += lw;
    if (c.close > c.open) {
      greenBodySum += body;
      greenCount += 1;
    } else if (c.close < c.open) {
      redBodySum += body;
      redCount += 1;
    }
  }
  const totalBody = Math.max(greenBodySum + redBodySum, Number.EPSILON);
  const buyerPowerPct = Math.round((greenBodySum / totalBody) * 100);
  const sellerPowerPct = 100 - buyerPowerPct;
  const totalWick = Math.max(upperWickSum + lowerWickSum, Number.EPSILON);
  const upperRejPct = Math.round((upperWickSum / totalWick) * 100);
  const lowerRejPct = 100 - upperRejPct;
  const controlLabel =
    buyerPowerPct >= 58
      ? `Buyers controlling impulse (${buyerPowerPct}% body power)`
      : sellerPowerPct >= 58
        ? `Sellers controlling impulse (${sellerPowerPct}% body power)`
        : `Balanced tug-of-war (Buyers ${buyerPowerPct}% vs Sellers ${sellerPowerPct}%)`;

  // 5. Recent Price Gaps / Imbalances (critical for binary/OTC precision)
  const gapNotes: string[] = [];
  const gapThreshold = baseRange * 0.14;
  for (let i = Math.max(1, previousMarket.length - 8); i < previousMarket.length; i += 1) {
    const gap = previousMarket[i].open - previousMarket[i - 1].close;
    if (Math.abs(gap) >= gapThreshold) {
      const barsAgo = previousMarket.length - i;
      gapNotes.push(`${gap > 0 ? 'Gap UP' : 'Gap DOWN'} ${Math.abs(gap).toFixed(precision)} (-${barsAgo} bar)`);
    }
  }

  // 6. Noise / Chop Check (last 10 closed candles)
  let dojiCount = 0;
  let flips = 0;
  let prevDir = 0;
  for (const c of recent10) {
    const r = Math.max(c.high - c.low, Number.EPSILON);
    const bodyPct = Math.abs(c.close - c.open) / r;
    const dir = c.close > c.open ? 1 : c.close < c.open ? -1 : 0;
    if (bodyPct <= 0.16 || dir === 0) dojiCount += 1;
    if (prevDir !== 0 && dir !== 0 && dir !== prevDir) flips += 1;
    if (dir !== 0) prevDir = dir;
  }
  const chopScore = Math.min(100, dojiCount * 14 + flips * 8);

  // 7. Consecutive Closed Streak & Pullback Rhythm
  let streakCount = 0;
  let streakDir = 0;
  for (let i = previousMarket.length - 1; i >= 0; i -= 1) {
    const d = previousMarket[i].close > previousMarket[i].open ? 1 : previousMarket[i].close < previousMarket[i].open ? -1 : 0;
    if (d === 0) break;
    if (streakDir === 0) {
      streakDir = d;
      streakCount = 1;
    } else if (d === streakDir) {
      streakCount += 1;
    } else {
      break;
    }
  }
  const streakText =
    streakCount === 0 ? 'Neutral/Doji' : `${streakCount} consecutive ${streakDir > 0 ? 'GREEN' : 'RED'}`;

  // 8. DEEP RUNNING CANDLE LIVE ANATOMY (Read FIRST like a live human trader!)
  const elapsedSec = Math.max(0, tf - remainingSec);
  const elapsedPct = Math.min(100, Math.round((elapsedSec / Math.max(tf, 1)) * 100));
  const timingPhase =
    elapsedPct < 30
      ? 'EARLY FORMATION (noisy — confirm structure carefully)'
      : elapsedPct <= 75
        ? 'MID-CANDLE DEVELOPMENT (watch live wick vs body intent)'
        : 'FINAL CONFIRMATION WINDOW (high-signal close lock)';

  const rcRange = Math.max(runningCandle.high - runningCandle.low, Number.EPSILON);
  const rcBody = Math.abs(runningCandle.close - runningCandle.open);
  const rcBodyPct = Math.round((rcBody / rcRange) * 100);
  const rcUpper = Math.round(((runningCandle.high - Math.max(runningCandle.open, runningCandle.close)) / rcRange) * 100);
  const rcLower = Math.round(((Math.min(runningCandle.open, runningCandle.close) - runningCandle.low) / rcRange) * 100);
  const rcClosePos = Math.round(((runningCandle.close - runningCandle.low) / rcRange) * 100);
  const rcSizeRatio = rcRange / baseRange;
  const rcColor = runningCandle.close > runningCandle.open ? 'GREEN' : runningCandle.close < runningCandle.open ? 'RED' : 'DOJI';
  const rcGap = lastClosed ? runningCandle.open - lastClosed.close : 0;
  const rcHasGap = lastClosed ? Math.abs(rcGap) >= gapThreshold * 0.8 : false;

  const isSpinningTopLive = rcBodyPct <= 24 && rcUpper >= 28 && rcLower >= 28;
  const isBreakAbovePriorHigh = Boolean(lastClosed && runningCandle.close > lastClosed.high);
  const isBreakBelowPriorLow = Boolean(lastClosed && runningCandle.close < lastClosed.low);
  const isInsidePriorBar = Boolean(lastClosed && runningCandle.high <= lastClosed.high && runningCandle.low >= lastClosed.low);
  const isEngulfingBullLive = Boolean(
    lastClosed &&
      lastClosed.close < lastClosed.open &&
      runningCandle.close > runningCandle.open &&
      runningCandle.close > lastClosed.open &&
      runningCandle.open <= lastClosed.close,
  );
  const isEngulfingBearLive = Boolean(
    lastClosed &&
      lastClosed.close > lastClosed.open &&
      runningCandle.close < runningCandle.open &&
      runningCandle.close < lastClosed.open &&
      runningCandle.open >= lastClosed.close,
  );
  const isLiveFakeoutHigh = Boolean(
    lastClosed && runningCandle.high > lastClosed.high && runningCandle.close < lastClosed.high && rcUpper >= 35,
  );
  const isLiveFakeoutLow = Boolean(
    lastClosed && runningCandle.low < lastClosed.low && runningCandle.close > lastClosed.low && rcLower >= 35,
  );

  const rcTouchedSup = Math.abs(runningCandle.low - primarySupport.price) <= zoneTol * 1.1 && rcLower >= 32;
  const rcTouchedRes = Math.abs(runningCandle.high - primaryResistance.price) <= zoneTol * 1.1 && rcUpper >= 32;
  const isBullBreakoutLive =
    rcColor === 'GREEN' &&
    rcBodyPct >= 60 &&
    rcClosePos >= 78 &&
    runningCandle.close > primaryResistance.price + zoneTol * 0.12 &&
    primaryResistance.totalTouches >= 2;
  const isBearBreakoutLive =
    rcColor === 'RED' &&
    rcBodyPct >= 60 &&
    rcClosePos <= 22 &&
    runningCandle.close < primarySupport.price - zoneTol * 0.12 &&
    primarySupport.totalTouches >= 2;

  const isClimaxSpikeLive = rcSizeRatio >= 1.85 && rcBodyPct >= 65;
  const nearSupport = Math.abs(livePrice - primarySupport.price) <= zoneTol * 1.4;
  const nearResistance = Math.abs(livePrice - primaryResistance.price) <= zoneTol * 1.4;
  const isClimaxIntoResLive = isClimaxSpikeLive && rcColor === 'GREEN' && nearResistance;
  const isClimaxIntoSupLive = isClimaxSpikeLive && rcColor === 'RED' && nearSupport;

  const rcEvents: string[] = [];
  if (rcHasGap) rcEvents.push(`Open ${rcGap > 0 ? 'GAPPED UP' : 'GAPPED DOWN'} ${Math.abs(rcGap).toFixed(precision)}`);
  if (rcTouchedSup) rcEvents.push('REJECTING SUPPORT LIVE (lower wick bounce)');
  if (rcTouchedRes) rcEvents.push('REJECTING RESISTANCE LIVE (upper wick push-down)');
  if (isBullBreakoutLive) rcEvents.push('CLEAN BULLISH BREAKOUT pushing above resistance');
  if (isBearBreakoutLive) rcEvents.push('CLEAN BEARISH BREAKOUT slicing below support');
  if (isEngulfingBullLive) rcEvents.push('LIVE BULLISH ENGULFING prior red candle');
  if (isEngulfingBearLive) rcEvents.push('LIVE BEARISH ENGULFING prior green candle');
  if (isLiveFakeoutHigh) rcEvents.push('LIVE FAKEOUT/SWEEP above prior high');
  if (isLiveFakeoutLow) rcEvents.push('LIVE FAKEOUT/SWEEP below prior low');
  if (isBreakAbovePriorHigh && !isLiveFakeoutHigh) rcEvents.push('Trading above prior candle high');
  if (isBreakBelowPriorLow && !isLiveFakeoutLow) rcEvents.push('Trading below prior candle low');
  if (isInsidePriorBar) rcEvents.push('Inside prior candle range (compression)');
  if (isSpinningTopLive) rcEvents.push('SPINNING-TOP INDECISION (both wicks fighting)');
  if (isClimaxIntoResLive) rcEvents.push('CLIMAX GREEN SPIKE straight into Resistance (exhaustion risk!)');
  if (isClimaxIntoSupLive) rcEvents.push('CLIMAX RED SPIKE straight into Support (exhaustion risk!)');

  const runningCandleSummary =
    `${rcColor} bar | ${elapsedPct}% elapsed (${timingPhase}) | body:${rcBodyPct}% uw:${rcUpper}% lw:${rcLower}% closePos:${rcClosePos}% | size:${rcSizeRatio.toFixed(2)}x avg` +
    (rcEvents.length > 0 ? ` | ${rcEvents.join('; ')}` : ' | Normal steady body development');

  // 9. Active Chart & Candle Patterns (Location-aware!)
  const patternFacts: string[] = [];
  let hasStrongLevelReaction = false;

  if (lastClosed && prevClosed) {
    const lcRange = Math.max(lastClosed.high - lastClosed.low, Number.EPSILON);
    const lcBody = Math.abs(lastClosed.close - lastClosed.open);
    const lcBodyPct = lcBody / lcRange;
    const lcUpper = (lastClosed.high - Math.max(lastClosed.open, lastClosed.close)) / lcRange;
    const lcLower = (Math.min(lastClosed.open, lastClosed.close) - lastClosed.low) / lcRange;
    const lastBull = lastClosed.close > lastClosed.open;
    const lastBear = lastClosed.close < lastClosed.open;
    const prevBull = prevClosed.close > prevClosed.open;
    const prevBear = prevClosed.close < prevClosed.open;
    const lcTouchedSup = Math.abs(lastClosed.low - primarySupport.price) <= zoneTol * 1.25;
    const lcTouchedRes = Math.abs(lastClosed.high - primaryResistance.price) <= zoneTol * 1.25;

    if (lastBull && prevBear && lastClosed.close >= prevClosed.open && lastClosed.open <= prevClosed.close) {
      const loc = lcTouchedSup || nearSupport ? ' AT STRONG SUPPORT' : ' (mid-range)';
      patternFacts.push(`Bullish Engulfing${loc}`);
      if (lcTouchedSup && primarySupport.totalTouches >= 2) hasStrongLevelReaction = true;
    }
    if (lastBear && prevBull && lastClosed.close <= prevClosed.open && lastClosed.open >= prevClosed.close) {
      const loc = lcTouchedRes || nearResistance ? ' AT STRONG RESISTANCE' : ' (mid-range)';
      patternFacts.push(`Bearish Engulfing${loc}`);
      if (lcTouchedRes && primaryResistance.totalTouches >= 2) hasStrongLevelReaction = true;
    }
    if (lcLower >= 0.5 && lcBodyPct <= 0.35) {
      patternFacts.push(
        `Bullish Rejection Pin/Hammer (${Math.round(lcLower * 100)}% lower wick)${lcTouchedSup ? ' off Support' : ''}`,
      );
      if (lcTouchedSup) hasStrongLevelReaction = true;
    }
    if (lcUpper >= 0.5 && lcBodyPct <= 0.35) {
      patternFacts.push(
        `Bearish Shooting Star/Pin (${Math.round(lcUpper * 100)}% upper wick)${lcTouchedRes ? ' off Resistance' : ''}`,
      );
      if (lcTouchedRes) hasStrongLevelReaction = true;
    }
    if (lastClosed.low < prevClosed.low && lastClosed.close > prevClosed.low) {
      patternFacts.push('Liquidity Sweep below prior low & reclaim');
      if (lcTouchedSup) hasStrongLevelReaction = true;
    }
    if (lastClosed.high > prevClosed.high && lastClosed.close < prevClosed.high) {
      patternFacts.push('Liquidity Sweep above prior high & rejection');
      if (lcTouchedRes) hasStrongLevelReaction = true;
    }
    if (lastClosed.high <= prevClosed.high && lastClosed.low >= prevClosed.low) {
      patternFacts.push('Inside Bar compression');
    }

    // 3-bar Morning/Evening Star style reversal
    if (prev2Closed) {
      const p2Bull = prev2Closed.close > prev2Closed.open;
      const p2Bear = prev2Closed.close < prev2Closed.open;
      const p1Range = Math.max(prevClosed.high - prevClosed.low, Number.EPSILON);
      const p1Small = Math.abs(prevClosed.close - prevClosed.open) / p1Range <= 0.35;
      if (p2Bear && p1Small && lastBull && lastClosed.close > (prev2Closed.open + prev2Closed.close) / 2) {
        patternFacts.push('3-Bar Morning Star bullish reversal');
        if (nearSupport || lcTouchedSup) hasStrongLevelReaction = true;
      }
      if (p2Bull && p1Small && lastBear && lastClosed.close < (prev2Closed.open + prev2Closed.close) / 2) {
        patternFacts.push('3-Bar Evening Star bearish reversal');
        if (nearResistance || lcTouchedRes) hasStrongLevelReaction = true;
      }
    }

    // Shrinking exhaustion bodies into a wall
    const last3 = previousMarket.slice(-3);
    if (last3.length === 3) {
      const b0 = Math.abs(last3[0].close - last3[0].open);
      const b1 = Math.abs(last3[1].close - last3[1].open);
      const b2 = Math.abs(last3[2].close - last3[2].open);
      const allGreen = last3.every((c) => c.close > c.open);
      const allRed = last3.every((c) => c.close < c.open);
      if (allGreen && b0 > b1 && b1 > b2 && b0 > baseRange * 0.3) {
        patternFacts.push(`Buyer Exhaustion (shrinking green bodies${nearResistance ? ' right into resistance' : ''})`);
      }
      if (allRed && b0 > b1 && b1 > b2 && b0 > baseRange * 0.3) {
        patternFacts.push(`Seller Exhaustion (shrinking red bodies${nearSupport ? ' right into support' : ''})`);
      }
    }
  }

  // Double Top / Double Bottom check across last 35 candles
  const recentHighs = majorHighs.filter((h) => h.idx >= macro.length - 35);
  const recentLows = majorLows.filter((l) => l.idx >= macro.length - 35);
  if (recentHighs.length >= 2) {
    const hA = recentHighs[recentHighs.length - 2];
    const hB = recentHighs[recentHighs.length - 1];
    if (Math.abs(hA.price - hB.price) <= zoneTol * 1.1 && hB.idx - hA.idx >= 4) {
      patternFacts.push(`Double Top structure near ${((hA.price + hB.price) / 2).toFixed(precision)}`);
      if (nearResistance) hasStrongLevelReaction = true;
    }
  }
  if (recentLows.length >= 2) {
    const lA = recentLows[recentLows.length - 2];
    const lB = recentLows[recentLows.length - 1];
    if (Math.abs(lA.price - lB.price) <= zoneTol * 1.1 && lB.idx - lA.idx >= 4) {
      patternFacts.push(`Double Bottom structure near ${((lA.price + lB.price) / 2).toFixed(precision)}`);
      if (nearSupport) hasStrongLevelReaction = true;
    }
  }

  if (rcTouchedSup && primarySupport.totalTouches >= 2) hasStrongLevelReaction = true;
  if (rcTouchedRes && primaryResistance.totalTouches >= 2) hasStrongLevelReaction = true;
  if (isLiveFakeoutLow && nearSupport) hasStrongLevelReaction = true;
  if (isLiveFakeoutHigh && nearResistance) hasStrongLevelReaction = true;

  const roundNum = findNearestRoundNumber(livePrice, precision);
  const nearRoundNumber = roundNum.distance <= zoneTol * 0.65;
  const roomToRes = Math.max(0, primaryResistance.price - livePrice);
  const roomToSup = Math.max(0, livePrice - primarySupport.price);
  const roomToResInBars = roomToRes / baseRange;
  const roomToSupInBars = roomToSup / baseRange;
  const rangeSpan = Math.max(primaryResistance.price - primarySupport.price, Number.EPSILON);
  const posInRangePct = Math.round((roomToSup / rangeSpan) * 100);

  // 9b. Additional high-accuracy binary candle patterns (Piercing Line, Dark Cloud, Tweezer, Railroad, Marubozu)
  let recentBullPattern = false;
  let recentBearPattern = false;
  for (const pf of patternFacts) {
    if (
      pf.includes('Bullish') ||
      pf.includes('Morning Star') ||
      pf.includes('Double Bottom') ||
      pf.includes('Seller Exhaustion') ||
      pf.includes('below prior low')
    ) {
      recentBullPattern = true;
    }
    if (
      pf.includes('Bearish') ||
      pf.includes('Evening Star') ||
      pf.includes('Double Top') ||
      pf.includes('Buyer Exhaustion') ||
      pf.includes('above prior high')
    ) {
      recentBearPattern = true;
    }
  }

  if (lastClosed && prevClosed) {
    const lcRange = Math.max(lastClosed.high - lastClosed.low, Number.EPSILON);
    const lcBody = Math.abs(lastClosed.close - lastClosed.open);
    const lcBodyPct = lcBody / lcRange;
    const pcRange = Math.max(prevClosed.high - prevClosed.low, Number.EPSILON);
    const pcBody = Math.abs(prevClosed.close - prevClosed.open);
    const pcBodyPct = pcBody / pcRange;
    const lastBull = lastClosed.close > lastClosed.open;
    const lastBear = lastClosed.close < lastClosed.open;
    const prevBull = prevClosed.close > prevClosed.open;
    const prevBear = prevClosed.close < prevClosed.open;
    const prevMid = (prevClosed.open + prevClosed.close) / 2;

    // Piercing Line / Dark Cloud Cover
    if (prevBear && lastBull && pcBodyPct >= 0.45 && lastClosed.open <= prevClosed.close && lastClosed.close > prevMid && lastClosed.close < prevClosed.open) {
      patternFacts.push(`Bullish Piercing Line${nearSupport ? ' at Support' : ''}`);
      recentBullPattern = true;
      if (nearSupport) hasStrongLevelReaction = true;
    }
    if (prevBull && lastBear && pcBodyPct >= 0.45 && lastClosed.open >= prevClosed.close && lastClosed.close < prevMid && lastClosed.close > prevClosed.open) {
      patternFacts.push(`Bearish Dark Cloud Cover${nearResistance ? ' at Resistance' : ''}`);
      recentBearPattern = true;
      if (nearResistance) hasStrongLevelReaction = true;
    }
    // Tweezer Bottom / Tweezer Top
    if (Math.abs(lastClosed.low - prevClosed.low) <= zoneTol * 0.25 && prevBear && lastBull) {
      patternFacts.push(`Tweezer Bottom rejection${nearSupport ? ' off Support' : ''}`);
      recentBullPattern = true;
      if (nearSupport) hasStrongLevelReaction = true;
    }
    if (Math.abs(lastClosed.high - prevClosed.high) <= zoneTol * 0.25 && prevBull && lastBear) {
      patternFacts.push(`Tweezer Top rejection${nearResistance ? ' off Resistance' : ''}`);
      recentBearPattern = true;
      if (nearResistance) hasStrongLevelReaction = true;
    }
    // Railroad Tracks (equal opposite strong impulse candles)
    if (
      prevBear &&
      lastBull &&
      pcBodyPct >= 0.6 &&
      lcBodyPct >= 0.6 &&
      Math.abs(lcBody - pcBody) <= Math.max(lcBody, pcBody) * 0.28
    ) {
      patternFacts.push('Bullish Railroad Tracks reversal');
      recentBullPattern = true;
    }
    if (
      prevBull &&
      lastBear &&
      pcBodyPct >= 0.6 &&
      lcBodyPct >= 0.6 &&
      Math.abs(lcBody - pcBody) <= Math.max(lcBody, pcBody) * 0.28
    ) {
      patternFacts.push('Bearish Railroad Tracks reversal');
      recentBearPattern = true;
    }
    // Marubozu Momentum Bar
    if (lcBodyPct >= 0.82 && lcRange >= baseRange * 0.9) {
      patternFacts.push(lastBull ? 'Bullish Marubozu commitment bar' : 'Bearish Marubozu commitment bar');
      if (lastBull) recentBullPattern = true;
      else recentBearPattern = true;
    }
  }

  // 9c. Institutional Order Block Detection (unmitigated displacement origin in last 60 bars)
  const obLookback = previousMarket.slice(-60);
  let bullOb: { low: number; high: number; barsAgo: number } | null = null;
  let bearOb: { low: number; high: number; barsAgo: number } | null = null;
  for (let i = obLookback.length - 4; i >= 1; i -= 1) {
    const origin = obLookback[i];
    const next1 = obLookback[i + 1];
    const next2 = obLookback[i + 2];
    const originBear = origin.close < origin.open;
    const originBull = origin.close > origin.open;
    const displacementUp = next1.close > next1.open && next2.close - origin.low >= baseRange * 1.9;
    const displacementDown = next1.close < next1.open && origin.high - next2.close >= baseRange * 1.9;

    if (!bullOb && originBear && displacementUp) {
      // Ensure zone was not decisively broken downward afterward
      const mitigatedDown = obLookback.slice(i + 2).some((c) => c.close < origin.low - zoneTol * 0.2);
      if (!mitigatedDown) {
        bullOb = { low: origin.low, high: origin.open, barsAgo: obLookback.length - i };
      }
    }
    if (!bearOb && originBull && displacementDown) {
      const mitigatedUp = obLookback.slice(i + 2).some((c) => c.close > origin.high + zoneTol * 0.2);
      if (!mitigatedUp) {
        bearOb = { low: origin.open, high: origin.high, barsAgo: obLookback.length - i };
      }
    }
    if (bullOb && bearOb) break;
  }

  const touchingBullObLive = Boolean(
    bullOb &&
      runningCandle.low <= bullOb.high + zoneTol * 0.3 &&
      runningCandle.close >= bullOb.low - zoneTol * 0.15 &&
      rcLower >= 25,
  );
  const touchingBearObLive = Boolean(
    bearOb &&
      runningCandle.high >= bearOb.low - zoneTol * 0.3 &&
      runningCandle.close <= bearOb.high + zoneTol * 0.15 &&
      rcUpper >= 25,
  );
  const hasOrderBlockTouch = touchingBullObLive || touchingBearObLive;
  if (touchingBullObLive || touchingBearObLive) hasStrongLevelReaction = true;

  // 9d. Fair Value Gap (FVG) / Unfilled 3-Candle Imbalance Zones (last 45 bars)
  const fvgLookback = previousMarket.slice(-45);
  let bullFvg: { low: number; high: number; barsAgo: number } | null = null;
  let bearFvg: { low: number; high: number; barsAgo: number } | null = null;
  for (let i = fvgLookback.length - 1; i >= 2; i -= 1) {
    const c0 = fvgLookback[i - 2];
    const c2 = fvgLookback[i];
    if (!bullFvg && c2.low - c0.high >= baseRange * 0.25) {
      const filled = fvgLookback.slice(i + 1).some((c) => c.low <= c0.high);
      if (!filled) bullFvg = { low: c0.high, high: c2.low, barsAgo: fvgLookback.length - i };
    }
    if (!bearFvg && c0.low - c2.high >= baseRange * 0.25) {
      const filled = fvgLookback.slice(i + 1).some((c) => c.high >= c0.low);
      if (!filled) bearFvg = { low: c2.high, high: c0.low, barsAgo: fvgLookback.length - i };
    }
    if (bullFvg && bearFvg) break;
  }
  const inBullFvgLive = Boolean(
    bullFvg && runningCandle.low <= bullFvg.high && runningCandle.close >= bullFvg.low - zoneTol * 0.2,
  );
  const inBearFvgLive = Boolean(
    bearFvg && runningCandle.high >= bearFvg.low && runningCandle.close <= bearFvg.high + zoneTol * 0.2,
  );
  const hasFvgReaction = inBullFvgLive || inBearFvgLive;

  // 9e. Break-and-Retest (S↔R Flip Continuation) Detection across last 6 closed bars
  let isBullishRetestLive = false;
  let isBearishRetestLive = false;
  const recentBreakSlice = previousMarket.slice(-7, -1);
  if (primarySupport.totalTouches >= 2 && recentBreakSlice.length >= 2) {
    const brokeUpRecently =
      previousMarket.slice(-8, -1).some((c) => c.open < primarySupport.price && c.close > primarySupport.price + zoneTol * 0.25) &&
      lastClosed &&
      lastClosed.close >= primarySupport.price - zoneTol * 0.1;
    if (brokeUpRecently && runningCandle.low <= primarySupport.price + zoneTol * 0.45 && runningCandle.close > primarySupport.price && rcLower >= 22) {
      isBullishRetestLive = true;
      hasStrongLevelReaction = true;
    }
  }
  if (primaryResistance.totalTouches >= 2 && recentBreakSlice.length >= 2) {
    const brokeDownRecently =
      previousMarket.slice(-8, -1).some((c) => c.open > primaryResistance.price && c.close < primaryResistance.price - zoneTol * 0.25) &&
      lastClosed &&
      lastClosed.close <= primaryResistance.price + zoneTol * 0.1;
    if (brokeDownRecently && runningCandle.high >= primaryResistance.price - zoneTol * 0.45 && runningCandle.close < primaryResistance.price && rcUpper >= 22) {
      isBearishRetestLive = true;
      hasStrongLevelReaction = true;
    }
  }
  const hasBreakRetest = isBullishRetestLive || isBearishRetestLive;

  // 9f. Closing Pressure & Momentum Acceleration (last 6 vs prior 6 bars)
  const last3Bars = previousMarket.slice(-3);
  const avgClosePos3 =
    last3Bars.length > 0
      ? Math.round(
          (last3Bars.reduce((acc, c) => acc + (c.close - c.low) / Math.max(c.high - c.low, Number.EPSILON), 0) /
            last3Bars.length) *
            100,
        )
      : 50;
  const prior6Bars = previousMarket.slice(-12, -6);
  const avgBodyLast6 =
    recent6.length > 0 ? recent6.reduce((a, c) => a + Math.abs(c.close - c.open), 0) / recent6.length : 0;
  const avgBodyPrior6 =
    prior6Bars.length > 0
      ? prior6Bars.reduce((a, c) => a + Math.abs(c.close - c.open), 0) / prior6Bars.length
      : avgBodyLast6;
  const bodyAccelRatio = avgBodyPrior6 > 0 ? avgBodyLast6 / avgBodyPrior6 : 1;
  const momentumVelocity =
    bodyAccelRatio >= 1.28
      ? `ACCELERATING (${bodyAccelRatio.toFixed(2)}x stronger bodies)`
      : bodyAccelRatio <= 0.72
        ? `DECELERATING (${bodyAccelRatio.toFixed(2)}x shrinking bodies — reversal watch)`
        : `STEADY (${bodyAccelRatio.toFixed(2)}x)`;

  const blockedAboveByStrongWall =
    primaryResistance.totalTouches >= 3 &&
    primaryResistance.respectRate >= 45 &&
    roomToResInBars < 0.35 &&
    !isBullBreakoutLive;
  const blockedBelowByStrongWall =
    primarySupport.totalTouches >= 3 &&
    primarySupport.respectRate >= 45 &&
    roomToSupInBars < 0.35 &&
    !isBearBreakoutLive;

  // 9g. Objective Bull vs Bear Directional Evidence Tally (cross-checks AI conviction!)
  let bullEvidence = 0;
  let bearEvidence = 0;
  if (macroBias === 'UP') bullEvidence += 2;
  else if (macroBias === 'DOWN') bearEvidence += 2;
  if (swingBias === 'UP') bullEvidence += 2;
  else if (swingBias === 'DOWN') bearEvidence += 2;
  if (microBias === 'UP') bullEvidence += 1;
  else if (microBias === 'DOWN') bearEvidence += 1;
  if (buyerPowerPct >= 58) bullEvidence += 2;
  else if (sellerPowerPct >= 58) bearEvidence += 2;
  if (avgClosePos3 >= 66) bullEvidence += 1;
  else if (avgClosePos3 <= 34) bearEvidence += 1;
  if (lowerRejPct >= 58) bullEvidence += 1;
  else if (upperRejPct >= 58) bearEvidence += 1;
  if (rcTouchedSup || isLiveFakeoutLow || isEngulfingBullLive) bullEvidence += 3;
  if (rcTouchedRes || isLiveFakeoutHigh || isEngulfingBearLive) bearEvidence += 3;
  if (isBullBreakoutLive) bullEvidence += 3;
  if (isBearBreakoutLive) bearEvidence += 3;
  if (touchingBullObLive) bullEvidence += 3;
  if (touchingBearObLive) bearEvidence += 3;
  if (inBullFvgLive && rcColor === 'GREEN') bullEvidence += 2;
  if (inBearFvgLive && rcColor === 'RED') bearEvidence += 2;
  if (isBullishRetestLive) bullEvidence += 3;
  if (isBearishRetestLive) bearEvidence += 3;
  if (recentBullPattern) bullEvidence += 2;
  if (recentBearPattern) bearEvidence += 2;
  if (rcColor === 'GREEN' && rcBodyPct >= 45 && !isClimaxIntoResLive) bullEvidence += 1;
  if (rcColor === 'RED' && rcBodyPct >= 45 && !isClimaxIntoSupLive) bearEvidence += 1;

  const evidenceGap = bullEvidence - bearEvidence;
  const evidenceBias: 'BULLISH' | 'BEARISH' | 'NEUTRAL' =
    evidenceGap >= 3 ? 'BULLISH' : evidenceGap <= -3 ? 'BEARISH' : 'NEUTRAL';

  // 10. Explicit Human Trap Warnings (prevents repeated back-to-back losses!)
  const trapWarnings: string[] = [];
  if (chopScore >= 65) trapWarnings.push(`HIGH CHOP (${chopScore}/100) — too many dojis or alternating whipsaws`);
  if (
    posInRangePct >= 38 &&
    posInRangePct <= 62 &&
    patternFacts.length === 0 &&
    !isBullBreakoutLive &&
    !isBearBreakoutLive &&
    !hasOrderBlockTouch &&
    !hasBreakRetest
  ) {
    trapWarnings.push('DEAD MIDDLE OF BOX — poor risk location with no key-level bounce');
  }
  if (blockedAboveByStrongWall) {
    trapWarnings.push(`CALL TRAP: Only ${roomToResInBars.toFixed(2)} bars room below strong ${primaryResistance.totalTouches}x Resistance ceiling`);
  }
  if (blockedBelowByStrongWall) {
    trapWarnings.push(`PUT TRAP: Only ${roomToSupInBars.toFixed(2)} bars room above strong ${primarySupport.totalTouches}x Support floor`);
  }
  if (nearRoundNumber) {
    trapWarnings.push(
      `ROUND NUMBER MAGNET: Price hugging ${roundNum.isMajor ? 'MAJOR' : 'sub-'}psychological level ${roundNum.level.toFixed(precision)} — watch sudden wick rejection`,
    );
  }
  if (isSpinningTopLive) trapWarnings.push('LIVE INDECISION: Running candle is a spinning top fighting both ways');
  if (isClimaxIntoResLive) trapWarnings.push('EXHAUSTION TRAP: Huge live green climax candle slamming straight into Resistance');
  if (isClimaxIntoSupLive) trapWarnings.push('EXHAUSTION TRAP: Huge live red climax candle slamming straight into Support');
  if (streakCount >= 4) {
    trapWarnings.push(`EXTENDED STREAK: ${streakCount} straight ${streakDir > 0 ? 'GREEN' : 'RED'} bars — watch for snapback reversal at wall`);
  }
  if (horizonAlignment.startsWith('CONFLICTING')) {
    trapWarnings.push('TIME-HORIZON CLASH: 60-bar macro trend fights the 20-bar swing move');
  }

  // Objective raw Price-Action Quality Score (0-100, zero indicators)
  let liveEdgeScore = 46;
  if (horizonAlignment.startsWith('ALIGNED') || horizonAlignment.startsWith('PULLBACK')) liveEdgeScore += 13;
  if (hasStrongLevelReaction) liveEdgeScore += 14;
  if (hasOrderBlockTouch) liveEdgeScore += 8;
  if (hasBreakRetest) liveEdgeScore += 9;
  if (hasFvgReaction) liveEdgeScore += 5;
  if (isBullBreakoutLive || isBearBreakoutLive) liveEdgeScore += 10;
  if (patternFacts.length >= 1) liveEdgeScore += 6;
  if (patternFacts.length >= 2) liveEdgeScore += 4;
  if (Math.abs(evidenceGap) >= 5) liveEdgeScore += 7;
  if (elapsedPct >= 65 && !isSpinningTopLive) liveEdgeScore += 6;
  if (chopScore >= 65) liveEdgeScore -= 20;
  else if (chopScore <= 35) liveEdgeScore += 6;
  if (isSpinningTopLive) liveEdgeScore -= 14;
  if (isClimaxIntoResLive || isClimaxIntoSupLive) liveEdgeScore -= 15;
  if (horizonAlignment.startsWith('CONFLICTING')) liveEdgeScore -= 12;
  if (blockedAboveByStrongWall || blockedBelowByStrongWall) liveEdgeScore -= 10;
  if (liveDir !== 'FLAT' && !isSpinningTopLive && (rcTouchedSup || rcTouchedRes)) liveEdgeScore += 6;
  liveEdgeScore = Math.max(10, Math.min(96, liveEdgeScore));

  const fmtZone = (z: PriceZone) =>
    `${z.price.toFixed(precision)} [${z.label}, ${z.totalTouches} touches, ${z.rejections} wick rej, ${z.reversals} reversals, ${z.breaks} sliced, respect ~${z.respectRate}%, last ${z.lastTouchAgo} bars ago]`;

  const lines = [
    `>>> STEP 0 — LIVE RUNNING CANDLE (READ FIRST): ${runningCandleSummary}`,
    `>>> STEP 1 — MULTI-HORIZON MARKET ALIGNMENT: ${horizonAlignment}`,
    `>>> OBJECTIVE EVIDENCE TALLY: ${evidenceBias} (Bull ${bullEvidence} vs Bear ${bearEvidence})`,
    `MACRO STRUCTURE (${macro.length} candles read): ${macroStructure} | ${bosNote}`,
    `WORKING RESISTANCE ZONES (above/at price):`,
    ...(topResistances.length > 0 ? topResistances.map((z) => `  - ${fmtZone(z)}`) : [`  - ${primaryResistance.price.toFixed(precision)} (fallback high)`]),
    `WORKING SUPPORT ZONES (below/at price):`,
    ...(topSupports.length > 0 ? topSupports.map((z) => `  - ${fmtZone(z)}`) : [`  - ${primarySupport.price.toFixed(precision)} (fallback low)`]),
    `STRONGEST HISTORICAL REVERSAL MAGNET: ${nearestReversalZone ? fmtZone(nearestReversalZone) : 'None yet'}`,
    `INSTITUTIONAL ORDER BLOCKS (unmitigated): Bull OB: ${bullOb ? `${bullOb.low.toFixed(precision)}–${bullOb.high.toFixed(precision)} (-${bullOb.barsAgo} bars)${touchingBullObLive ? ' [LIVE REJECTING!]' : ''}` : 'None'} | Bear OB: ${bearOb ? `${bearOb.low.toFixed(precision)}–${bearOb.high.toFixed(precision)} (-${bearOb.barsAgo} bars)${touchingBearObLive ? ' [LIVE REJECTING!]' : ''}` : 'None'}`,
    `FAIR VALUE GAPS (unfilled 3-bar imbalances): Bull FVG: ${bullFvg ? `${bullFvg.low.toFixed(precision)}–${bullFvg.high.toFixed(precision)} (-${bullFvg.barsAgo} bars)${inBullFvgLive ? ' [PRICE INSIDE!]' : ''}` : 'None'} | Bear FVG: ${bearFvg ? `${bearFvg.low.toFixed(precision)}–${bearFvg.high.toFixed(precision)} (-${bearFvg.barsAgo} bars)${inBearFvgLive ? ' [PRICE INSIDE!]' : ''}` : 'None'}`,
    `BREAK & RETEST FLIP STATUS: ${isBullishRetestLive ? 'LIVE BULLISH RETEST above flipped support!' : isBearishRetestLive ? 'LIVE BEARISH RETEST below flipped resistance!' : 'No active flip retest'}`,
    `PSYCHOLOGICAL ROUND NUMBER: ${roundNum.level.toFixed(precision)} (${roundNum.isMajor ? 'MAJOR' : 'sub-level'}, distance: ${roundNum.distance.toFixed(precision)})`,
    `PRICE LOCATION & ROOM: ${posInRangePct}% in box (0%=floor, 50%=dead middle, 100%=ceiling) | Room Up: ${roomToRes.toFixed(precision)} (${roomToResInBars.toFixed(2)} avg bars) | Room Down: ${roomToSup.toFixed(precision)} (${roomToSupInBars.toFixed(2)} avg bars)`,
    `BUYER vs SELLER PSYCHOLOGY (last 20 bars): ${controlLabel} | Green/Red bars: ${greenCount}G/${redCount}R | Upper vs Lower Rejection Wicks: ${upperRejPct}% upper / ${lowerRejPct}% lower | Last-3 Close Pressure: ${avgClosePos3}%`,
    `MOMENTUM VELOCITY: ${momentumVelocity} | CLOSED STREAK: ${streakText} | Volatility Ratio: ${rangeRatio.toFixed(2)}x (${rangeRatio < 0.8 ? 'compressed' : rangeRatio > 1.25 ? 'expanding' : 'balanced'})`,
    `RECENT GAPS / IMBALANCES: ${gapNotes.length > 0 ? gapNotes.join(', ') : 'None (continuous flow)'}`,
    `NOISE / CHOP CHECK (last 10): ${dojiCount} dojis, ${flips} flips, Chop Score ${chopScore}/100`,
    `DETECTED PATTERNS & SETUPS: ${patternFacts.length > 0 ? patternFacts.join(' | ') : 'No textbook pattern yet — judge by level reaction & candle body sequence'}`,
    `HUMAN TRAP WARNINGS: ${trapWarnings.length > 0 ? trapWarnings.join(' || ') : 'None — structure looks clean'}`,
    `OBJECTIVE PRICE-ACTION QUALITY SCORE: ${liveEdgeScore}/100 (zero indicators)`,
  ];

  return {
    text: lines.join('\n'),
    nearestSupport: primarySupport.price,
    nearestResistance: primaryResistance.price,
    supportTouches: primarySupport.totalTouches,
    resistanceTouches: primaryResistance.totalTouches,
    reversalZone: nearestReversalZone?.price ?? primarySupport.price,
    chopScore,
    macroStructure,
    horizonAlignment,
    runningCandleSummary,
    patternCount: patternFacts.length,
    hasStrongLevelReaction,
    blockedAboveByStrongWall,
    blockedBelowByStrongWall,
    isClimaxIntoResLive,
    isClimaxIntoSupLive,
    isBullBreakoutLive,
    isBearBreakoutLive,
    isSpinningTopLive,
    trapWarnings,
    liveEdgeScore,
    bullEvidence,
    bearEvidence,
    evidenceBias,
    hasOrderBlockTouch,
    hasFvgReaction,
    hasBreakRetest,
    isBullishRetestLive,
    isBearishRetestLive,
  };
}

function sendApiError(res: Response, error: unknown, fallbackMessage: string) {
  const errObj = error as Error & { code?: string; status?: number };
  const status = typeof errObj?.status === 'number' ? errObj.status : 500;
  res.status(status).json({
    ok: false,
    code: errObj?.code || 'INTERNAL_ERROR',
    error: errObj?.message || fallbackMessage,
  });
}

function tfLabel(tfSeconds: number): string {
  if (tfSeconds < 60) return `${tfSeconds}s`;
  if (tfSeconds < 3600) return `${tfSeconds / 60}m`;
  return `${tfSeconds / 3600}h`;
}

async function createServer() {
  const app = express();
  app.use(express.json({ limit: '1mb' }));

  app.get('/api/status', (_req: Request, res: Response) => {
    const baseUrlValid = Boolean(getValidatedNxeBaseUrl());
    const nxeKeyConfigured = Boolean(getNxeApiKey());
    const geminiConfigured = Boolean((process.env.GEMINI_API_KEY || '').trim());
    res.json({
      ok: true,
      nxeConfigured: baseUrlValid && nxeKeyConfigured,
      tradingviewAvailable: true,
      tradingviewMarketCount: TRADINGVIEW_FXCM_MARKETS.length,
      geminiConfigured,
      serverTimeMs: Date.now(),
    });
  });

  app.get('/api/markets', async (req: Request, res: Response) => {
    const provider = parseDataProvider(req.query.provider);
    const refresh = req.query.refresh === '1' || req.query.refresh === 'true';

    if (provider === 'tradingview') {
      const markets = await listTradingViewMarketsWithStatus(refresh);
      res.json({
        ok: true,
        provider: 'tradingview',
        exchange: 'FXCM',
        count: markets.length,
        markets,
      });
      return;
    }

    try {
      const data = await fetchFromNxe<{ ok: boolean; markets?: Array<MarketItem & Record<string, unknown>> }>(
        '/api/v1/markets',
      );
      const tvCached = getCachedTradingViewStatuses();
      const now = new Date();
      const markets = Array.isArray(data.markets)
        ? data.markets.map((m) => {
            const sym = String(m.symbol || '');
            const isOtc = sym.toLowerCase().includes('otc') || String(m.name || '').toLowerCase().includes('otc');
            const rawStatus = typeof m.status === 'string' ? m.status.toLowerCase() : '';
            const explicitClosed =
              m.isOpen === false ||
              m.open === false ||
              m.is_open === false ||
              m.active === false ||
              m.available === false ||
              m.closed === true ||
              rawStatus === 'closed' ||
              rawStatus === 'off' ||
              rawStatus === 'inactive' ||
              (typeof m.payout === 'number' && m.payout <= 0);

            let isOpen = !explicitClosed;
            if (isOpen && !isOtc) {
              const cleanSym = sym.replace(/[^A-Za-z]/g, '').toUpperCase();
              const tvLive = tvCached?.get(cleanSym);
              if (tvLive?.session) {
                isOpen = tvLive.isOpen;
              } else {
                isOpen = isForexSessionOpenBySchedule(cleanSym, now);
              }
            }

            return {
              ...m,
              provider: 'nxe' as const,
              isOpen,
              marketStatus: isOpen ? ('open' as const) : ('closed' as const),
            };
          })
        : [];
      res.json({ ok: true, provider: 'nxe', count: markets.length, markets });
    } catch (error) {
      sendApiError(res, error, 'Failed to load live markets.');
    }
  });

  app.get('/api/candles', async (req: Request, res: Response) => {
    const provider = parseDataProvider(req.query.provider);
    const asset = sanitizeAsset(req.query.asset);
    const tf = parseTimeframe(req.query.tf ?? 60);
    if (!asset) {
      res.status(400).json({ ok: false, code: 'INVALID_ASSET', error: 'Provide a valid market symbol.' });
      return;
    }
    if (!tf) {
      res.status(400).json({ ok: false, code: 'INVALID_TIMEFRAME', error: 'Provide a supported timeframe.' });
      return;
    }

    try {
      const data = await fetchCandlesByProvider(provider, asset, tf);
      res.json(data);
    } catch (error) {
      sendApiError(res, error, 'Failed to load live candles.');
    }
  });

  app.post('/api/signal/scan', async (req: Request, res: Response) => {
    const provider = parseDataProvider(req.body?.provider);
    const asset = sanitizeAsset(req.body?.asset);
    const tf = parseTimeframe(req.body?.tf ?? 60);
    const language = req.body?.language === 'bn' ? 'bn' : 'en';
    const scanMode = req.body?.mode === 'aggressive' ? 'aggressive' : 'sniper';

    if (!asset) {
      res.status(400).json({ ok: false, code: 'INVALID_ASSET', error: 'Select a valid market before scanning.' });
      return;
    }
    if (!tf) {
      res.status(400).json({ ok: false, code: 'INVALID_TIMEFRAME', error: 'Select a valid timeframe before scanning.' });
      return;
    }

    if (provider === 'tradingview') {
      const statuses = await fetchTradingViewMarketStatuses(false);
      const cleanSym = asset.replace(/^FX:/i, '').replace(/^FXCM:/i, '').replace(/[^A-Za-z0-9]/g, '').toUpperCase();
      const liveStatus = statuses.get(cleanSym);
      const isOpenNow = liveStatus?.session ? liveStatus.isOpen : isForexSessionOpenBySchedule(cleanSym);
      if (!isOpenNow) {
        res.status(409).json({
          ok: false,
          code: 'MARKET_CLOSED',
          error:
            language === 'bn'
              ? `${asset} মার্কেট এখন বন্ধ (OFF) আছে। অন্য একটি চালু মার্কেট বেছে নিন।`
              : `${asset} market is currently closed (OFF). Please choose an open market.`,
        });
        return;
      }
    }
    if (provider === 'tradingview' && tf < 60) {
      res.status(400).json({
        ok: false,
        code: 'TV_UNSUPPORTED_TIMEFRAME',
        error:
          language === 'bn'
            ? 'TradingView FXCM লাইভ ফিডে 1m, 2m, 5m, 15m এবং 1h টাইমফ্রেম সমর্থিত। 5s/15s/30s-এর জন্য NXE API চালু করুন।'
            : 'TradingView FXCM live feed supports 1m, 2m, 5m, 15m, and 1h timeframes. Turn on NXE API for sub-minute candles.',
      });
      return;
    }
    if (!(process.env.GEMINI_API_KEY || '').trim()) {
      res.status(503).json({
        ok: false,
        code: 'GEMINI_KEY_MISSING',
        error: 'Gemini AI API key is not configured. Check Settings > Secrets.',
      });
      return;
    }

    try {
      const scanStartedAt = Date.now();
      const marketData = await fetchCandlesByProvider(provider, asset, tf, true);
      const dataFetchedAt = Date.now();

      const candles = sanitizeCandles(marketData.candles);
      if (candles.length < 15) {
        res.status(502).json({
          ok: false,
          code: 'INSUFFICIENT_CANDLES',
          error: 'Not enough live candle data returned for this market yet. Try scanning again in a moment.',
        });
        return;
      }

      const precision = clampPrecision(marketData.precision, 5);
      const windowCandles = candles.slice(-181);
      const runningCandle = windowCandles[windowCandles.length - 1];
      const previousMarket = windowCandles.slice(0, -1);

      const targetCandleTime = runningCandle.time + tf;
      const baseServerTime =
        typeof marketData.server_time === 'number' && Number.isFinite(marketData.server_time)
          ? marketData.server_time
          : dataFetchedAt / 1000;
      const rawRemainingSec = Math.max(0, targetCandleTime - baseServerTime);
      const { minStartLeadSec, minDeliveryLeadSec } = getEntryLeadThresholds(tf);

      // Pre-AI timing guard: never start a scan too close to close where the candle would open before AI responds
      if (rawRemainingSec < minStartLeadSec) {
        const waitForNextCandleSec = Math.max(1, Math.ceil(rawRemainingSec) + 1);
        const remainingSec = Math.max(0, Math.floor(rawRemainingSec));
        res.json({
          ok: true,
          signal: {
            id: `${marketData.symbol || asset}_${runningCandle.time}_wait_${Date.now()}`,
            provider,
            exchange: provider === 'tradingview' ? 'FXCM' : 'NXE',
            tvSymbol: marketData.tvSymbol,
            asset: marketData.asset || asset,
            symbol: marketData.symbol || asset,
            tf,
            precision,
            direction: 'WAIT',
            confidence: 45,
            entryGrade: 'SKIP',
            scanMode,
            tooLateForCandle: true,
            waitForNextCandleSec,
            deliveredBeforeClose: false,
            lateWindow: true,
            scanDurationMs: Date.now() - scanStartedAt,
            setupName:
              language === 'bn' ? 'রানিং ক্যান্ডেলের সময় শেষের দিকে' : 'Too Close to Candle Close',
            candleRead: '',
            reasoning:
              language === 'bn'
                ? `রানিং ক্যান্ডেল বন্ধ হতে মাত্র ${remainingSec}s বাকি—সময়মতো ওপেনিং এন্ট্রি দিতে পরবর্তী নতুন ক্যান্ডেল শুরু হতেই স্ক্যান করা হবে।`
                : `Only ${remainingSec}s remain before this candle closes — locking onto the next fresh candle so your signal arrives before opening.`,
            supportLevel: runningCandle.low,
            resistanceLevel: runningCandle.high,
            entryPrice: Number(marketData.price ?? runningCandle.close),
            scanCandleTime: runningCandle.time,
            targetCandleTime,
            ...buildLiveClockMeta(baseServerTime, targetCandleTime, tf),
            remainingSec,
            serverTime: baseServerTime,
            candlesAnalyzed: previousMarket.length + 1,
            totalCandlesLoaded: marketData.count ?? candles.length,
            createdAt: Date.now(),
            mtgNote: 'DIRECT + AUTO 1-STEP MTG',
          },
        });
        return;
      }

      const structureBrief = summarizeRawStructure(previousMarket, runningCandle, precision, tf, rawRemainingSec);
      const prevFormatted = formatCandleAnatomy(previousMarket.slice(-45), precision);
      const runningFormatted = formatCandleAnatomy([runningCandle], precision);
      const tfText = tfLabel(tf);

      const lastEightPrev = previousMarket.slice(-8);
      const prevRunDesc = lastEightPrev
        .map((c) => (c.close > c.open ? 'G' : c.close < c.open ? 'R' : 'D'))
        .join('-');

      // Keep reasoning fast enough to reliably deliver before candle close so traders can enter right at open
      const thinkingLevel: 'low' | 'medium' | 'high' = rawRemainingSec >= 40 ? 'medium' : 'low';

      const langInstruction =
        language === 'bn'
          ? 'Write setupName, runningCandleRead, candleRead, reasoning, marketCondition, activePattern, strongLevelNote, buyerSellerRead, and confluences in crisp, natural Bengali (Bangla). Keep direction strictly as CALL, PUT, or WAIT, and entryGrade strictly as A+, A, B, or SKIP.'
          : 'Write setupName, runningCandleRead, candleRead, reasoning, marketCondition, activePattern, strongLevelNote, buyerSellerRead, and confluences in crisp, plain English. Keep direction strictly as CALL, PUT, or WAIT, and entryGrade strictly as A+, A, B, or SKIP.';

      const modeRule =
        scanMode === 'sniper'
          ? 'SNIPER STRICT MODE: Think like a disciplined veteran human trader protecting real money. ONLY output CALL or PUT when ALL hold true: (1) multi-horizon structure makes clear sense (NOT conflicting), (2) a WORKING horizontal level (2+ touches, S↔R flip, or reversal magnet with decent respect rate) or decisive clean breakout backs the trade with real room to the next wall, (3) candle-by-candle AND live running candle behavior confirm buyer/seller intent (NOT a spinning top, NOT buying directly beneath a strong resistance wall, NOT selling directly onto a strong support floor, NOT chasing a climax spike into a wall), AND (4) Chop Score < 65. If ANYTHING looks ugly, contradictory, trapped, or mid-box, output direction: "WAIT" with entryGrade: "SKIP" and explain honestly why a human trader skips.'
          : 'AGGRESSIVE MODE: Read the running candle and full prior market like a human trader and pick the highest-probability next-candle direction (CALL or PUT) supported by working levels, momentum, and live wick behavior. Still output WAIT if the chart is dead flat dojis or hopelessly tangled.';

      const systemInstruction = [
        'You are a master human price-action trader reading a naked candlestick chart (ZERO technical indicators).',
        'Aim for the HIGHEST accuracy on the EXACT NEXT candle (treat Step 1 as your primary shot — NEVER rely on recovery/MTG to excuse a weak entry).',
        'Analyze in the exact sequence a sharp human trader watches the screen live:',
        'STEP 0 — RUNNING CANDLE FIRST: Inspect how much time has elapsed, live body vs wick ratio, close position, size vs average bar, open gaps, live engulfing/fakeout/sweep, and whether it is rejecting or slamming into a strong wall RIGHT NOW.',
        'STEP 1 — PREVIOUS MARKET MULTI-HORIZON STORY: Compare 180-bar macro structure (HH/HL, LH/LL, Range, BOS/CHoCH) against 60-bar bias, 20-bar swing, and 6-bar micro impulse. Check whether they align or fight each other.',
        'STEP 2 — INSTITUTIONAL LEVELS THAT ACTUALLY HOLD: Separate strong respected walls & S↔R flips from weak/sliced levels, and actively check unmitigated Order Blocks (OB), Fair Value Gaps (FVG), Break-and-Retest flips, and major/sub-round psychological numbers.',
        'STEP 3 — LOCATION, ROOM, VELOCITY & TRAPS: Check closing pressure, momentum acceleration vs deceleration, and every Human Trap Warning. Never buy CALL straight into a 3+ touch resistance ceiling or sell PUT straight onto a 3+ touch support floor unless a clean decisive breakout or retest backs it. Never chase a climax spike into a wall.',
        'STEP 4 — PATTERN, EVIDENCE & PSYCHOLOGY: Cross-check the Objective Evidence Tally (Bull vs Bear) with location-aware patterns (Double Top/Bottom, Engulfing AT key level, Pin/Hammer/Shooting Star, Morning/Evening Star, Piercing Line, Dark Cloud Cover, Tweezer Top/Bottom, Railroad Tracks, Marubozu, Liquidity Sweep & Reclaim, Exhaustion, Inside Bar) and buyer vs seller body dominance.',
        'STEP 5 — SELF-AUDIT BEFORE OUTPUT: Ask yourself "Would a disciplined 10-year pro risk real money on the exact NEXT candle open?" If opposing evidence dominates or the running candle contradicts your thesis, lower confidence or output WAIT.',
        'ABSOLUTE RULES:',
        '1. ZERO technical indicators: never mention RSI, MACD, EMA, SMA, Moving Average, Bollinger Bands, Stochastic, ADX, CCI, Fibonacci, or oscillators.',
        '2. Every price, touch count, OB/FVG zone, wick %, gap, and pattern claim MUST come strictly from the supplied dossier and OHLC rows.',
        '3. Never promise 100% certainty — score confidence dynamically like a human trader, NEVER clustering every trade around 72-76% (WAIT = 35-54; weak/counter-swing B = 55-68; solid clean A = 69-83; textbook A+ with aligned horizons, OB/FVG/Retest or strong level rejection, low chop & zero traps = 84-95).',
        `4. ${modeRule}`,
        langInstruction,
      ].join('\n');

      const prompt = [
        `Market: ${marketData.symbol || asset}`,
        `Timeframe: ${tfText} (${tf}s)`,
        `Mode: ${scanMode.toUpperCase()}`,
        `Live Price: ${(marketData.price ?? runningCandle.close).toFixed(precision)}`,
        `Running Candle Direction: ${marketData.direction || (runningCandle.close >= runningCandle.open ? 'GREEN' : 'RED')}`,
        `Seconds Remaining Until Running Candle Closes: ${rawRemainingSec.toFixed(0)}s`,
        `Last 8 Closed Candles (oldest->newest): ${prevRunDesc}`,
        '',
        'COMPLETE HUMAN-STYLE LIVE & HISTORICAL DOSSIER (running candle + up to 180 prior candles, zero indicators):',
        structureBrief.text,
        '',
        'LAST 45 CLOSED CANDLES (raw OHLC anatomy, oldest to newest, -1 is last closed bar):',
        prevFormatted,
        '',
        'CURRENT RUNNING CANDLE (live, not yet closed):',
        runningFormatted,
        '',
        'Read the live running candle first, connect it to the full previous market structure and trap warnings, then output your sharpest next-candle decision (CALL, PUT, or WAIT).',
      ].join('\n');

      // Short cache window bucketed so rapid duplicate clicks share a call, while rescans later in the same candle read fresh live ticks
      const cacheBucket = Math.floor(rawRemainingSec / 8);
      const cacheKey = `${provider}__${marketData.symbol || asset}__${tf}__${runningCandle.time}__${cacheBucket}__${scanMode}__${language}`;
      const cached = candleScanCache.get(cacheKey);
      if (cached && cached.expiresAt > Date.now()) {
        const cachedSignal = cached.payload as {
          direction?: string;
          targetCandleTime?: number;
          serverTime?: number;
          createdAt?: number;
        };
        const ageSec = Math.max(0, (Date.now() - (cachedSignal.createdAt ?? Date.now())) / 1000);
        const exactCachedServerTime = (cachedSignal.serverTime ?? baseServerTime) + ageSec;
        const cachedTarget = cachedSignal.targetCandleTime ?? targetCandleTime;
        const remainingExact = Math.max(0, cachedTarget - exactCachedServerTime);
        const remainingSec = Math.floor(remainingExact);
        if (cachedSignal.direction === 'WAIT' || remainingExact >= minDeliveryLeadSec) {
          res.json({
            ok: true,
            signal: {
              ...cached.payload,
              targetCandleTime: cachedTarget,
              ...buildLiveClockMeta(exactCachedServerTime, cachedTarget, tf),
              serverTime: exactCachedServerTime,
              remainingSec,
              deliveredBeforeClose: remainingSec > 0,
              lateWindow: remainingSec <= Math.min(7, Math.max(3, minDeliveryLeadSec + 2)),
            },
          });
          return;
        }
      }

      const preferFastModel = rawRemainingSec < 45 || tf <= 120;
      const candidateModels: Array<{
        model: string;
        thinkingLevel: 'minimal' | 'low' | 'medium' | 'high';
        timeoutMs: number;
      }> = preferFastModel
        ? [
            { model: 'gemini-3.5-flash-lite', thinkingLevel: 'minimal', timeoutMs: 22000 },
            { model: 'gemini-helium', thinkingLevel: 'low', timeoutMs: 14000 },
            { model: 'gemini-4-hydrogen', thinkingLevel: 'low', timeoutMs: 14000 },
          ]
        : [
            { model: 'gemini-3.5-flash-lite', thinkingLevel: 'low', timeoutMs: 22000 },
            { model: 'gemini-helium', thinkingLevel, timeoutMs: 16000 },
            { model: 'gemini-4-hydrogen', thinkingLevel: 'low', timeoutMs: 14000 },
          ];

      const now = Date.now();
      let activeCandidates = candidateModels.filter((c) => (modelCooldownUntil.get(c.model) ?? 0) <= now);
      if (activeCandidates.length === 0) {
        activeCandidates = candidateModels;
      }

      type ParsedAiSignal = {
        direction: 'CALL' | 'PUT' | 'WAIT';
        confidence: number;
        entryGrade: 'A+' | 'A' | 'B' | 'SKIP';
        setupName: string;
        marketCondition?: string;
        activePattern?: string;
        runningCandleRead?: string;
        strongLevelNote?: string;
        buyerSellerRead?: string;
        candleRead: string;
        reasoning: string;
        confluences: string[];
        supportLevel: number;
        resistanceLevel: number;
        reversalZone?: number;
      };

      let parsed: ParsedAiSignal | null = null;
      let lastModelError: unknown = null;

      for (const candidate of activeCandidates) {
        const remainingBudgetMs =
          (targetCandleTime - (baseServerTime + Math.max(0, (Date.now() - dataFetchedAt) / 1000)) - minDeliveryLeadSec) *
          1000;
        if (remainingBudgetMs < 2500) {
          break;
        }
        const attemptTimeoutMs = Math.max(2500, Math.min(candidate.timeoutMs, Math.floor(remainingBudgetMs)));

        try {
          const interaction = await withTimeout(
            ai.interactions.create({
              model: candidate.model,
              input: prompt,
              system_instruction: systemInstruction,
              generation_config: {
                thinking_level: candidate.thinkingLevel,
              },
              store: false,
              response_format: {
                type: 'text',
                mime_type: 'application/json',
                schema: {
                type: 'object',
                properties: {
                  direction: {
                    type: 'string',
                    enum: ['CALL', 'PUT', 'WAIT'],
                    description: 'High-conviction next-candle forecast, or WAIT to skip messy/trapped structure.',
                  },
                  confidence: {
                    type: 'integer',
                    minimum: 35,
                    maximum: 95,
                    description: 'Human-calibrated conviction (35-54 WAIT, 55-68 weak B, 69-83 solid A, 84-95 textbook A+). Never exceed 95.',
                  },
                  entryGrade: {
                    type: 'string',
                    enum: ['A+', 'A', 'B', 'SKIP'],
                    description: 'Quality grade for next-candle entry.',
                  },
                  setupName: {
                    type: 'string',
                    description: 'Short 2 to 5 word pure price-action setup label (zero indicators).',
                  },
                  marketCondition: {
                    type: 'string',
                    description: 'Short label describing overall chart condition (e.g. Clean Uptrend HH/HL, Working Range Box, Choppy Sideways).',
                  },
                  activePattern: {
                    type: 'string',
                    description: 'Short name of the working chart or candlestick pattern (e.g. Double Bottom, Support Pin Bar, Engulfing off Flip Zone).',
                  },
                  runningCandleRead: {
                    type: 'string',
                    description: 'One crisp sentence describing what the live running candle is doing right now before close (wicks, body momentum, gap, fakeout, or level rejection).',
                  },
                  strongLevelNote: {
                    type: 'string',
                    description: 'One concise sentence explaining which strong horizontal level or reversal zone is actually working right now.',
                  },
                  buyerSellerRead: {
                    type: 'string',
                    description: 'One concise sentence reading buyer vs seller body control and rejection wick psychology.',
                  },
                  candleRead: {
                    type: 'string',
                    description: 'One concise sentence connecting the last closed candles to the current trigger.',
                  },
                  reasoning: {
                    type: 'string',
                    description: 'Two concise sentences summarizing the human-style chart thesis and exact trigger (or why skipping protects capital).',
                  },
                  confluences: {
                    type: 'array',
                    items: { type: 'string' },
                    description: '2 to 4 short verified pure price-action observations grounded in the supplied dossier and OHLC data.',
                  },
                  supportLevel: {
                    type: 'number',
                    description: 'Primary working horizontal support price from the dossier.',
                  },
                  resistanceLevel: {
                    type: 'number',
                    description: 'Primary working horizontal resistance price from the dossier.',
                  },
                  reversalZone: {
                    type: 'number',
                    description: 'Strongest nearby historical reversal price magnet from the dossier.',
                  },
                },
                required: [
                  'direction',
                  'confidence',
                  'entryGrade',
                  'setupName',
                  'marketCondition',
                  'activePattern',
                  'runningCandleRead',
                  'strongLevelNote',
                  'buyerSellerRead',
                  'candleRead',
                  'reasoning',
                  'confluences',
                  'supportLevel',
                  'resistanceLevel',
                  'reversalZone',
                ],
              },
            },
            }),
            attemptTimeoutMs,
            candidate.model,
          );

          const rawText = interaction.output_text?.trim() || '';
          const candidateParsed = safeParseAiJson<ParsedAiSignal>(rawText);
          if (candidateParsed && typeof candidateParsed === 'object') {
            parsed = candidateParsed;
            break;
          }
          lastModelError = new Error(rawText ? 'The AI returned invalid JSON output.' : 'The AI returned an empty response.');
        } catch (modelError) {
          lastModelError = modelError;
          const errMsg = modelError instanceof Error ? modelError.message : String(modelError);
          if (isRateLimitError(modelError)) {
            modelCooldownUntil.set(candidate.model, Date.now() + parseCooldownMs(errMsg));
            continue;
          }
          if (isTransientModelError(modelError)) {
            const isLocalTimeout = errMsg.toLowerCase().includes('timed out after');
            if (!isLocalTimeout) {
              modelCooldownUntil.set(candidate.model, Date.now() + 2 * 60 * 1000);
            } else if (attemptTimeoutMs >= candidate.timeoutMs) {
              modelCooldownUntil.set(candidate.model, Date.now() + 15 * 1000);
            }
            continue;
          }
          if (errMsg.includes('NOT_FOUND') || errMsg.includes('404')) {
            modelCooldownUntil.set(candidate.model, Date.now() + 30 * 60 * 1000);
            continue;
          }
          throw modelError;
        }
      }

      if (!parsed) {
        if (lastModelError && isRateLimitError(lastModelError)) {
          res.status(429).json({
            ok: false,
            code: 'GEMINI_QUOTA_EXCEEDED',
            error:
              language === 'bn'
                ? 'ফ্রি-টিয়ারের সব Gemini মডেলের দৈনিক লিমিট শেষ হয়েছে। Settings > Secrets-এ একটি Paid API কী যোগ করুন অথবা কোটা রিসেট হওয়া পর্যন্ত অপেক্ষা করুন।'
                : 'Daily Free Tier quota reached across all Gemini models. Add a billing-enabled API key in Settings > Secrets or retry after the quota resets.',
          });
          return;
        }
        // If AI timed out because candle was about to close, roll cleanly to next candle instead of showing error
        const afterFailServerTime = baseServerTime + Math.max(0, (Date.now() - dataFetchedAt) / 1000);
        const failRemSec = Math.max(0, targetCandleTime - afterFailServerTime);
        if (!lastModelError || (isTransientModelError(lastModelError) && failRemSec < minDeliveryLeadSec + 3)) {
          res.json({
            ok: true,
            signal: {
              id: `${marketData.symbol || asset}_${runningCandle.time}_wait_${Date.now()}`,
              provider,
              exchange: provider === 'tradingview' ? 'FXCM' : 'NXE',
              tvSymbol: marketData.tvSymbol,
              asset: marketData.asset || asset,
              symbol: marketData.symbol || asset,
              tf,
              precision,
              direction: 'WAIT',
              confidence: 45,
              entryGrade: 'SKIP',
              scanMode,
              tooLateForCandle: true,
              waitForNextCandleSec: Math.max(1, Math.ceil(failRemSec) + 1),
              deliveredBeforeClose: false,
              lateWindow: true,
              scanDurationMs: Date.now() - scanStartedAt,
              setupName:
                language === 'bn' ? 'রেসপন্স দেরি — পরবর্তী ক্যান্ডেল' : 'Slow AI Window — Next Candle',
              candleRead: '',
              reasoning:
                language === 'bn'
                  ? 'এআই উত্তর দিতে দেরি হওয়ায় সঠিক ওপেনিং এন্ট্রি নিশ্চিত করতে পরবর্তী ক্যান্ডেল অটো স্ক্যান করা হবে।'
                  : 'AI response ran close to candle open — rolling cleanly to the next candle for an early entry.',
              supportLevel: runningCandle.low,
              resistanceLevel: runningCandle.high,
              entryPrice: Number(marketData.price ?? runningCandle.close),
              scanCandleTime: runningCandle.time,
              targetCandleTime,
              ...buildLiveClockMeta(afterFailServerTime, targetCandleTime, tf),
              remainingSec: Math.floor(failRemSec),
              serverTime: afterFailServerTime,
              candlesAnalyzed: previousMarket.length + 1,
              totalCandlesLoaded: marketData.count ?? candles.length,
              createdAt: Date.now(),
              mtgNote: 'DIRECT + AUTO 1-STEP MTG',
            },
          });
          return;
        }
        if (lastModelError && isTransientModelError(lastModelError)) {
          res.status(503).json({
            ok: false,
            code: 'AI_TEMPORARILY_BUSY',
            error:
              language === 'bn'
                ? 'AI মডেল এই মুহূর্তে ব্যস্ত বা রেসপন্স ধীর হচ্ছে। কয়েক সেকেন্ড পর আবার চেষ্টা করুন।'
                : 'The AI model is temporarily busy or responding slowly. Please retry in a few seconds.',
          });
          return;
        }
        throw lastModelError;
      }

      let direction: 'CALL' | 'PUT' | 'WAIT' =
        parsed.direction === 'PUT' ? 'PUT' : parsed.direction === 'WAIT' ? 'WAIT' : 'CALL';
      let reasoningText = String(parsed.reasoning || '');
      let setupNameText = String(
        parsed.setupName || (direction === 'WAIT' ? 'Choppy Structure — Skip' : 'Pure Price Action Setup'),
      );

      // Objective Sniper anti-loss guardrails (human-style capital protection!)
      if (scanMode === 'sniper' && direction !== 'WAIT') {
        if (
          structureBrief.chopScore >= 72 &&
          !structureBrief.hasStrongLevelReaction &&
          !structureBrief.isBullBreakoutLive &&
          !structureBrief.isBearBreakoutLive
        ) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'অতিরিক্ত নয়েজ — স্কিপ' : 'High Market Noise — Skip';
          reasoningText =
            language === 'bn'
              ? 'শেষ ১০টি ক্যান্ডেলে অতিরিক্ত ডোজি ও দিক পরিবর্তন দেখা যাচ্ছে এবং কোনো শক্তিশালী লেভেল রিঅ্যাকশন বা ক্লিন ব্রেকআউট নেই; তাই এই ক্যান্ডেলটি স্কিপ করা হয়েছে।'
              : 'Last 10 candles show excessive doji chop with no strong working level reaction or clean breakout; skipping protects accuracy.';
        } else if (direction === 'CALL' && structureBrief.blockedAboveByStrongWall && !structureBrief.isBullBreakoutLive) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'রেজিস্ট্যান্স ওয়াল ট্র্যাপ — স্কিপ' : 'Resistance Wall Trap — Skip';
          reasoningText =
            language === 'bn'
              ? `ঠিক ওপরেই শক্তিশালী ${structureBrief.resistanceTouches}x রেজিস্ট্যান্স ওয়াল থাকায় CALL নেওয়ার মতো পর্যাপ্ত জায়গা নেই। ব্রেকআউট বা পুলব্যাক পর্যন্ত অপেক্ষা করুন।`
              : `Price sits directly underneath a strong ${structureBrief.resistanceTouches}x resistance ceiling with almost no room up; skipping avoids a classic rejection trap.`;
        } else if (direction === 'PUT' && structureBrief.blockedBelowByStrongWall && !structureBrief.isBearBreakoutLive) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'সাপোর্ট ফ্লোর ট্র্যাপ — স্কিপ' : 'Support Floor Trap — Skip';
          reasoningText =
            language === 'bn'
              ? `ঠিক নিচেই শক্তিশালী ${structureBrief.supportTouches}x সাপোর্ট ফ্লোর থাকায় PUT নেওয়ার মতো পর্যাপ্ত জায়গা নেই। ব্রেকআউট বা রিজেকশন পর্যন্ত অপেক্ষা করুন।`
              : `Price sits directly on top of a strong ${structureBrief.supportTouches}x support floor with almost no room down; skipping avoids a classic bounce trap.`;
        } else if (
          (direction === 'CALL' && structureBrief.isClimaxIntoResLive) ||
          (direction === 'PUT' && structureBrief.isClimaxIntoSupLive)
        ) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'ক্লাইম্যাক্স স্পাইক ট্র্যাপ — স্কিপ' : 'Climax Exhaustion Trap — Skip';
          reasoningText =
            language === 'bn'
              ? 'রানিং ক্যান্ডেলটি হঠাৎ অতিরিক্ত বড় হয়ে সরাসরি শক্তিশালী লেভেলে ধাক্কা দিয়েছে — এখানে ক্লোজের আগে এন্ট্রি নেওয়া ঝুঁকিপূর্ণ।'
              : 'The live running candle expanded into a climax spike directly into a strong opposing wall — chasing exhaustion risks an immediate snapback.';
        } else if (structureBrief.isSpinningTopLive && structureBrief.liveEdgeScore < 55) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'রানিং ক্যান্ডেল অনিশ্চিত — স্কিপ' : 'Indecisive Live Candle — Skip';
          reasoningText =
            language === 'bn'
              ? 'রানিং ক্যান্ডেলে দুই দিকেই বড় উইক তৈরি হয়েছে (স্পিনিং টপ) এবং সামগ্রিক স্ট্রাকচারও দুর্বল; তাই এই ক্যান্ডেলটি এড়িয়ে যাওয়া হয়েছে।'
              : 'The running candle shows heavy two-sided wick indecision without strong structure backing it; skipping protects entry precision.';
        } else if (
          direction === 'CALL' &&
          structureBrief.bearEvidence - structureBrief.bullEvidence >= 6 &&
          !structureBrief.isBullBreakoutLive &&
          !structureBrief.isBullishRetestLive
        ) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'বিপরীত প্রাইস অ্যাকশন — স্কিপ' : 'Strong Bearish Opposition — Skip';
          reasoningText =
            language === 'bn'
              ? `CALL সেটআপের বিপরীতে শক্তিশালী বিয়ারিশ প্রমাণ (${structureBrief.bearEvidence} বনাম ${structureBrief.bullEvidence}) থাকায় নির্ভুলতা বাঁচাতে এই ক্যান্ডেল স্কিপ করা হয়েছে।`
              : `Strong bearish naked-chart evidence (${structureBrief.bearEvidence} vs ${structureBrief.bullEvidence}) opposes a CALL entry — skipping protects accuracy.`;
        } else if (
          direction === 'PUT' &&
          structureBrief.bullEvidence - structureBrief.bearEvidence >= 6 &&
          !structureBrief.isBearBreakoutLive &&
          !structureBrief.isBearishRetestLive
        ) {
          direction = 'WAIT';
          setupNameText = language === 'bn' ? 'বিপরীত প্রাইস অ্যাকশন — স্কিপ' : 'Strong Bullish Opposition — Skip';
          reasoningText =
            language === 'bn'
              ? `PUT সেটআপের বিপরীতে শক্তিশালী বুলিশ প্রমাণ (${structureBrief.bullEvidence} বনাম ${structureBrief.bearEvidence}) থাকায় নির্ভুলতা বাঁচাতে এই ক্যান্ডেল স্কিপ করা হয়েছে।`
              : `Strong bullish naked-chart evidence (${structureBrief.bullEvidence} vs ${structureBrief.bearEvidence}) opposes a PUT entry — skipping protects accuracy.`;
        }
      }

      const parsedConfNum = Number(parsed.confidence);
      const rawConf =
        Number.isFinite(parsedConfNum) && parsedConfNum > 0
          ? Math.round(parsedConfNum)
          : direction === 'WAIT'
            ? 46
            : structureBrief.liveEdgeScore;
      const aiGradeRaw = parsed.entryGrade;
      const entryPrice = Number(marketData.price ?? runningCandle.close);
      const afterAiElapsedSec = Math.max(0, (Date.now() - dataFetchedAt) / 1000);
      const exactServerTime = baseServerTime + afterAiElapsedSec;
      const remainingExact = Math.max(0, targetCandleTime - exactServerTime);
      const remainingSec = Math.floor(remainingExact);

      // Post-AI timing guard: if AI finished too close to or after candle open, never deliver a missed signal
      let tooLateForCandle = false;
      let waitForNextCandleSec: number | undefined;
      if (direction !== 'WAIT' && remainingExact < minDeliveryLeadSec) {
        direction = 'WAIT';
        tooLateForCandle = true;
        waitForNextCandleSec = Math.max(1, Math.ceil(remainingExact) + 1);
        setupNameText =
          language === 'bn' ? 'এন্ট্রির আগে সময় শেষ — পরের ক্যান্ডেল' : 'Missed Pre-Close Window — Next Candle';
        reasoningText =
          language === 'bn'
            ? `এআই বিশ্লেষণ শেষ হতে হতে রানিং ক্যান্ডেলের সময় প্রায় শেষ (${remainingSec}s বাকি)—সঠিক ওপেনিং এন্ট্রি নিশ্চিত করতে পরবর্তী ক্যান্ডেলে অটো স্ক্যান করা হবে।`
            : `Analysis finished too close to candle open (${remainingSec}s left) — auto-rolling to the next candle so you get an early pre-close entry.`;
      }

      const deliveredBeforeClose = remainingExact >= minDeliveryLeadSec;
      const lateWindow = remainingSec <= Math.min(7, Math.max(3, minDeliveryLeadSec + 2));
      const scanDurationMs = Date.now() - scanStartedAt;
      const confluences = Array.isArray(parsed.confluences)
        ? parsed.confluences.map((item) => String(item).trim()).filter(Boolean).slice(0, 4)
        : [];

      // Human-like dynamic confidence calibration (max 95%): blend AI conviction with objective chart quality & directional agreement
      const trapCount = structureBrief.trapWarnings.length;
      const strongWallBacked = structureBrief.supportTouches >= 3 || structureBrief.resistanceTouches >= 3;
      const alignedHorizon =
        structureBrief.horizonAlignment.startsWith('ALIGNED') ||
        structureBrief.horizonAlignment.startsWith('PULLBACK');
      const conflictingHorizon = structureBrief.horizonAlignment.startsWith('CONFLICTING');
      const evidenceAligned =
        (direction === 'CALL' && structureBrief.evidenceBias === 'BULLISH') ||
        (direction === 'PUT' && structureBrief.evidenceBias === 'BEARISH');
      const evidenceOpposed =
        (direction === 'CALL' && structureBrief.evidenceBias === 'BEARISH') ||
        (direction === 'PUT' && structureBrief.evidenceBias === 'BULLISH');

      let calibrated = rawConf * 0.55 + structureBrief.liveEdgeScore * 0.45;
      if (direction !== 'WAIT') {
        if (alignedHorizon && structureBrief.chopScore <= 35 && trapCount === 0) calibrated += 5;
        if (evidenceAligned) calibrated += 4;
        if (structureBrief.hasOrderBlockTouch || structureBrief.hasBreakRetest) calibrated += 4;
        if (structureBrief.hasFvgReaction) calibrated += 2;
        if (confluences.length >= 3 && strongWallBacked) calibrated += 3;
        if (aiGradeRaw === 'A+' && structureBrief.chopScore <= 40 && trapCount === 0) calibrated += 3;
        if (aiGradeRaw === 'B') calibrated -= 5;
        if (evidenceOpposed) calibrated -= 8;
        if (structureBrief.chopScore >= 55) calibrated -= 6;
        if (structureBrief.chopScore >= 65) calibrated -= 6;
        if (conflictingHorizon) calibrated -= 6;
        if (trapCount > 0) calibrated -= Math.min(10, trapCount * 4);
      } else {
        if (structureBrief.chopScore >= 65) calibrated -= 5;
        if (trapCount > 0) calibrated -= Math.min(8, trapCount * 3);
      }

      const roundedCalibrated = Math.round(calibrated);
      const finalConfidence =
        direction === 'WAIT'
          ? Math.max(35, Math.min(54, roundedCalibrated))
          : Math.max(55, Math.min(95, roundedCalibrated));

      const finalEntryGrade: 'A+' | 'A' | 'B' | 'SKIP' =
        direction === 'WAIT'
          ? 'SKIP'
          : finalConfidence >= 84
            ? 'A+'
            : finalConfidence >= 69
              ? 'A'
              : 'B';

      const liveClockMeta = buildLiveClockMeta(exactServerTime, targetCandleTime, tf);

      const signalPayload = {
        id: `${marketData.symbol || asset}_${runningCandle.time}_${Date.now()}`,
        provider,
        exchange: provider === 'tradingview' ? 'FXCM' : 'NXE',
        tvSymbol: marketData.tvSymbol,
        asset: marketData.asset || asset,
        symbol: marketData.symbol || asset,
        tf,
        precision,
        direction,
        confidence: finalConfidence,
        entryGrade: finalEntryGrade,
        nonMtg: false,
        scanMode,
        chopScore: structureBrief.chopScore,
        liveEdgeScore: structureBrief.liveEdgeScore,
        macroStructure: structureBrief.macroStructure,
        horizonAlignment: structureBrief.horizonAlignment,
        runningCandleRead: String(parsed.runningCandleRead || structureBrief.runningCandleSummary),
        trapWarnings: structureBrief.trapWarnings,
        tooLateForCandle,
        waitForNextCandleSec,
        lateWindow,
        deliveredBeforeClose,
        scanDurationMs,
        setupName: setupNameText,
        marketCondition: String(parsed.marketCondition || structureBrief.macroStructure),
        activePattern: String(parsed.activePattern || ''),
        strongLevelNote: String(parsed.strongLevelNote || ''),
        buyerSellerRead: String(parsed.buyerSellerRead || ''),
        candleRead: String(parsed.candleRead || ''),
        reasoning: reasoningText,
        confluences,
        supportLevel: Number.isFinite(parsed.supportLevel) ? parsed.supportLevel : structureBrief.nearestSupport,
        resistanceLevel: Number.isFinite(parsed.resistanceLevel) ? parsed.resistanceLevel : structureBrief.nearestResistance,
        reversalZone: Number.isFinite(parsed.reversalZone) ? parsed.reversalZone : structureBrief.reversalZone,
        supportTouches: structureBrief.supportTouches,
        resistanceTouches: structureBrief.resistanceTouches,
        entryPrice,
        scanCandleTime: runningCandle.time,
        targetCandleTime,
        ...liveClockMeta,
        remainingSec,
        serverTime: exactServerTime,
        candlesAnalyzed: previousMarket.length + 1,
        totalCandlesLoaded: marketData.count ?? candles.length,
        createdAt: Date.now(),
        mtgNote: 'DIRECT + AUTO 1-STEP MTG',
      };

      const cacheTtlMs = Math.min(Math.max(remainingSec * 1000, 4000), 8000);
      candleScanCache.set(cacheKey, { expiresAt: Date.now() + cacheTtlMs, payload: signalPayload });
      if (candleScanCache.size > 40) {
        const nowTs = Date.now();
        for (const [k, v] of candleScanCache.entries()) {
          if (v.expiresAt <= nowTs) candleScanCache.delete(k);
        }
      }

      res.json({
        ok: true,
        signal: signalPayload,
      });
    } catch (error) {
      const errObj = error as Error & { code?: string; status?: number };
      if (errObj?.code?.startsWith('NXE_') || errObj?.code?.startsWith('TV_')) {
        sendApiError(
          res,
          error,
          provider === 'tradingview'
            ? 'Unable to read live candles from TradingView FXCM feed.'
            : 'Unable to read live candles from NXE QX Chart API.',
        );
        return;
      }
      const message = errObj?.message || 'AI price-action analysis failed.';
      const status =
        message.includes('API_KEY_INVALID') || message.includes('PERMISSION_DENIED')
          ? 403
          : message.includes('RESOURCE_EXHAUSTED')
            ? 429
            : 502;
      res.status(status).json({
        ok: false,
        code: 'AI_ANALYSIS_ERROR',
        error: message,
      });
    }
  });

  interface EvalResultPayload {
    status: 'WIN' | 'MTG_WIN' | 'LOSS' | 'DOJI' | 'PENDING' | 'MTG_PENDING';
    openPrice?: number;
    closePrice?: number;
    livePrice?: number;
    mtgTargetCandleTime?: number;
    mtgOpenPrice?: number;
    mtgClosePrice?: number;
    mtgLivePrice?: number;
    precision?: number;
    remainingSec?: number | null;
  }

  function evaluateSignalAgainstCandles(
    candles: RawCandle[],
    serverTime: number,
    precision: number,
    remainingSec: number | null,
    tf: number,
    targetCandleTime: number,
    direction: 'CALL' | 'PUT',
    mtgEnabled: boolean,
  ): EvalResultPayload {
    if (candles.length === 0) {
      return { status: 'PENDING', precision, remainingSec };
    }
    const newestCandle = candles[candles.length - 1];
    const targetCandle = candles.find((c) => c.time === targetCandleTime);

    if (!targetCandle) {
      return { status: 'PENDING', precision, remainingSec };
    }

    const isTargetClosed = serverTime >= targetCandle.time + tf || newestCandle.time > targetCandle.time;
    if (!isTargetClosed) {
      return {
        status: 'PENDING',
        openPrice: targetCandle.open,
        livePrice: targetCandle.close,
        precision,
        remainingSec,
      };
    }

    if (targetCandle.close === targetCandle.open) {
      return {
        status: 'DOJI',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        precision,
      };
    }

    const firstIsGreen = targetCandle.close > targetCandle.open;
    const firstWon = direction === 'CALL' ? firstIsGreen : !firstIsGreen;

    if (firstWon) {
      return {
        status: 'WIN',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        precision,
      };
    }

    // Direct entry missed — if MTG is OFF, finalize immediately as LOSS
    if (!mtgEnabled) {
      return {
        status: 'LOSS',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        precision,
      };
    }

    // 1-Step MTG enabled: track the immediately following candle in the same direction
    const mtgTargetCandleTime = targetCandleTime + tf;
    const mtgCandle = candles.find((c) => c.time === mtgTargetCandleTime);

    if (!mtgCandle) {
      return {
        status: 'MTG_PENDING',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        mtgTargetCandleTime,
        precision,
        remainingSec,
      };
    }

    const isMtgClosed = serverTime >= mtgCandle.time + tf || newestCandle.time > mtgCandle.time;
    if (!isMtgClosed) {
      return {
        status: 'MTG_PENDING',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        mtgTargetCandleTime,
        mtgOpenPrice: mtgCandle.open,
        mtgLivePrice: mtgCandle.close,
        precision,
        remainingSec,
      };
    }

    if (mtgCandle.close === mtgCandle.open) {
      return {
        status: 'DOJI',
        openPrice: targetCandle.open,
        closePrice: targetCandle.close,
        mtgTargetCandleTime,
        mtgOpenPrice: mtgCandle.open,
        mtgClosePrice: mtgCandle.close,
        precision,
      };
    }

    const mtgIsGreen = mtgCandle.close > mtgCandle.open;
    const mtgWon = direction === 'CALL' ? mtgIsGreen : !mtgIsGreen;

    return {
      status: mtgWon ? 'MTG_WIN' : 'LOSS',
      openPrice: targetCandle.open,
      closePrice: targetCandle.close,
      mtgTargetCandleTime,
      mtgOpenPrice: mtgCandle.open,
      mtgClosePrice: mtgCandle.close,
      precision,
    };
  }

  app.post('/api/signal/evaluate', async (req: Request, res: Response) => {
    const provider = parseDataProvider(req.body?.provider);
    const asset = sanitizeAsset(req.body?.symbol || req.body?.asset);
    const tf = parseTimeframe(req.body?.tf ?? 60);
    const targetCandleTime = Number(req.body?.targetCandleTime);
    const direction = req.body?.direction === 'PUT' ? 'PUT' : req.body?.direction === 'CALL' ? 'CALL' : null;
    const mtgEnabled = Boolean(req.body?.mtgEnabled);

    if (!asset || !tf || !Number.isFinite(targetCandleTime) || !direction) {
      res.status(400).json({ ok: false, code: 'INVALID_PARAMS', error: 'Invalid signal evaluation parameters.' });
      return;
    }

    try {
      const data = await fetchCandlesByProvider(provider, asset, tf);
      const candles = sanitizeCandles(data.candles);
      const serverTime =
        typeof data.server_time === 'number' && Number.isFinite(data.server_time)
          ? data.server_time
          : Math.floor(Date.now() / 1000);
      const precision = clampPrecision(data.precision, 5);
      const evaluated = evaluateSignalAgainstCandles(
        candles,
        serverTime,
        precision,
        data.remaining_sec ?? null,
        tf,
        targetCandleTime,
        direction,
        mtgEnabled,
      );

      res.json({ ok: true, ...evaluated });
    } catch (error) {
      sendApiError(res, error, 'Could not verify signal outcome from live candles.');
    }
  });

  app.post('/api/signal/evaluate-batch', async (req: Request, res: Response) => {
    const rawItems = Array.isArray(req.body?.items) ? req.body.items : [];
    if (rawItems.length === 0) {
      res.json({ ok: true, results: [] });
      return;
    }

    const validItems: Array<{
      id: string;
      provider: DataProvider;
      symbol: string;
      tf: number;
      targetCandleTime: number;
      direction: 'CALL' | 'PUT';
      mtgEnabled: boolean;
    }> = [];

    for (const raw of rawItems.slice(0, 30)) {
      const id = typeof raw?.id === 'string' && raw.id.length <= 120 ? raw.id : '';
      const provider = parseDataProvider(raw?.provider);
      const symbol = sanitizeAsset(raw?.symbol || raw?.asset);
      const tf = parseTimeframe(raw?.tf ?? 60);
      const targetCandleTime = Number(raw?.targetCandleTime);
      const direction = raw?.direction === 'PUT' ? 'PUT' : raw?.direction === 'CALL' ? 'CALL' : null;
      const mtgEnabled = Boolean(raw?.mtgEnabled);
      if (id && symbol && tf && Number.isFinite(targetCandleTime) && direction) {
        validItems.push({ id, provider, symbol, tf, targetCandleTime, direction, mtgEnabled });
      }
    }

    if (validItems.length === 0) {
      res.json({ ok: true, results: [] });
      return;
    }

    const grouped = new Map<string, typeof validItems>();
    for (const item of validItems) {
      const key = `${item.provider}__${item.symbol}__${item.tf}`;
      const existing = grouped.get(key);
      if (existing) existing.push(item);
      else grouped.set(key, [item]);
    }

    const results: Array<{ id: string } & EvalResultPayload> = [];

    await Promise.all(
      Array.from(grouped.values()).map(async (group) => {
        const { provider, symbol, tf } = group[0];
        try {
          const data = await fetchCandlesByProvider(provider, symbol, tf);
          const candles = sanitizeCandles(data.candles);
          const serverTime =
            typeof data.server_time === 'number' && Number.isFinite(data.server_time)
              ? data.server_time
              : Math.floor(Date.now() / 1000);
          const precision = clampPrecision(data.precision, 5);

          for (const item of group) {
            const evaluated = evaluateSignalAgainstCandles(
              candles,
              serverTime,
              precision,
              data.remaining_sec ?? null,
              tf,
              item.targetCandleTime,
              item.direction,
              item.mtgEnabled,
            );
            results.push({ id: item.id, ...evaluated });
          }
        } catch {
          for (const item of group) {
            results.push({ id: item.id, status: 'PENDING' });
          }
        }
      }),
    );

    res.json({ ok: true, results });
  });

  if (!isProduction) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req: Request, res: Response) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`RN signal bot server running on http://0.0.0.0:${PORT}`);
  });
}

createServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
