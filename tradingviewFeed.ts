import WebSocket from 'ws';

export type DataProvider = 'nxe' | 'tradingview';

export interface TvMarketDefinition {
  symbol: string;
  tvSymbol: string;
  name: string;
  category: 'major' | 'cross' | 'exotic' | 'metal';
  defaultPrecision: number;
  exchange: 'FXCM';
}

export interface TvCandle {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume?: number;
}

export interface TvCandlesResponse {
  ok: boolean;
  provider: 'tradingview';
  exchange: 'FXCM';
  tvSymbol: string;
  asset: string;
  symbol: string;
  tf: number;
  precision: number;
  price: number;
  direction: 'GREEN' | 'RED' | 'DOJI';
  remaining_sec: number;
  server_time: number;
  count: number;
  candles: TvCandle[];
  error?: string;
}

const TRADINGVIEW_WS_URL = 'wss://data.tradingview.com/socket.io/websocket';
const TRADINGVIEW_ORIGIN = 'https://www.tradingview.com';
const TRADINGVIEW_SUPPORTED_TFS = new Set([60, 120, 300, 900, 3600]);
const CACHE_TTL_MS = 1200;
const WS_TIMEOUT_MS = 9500;

/**
 * 45 live-verified TradingView FXCM markets (every symbol confirmed via
 * TradingView symbol_resolved with source2.id === "FXCM").
 */
export const TRADINGVIEW_FXCM_MARKETS: TvMarketDefinition[] = [
  // Majors (7)
  { symbol: 'EURUSD', tvSymbol: 'FX:EURUSD', name: 'EUR/USD', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'GBPUSD', tvSymbol: 'FX:GBPUSD', name: 'GBP/USD', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDJPY', tvSymbol: 'FX:USDJPY', name: 'USD/JPY', category: 'major', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'USDCHF', tvSymbol: 'FX:USDCHF', name: 'USD/CHF', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDCAD', tvSymbol: 'FX:USDCAD', name: 'USD/CAD', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'AUDUSD', tvSymbol: 'FX:AUDUSD', name: 'AUD/USD', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'NZDUSD', tvSymbol: 'FX:NZDUSD', name: 'NZD/USD', category: 'major', defaultPrecision: 5, exchange: 'FXCM' },

  // EUR Crosses (7)
  { symbol: 'EURGBP', tvSymbol: 'FX:EURGBP', name: 'EUR/GBP', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURJPY', tvSymbol: 'FX:EURJPY', name: 'EUR/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'EURCHF', tvSymbol: 'FX:EURCHF', name: 'EUR/CHF', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURCAD', tvSymbol: 'FX:EURCAD', name: 'EUR/CAD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURAUD', tvSymbol: 'FX:EURAUD', name: 'EUR/AUD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURNZD', tvSymbol: 'FX:EURNZD', name: 'EUR/NZD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURTRY', tvSymbol: 'FX:EURTRY', name: 'EUR/TRY', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },

  // GBP Crosses (5)
  { symbol: 'GBPJPY', tvSymbol: 'FX:GBPJPY', name: 'GBP/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'GBPCHF', tvSymbol: 'FX:GBPCHF', name: 'GBP/CHF', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'GBPCAD', tvSymbol: 'FX:GBPCAD', name: 'GBP/CAD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'GBPAUD', tvSymbol: 'FX:GBPAUD', name: 'GBP/AUD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'GBPNZD', tvSymbol: 'FX:GBPNZD', name: 'GBP/NZD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },

  // JPY Crosses (5)
  { symbol: 'AUDJPY', tvSymbol: 'FX:AUDJPY', name: 'AUD/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'NZDJPY', tvSymbol: 'FX:NZDJPY', name: 'NZD/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'CADJPY', tvSymbol: 'FX:CADJPY', name: 'CAD/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'CHFJPY', tvSymbol: 'FX:CHFJPY', name: 'CHF/JPY', category: 'cross', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'ZARJPY', tvSymbol: 'FX:ZARJPY', name: 'ZAR/JPY', category: 'exotic', defaultPrecision: 3, exchange: 'FXCM' },

  // Minor Crosses (6)
  { symbol: 'AUDCAD', tvSymbol: 'FX:AUDCAD', name: 'AUD/CAD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'AUDCHF', tvSymbol: 'FX:AUDCHF', name: 'AUD/CHF', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'AUDNZD', tvSymbol: 'FX:AUDNZD', name: 'AUD/NZD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'NZDCAD', tvSymbol: 'FX:NZDCAD', name: 'NZD/CAD', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'NZDCHF', tvSymbol: 'FX:NZDCHF', name: 'NZD/CHF', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'CADCHF', tvSymbol: 'FX:CADCHF', name: 'CAD/CHF', category: 'cross', defaultPrecision: 5, exchange: 'FXCM' },

  // USD Exotics (10)
  { symbol: 'USDTRY', tvSymbol: 'FX:USDTRY', name: 'USD/TRY', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDMXN', tvSymbol: 'FX:USDMXN', name: 'USD/MXN', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDZAR', tvSymbol: 'FX:USDZAR', name: 'USD/ZAR', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDSEK', tvSymbol: 'FX:USDSEK', name: 'USD/SEK', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDNOK', tvSymbol: 'FX:USDNOK', name: 'USD/NOK', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDHKD', tvSymbol: 'FX:USDHKD', name: 'USD/HKD', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDCNH', tvSymbol: 'FX:USDCNH', name: 'USD/CNH', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDPLN', tvSymbol: 'FX:USDPLN', name: 'USD/PLN', category: 'exotic', defaultPrecision: 4, exchange: 'FXCM' },
  { symbol: 'USDDKK', tvSymbol: 'FX:USDDKK', name: 'USD/DKK', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'USDHUF', tvSymbol: 'FX:USDHUF', name: 'USD/HUF', category: 'exotic', defaultPrecision: 3, exchange: 'FXCM' },

  // European & Cross Exotics (4)
  { symbol: 'EURNOK', tvSymbol: 'FX:EURNOK', name: 'EUR/NOK', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURSEK', tvSymbol: 'FX:EURSEK', name: 'EUR/SEK', category: 'exotic', defaultPrecision: 5, exchange: 'FXCM' },
  { symbol: 'EURHUF', tvSymbol: 'FX:EURHUF', name: 'EUR/HUF', category: 'exotic', defaultPrecision: 3, exchange: 'FXCM' },
  { symbol: 'TRYJPY', tvSymbol: 'FX:TRYJPY', name: 'TRY/JPY', category: 'exotic', defaultPrecision: 3, exchange: 'FXCM' },

  // Gold Spot (1)
  { symbol: 'XAUUSD', tvSymbol: 'FX:XAUUSD', name: 'XAU/USD', category: 'metal', defaultPrecision: 2, exchange: 'FXCM' },
];

const MARKET_BY_KEY = new Map<string, TvMarketDefinition>();
for (const market of TRADINGVIEW_FXCM_MARKETS) {
  MARKET_BY_KEY.set(market.symbol.toUpperCase(), market);
  MARKET_BY_KEY.set(market.tvSymbol.toUpperCase(), market);
  MARKET_BY_KEY.set(market.name.replace(/\//g, '').toUpperCase(), market);
  MARKET_BY_KEY.set(market.name.toUpperCase(), market);
}

const candleCache = new Map<string, { expiresAt: number; payload: TvCandlesResponse }>();
const inflightRequests = new Map<string, Promise<TvCandlesResponse>>();

function makeHttpError(message: string, code: string, status: number): Error & { code: string; status: number } {
  const err = new Error(message) as Error & { code: string; status: number };
  err.code = code;
  err.status = status;
  return err;
}

export function resolveTradingViewMarket(input: string): TvMarketDefinition | null {
  const normalized = input.trim().toUpperCase().replace(/\s+/g, '');
  if (!normalized) return null;
  const direct = MARKET_BY_KEY.get(normalized);
  if (direct) return direct;
  const stripped = normalized.replace(/^FX:/, '').replace(/^FXCM:/, '').replace(/[^A-Z0-9]/g, '');
  return MARKET_BY_KEY.get(stripped) ?? null;
}

const STATUS_CACHE_TTL_MS = 25_000;
const STATUS_WS_TIMEOUT_MS = 3800;

export interface TvMarketStatus {
  isOpen: boolean;
  session: string;
}

const statusCache: { expiresAt: number; data: Map<string, TvMarketStatus> | null } = {
  expiresAt: 0,
  data: null,
};
let inflightStatusPromise: Promise<Map<string, TvMarketStatus>> | null = null;

function getNewYorkClockParts(date: Date): { weekday: number; minutes: number } {
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    weekday: 'short',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  });
  const parts = formatter.formatToParts(date);
  const weekdayStr = parts.find((p) => p.type === 'weekday')?.value ?? 'Mon';
  const hour = Number(parts.find((p) => p.type === 'hour')?.value ?? '12');
  const minute = Number(parts.find((p) => p.type === 'minute')?.value ?? '0');
  const weekdayMap: Record<string, number> = {
    Sun: 0,
    Mon: 1,
    Tue: 2,
    Wed: 3,
    Thu: 4,
    Fri: 5,
    Sat: 6,
  };
  return {
    weekday: weekdayMap[weekdayStr] ?? 1,
    minutes: hour * 60 + minute,
  };
}

/**
 * Fallback FXCM session check in America/New_York time (auto-DST aware).
 * Standard FX: Sun 17:00 ET -> Fri 17:00 ET.
 * USDPLN: Fri closes 16:55 ET.
 * XAUUSD: Sun 18:00 ET -> Fri 16:45 ET with daily 17:00-18:00 ET break.
 */
export function isForexSessionOpenBySchedule(symbol: string, now: Date = new Date()): boolean {
  const clean = symbol.toUpperCase().replace(/[^A-Z]/g, '');
  const { weekday, minutes } = getNewYorkClockParts(now);

  if (weekday === 6) return false; // Saturday always closed

  const isGold = clean === 'XAUUSD' || clean.includes('XAU') || clean.includes('GOLD');
  const isUsdPln = clean === 'USDPLN';

  if (isGold) {
    if (weekday === 0) return minutes >= 18 * 60;
    if (weekday === 5) return minutes < 16 * 60 + 45;
    // Mon-Thu daily maintenance break 17:00-18:00 ET
    return !(minutes >= 17 * 60 && minutes < 18 * 60);
  }

  if (weekday === 0) return minutes >= 17 * 60;
  if (weekday === 5) return minutes < (isUsdPln ? 16 * 60 + 55 : 17 * 60);
  return true;
}

export function getCachedTradingViewStatuses(): Map<string, TvMarketStatus> | null {
  if (statusCache.data && statusCache.expiresAt > Date.now()) {
    return statusCache.data;
  }
  return null;
}

export async function fetchTradingViewMarketStatuses(bypassCache = false): Promise<Map<string, TvMarketStatus>> {
  if (!bypassCache && statusCache.data && statusCache.expiresAt > Date.now()) {
    return statusCache.data;
  }
  if (!bypassCache && inflightStatusPromise) {
    return inflightStatusPromise;
  }

  const promise = new Promise<Map<string, TvMarketStatus>>((resolve) => {
    const result = new Map<string, TvMarketStatus>();
    const tradableBySymbol = new Map<string, boolean>();
    const allTvSymbols = TRADINGVIEW_FXCM_MARKETS.map((m) => m.tvSymbol);
    const quoteSession = `qs_${Math.random().toString(36).slice(2, 10)}`;
    let settled = false;

    let ws: WebSocket;
    try {
      ws = new WebSocket(TRADINGVIEW_WS_URL, {
        headers: {
          Origin: TRADINGVIEW_ORIGIN,
          'User-Agent': 'Mozilla/5.0',
        },
        handshakeTimeout: 3500,
      });
    } catch {
      resolve(result);
      return;
    }

    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
          ws.close();
        }
      } catch {
        // Ignore close errors
      }
      resolve(result);
    };

    const timer = setTimeout(finish, STATUS_WS_TIMEOUT_MS);

    ws.on('open', () => {
      try {
        ws.send(encodeTvMessage('set_auth_token', ['unauthorized_user_token']));
        ws.send(encodeTvMessage('quote_create_session', [quoteSession]));
        ws.send(encodeTvMessage('quote_set_fields', [quoteSession, 'current_session', 'is_tradable']));
        ws.send(encodeTvMessage('quote_add_symbols', [quoteSession, ...allTvSymbols]));
      } catch {
        finish();
      }
    });

    ws.on('message', (data: WebSocket.RawData) => {
      const text = typeof data === 'string' ? data : data.toString('utf8');
      const frames = parseTvFrames(text);
      for (const frame of frames) {
        if (frame.startsWith('~h~')) {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(`~m~${frame.length}~m~${frame}`);
          }
          continue;
        }
        let parsed: { m?: string; p?: unknown[] } | null = null;
        try {
          parsed = JSON.parse(frame) as { m?: string; p?: unknown[] };
        } catch {
          continue;
        }
        if (parsed?.m === 'qsd' && Array.isArray(parsed.p)) {
          const entry = parsed.p[1] as { n?: string; v?: { current_session?: string; is_tradable?: boolean } } | undefined;
          const tvSym = entry?.n;
          const v = entry?.v;
          if (!tvSym || !v) continue;
          if (typeof v.current_session === 'string' || typeof v.is_tradable === 'boolean') {
            const market = MARKET_BY_KEY.get(tvSym.toUpperCase());
            if (!market) continue;
            const prev = result.get(market.symbol);
            const session = typeof v.current_session === 'string' ? v.current_session : (prev?.session ?? '');
            const tradable =
              typeof v.is_tradable === 'boolean'
                ? v.is_tradable
                : (tradableBySymbol.get(market.symbol) ?? true);
            tradableBySymbol.set(market.symbol, tradable);
            const isOpen = session ? session === 'market' && tradable : prev?.isOpen ?? true;
            result.set(market.symbol, { isOpen, session });
            if (result.size >= TRADINGVIEW_FXCM_MARKETS.length) {
              let allHaveSession = true;
              for (const item of result.values()) {
                if (!item.session) {
                  allHaveSession = false;
                  break;
                }
              }
              if (allHaveSession) {
                finish();
                return;
              }
            }
          }
        }
      }
    });

    ws.on('error', finish);
    ws.on('close', finish);
  });

  inflightStatusPromise = promise;
  try {
    const resolved = await promise;
    if (resolved.size > 0) {
      statusCache.data = resolved;
      statusCache.expiresAt = Date.now() + STATUS_CACHE_TTL_MS;
    }
    return resolved;
  } finally {
    if (inflightStatusPromise === promise) {
      inflightStatusPromise = null;
    }
  }
}

export function listTradingViewMarkets() {
  return TRADINGVIEW_FXCM_MARKETS.map((m) => ({
    symbol: m.symbol,
    name: m.name,
    exchange: m.exchange,
    tvSymbol: m.tvSymbol,
    provider: 'tradingview' as const,
    category: m.category,
  }));
}

export async function listTradingViewMarketsWithStatus(bypassCache = false) {
  const liveStatuses = await fetchTradingViewMarketStatuses(bypassCache);
  const now = new Date();
  return TRADINGVIEW_FXCM_MARKETS.map((m) => {
    const live = liveStatuses.get(m.symbol);
    const isOpen = live?.session ? live.isOpen : isForexSessionOpenBySchedule(m.symbol, now);
    return {
      symbol: m.symbol,
      name: m.name,
      exchange: m.exchange,
      tvSymbol: m.tvSymbol,
      provider: 'tradingview' as const,
      category: m.category,
      isOpen,
      marketStatus: isOpen ? ('open' as const) : ('closed' as const),
    };
  });
}

function tfToTvResolution(tf: number): { resolution: string; aggregateMinutes: number } {
  switch (tf) {
    case 60:
      return { resolution: '1', aggregateMinutes: 1 };
    case 120:
      // TradingView public WebSocket blocks custom '2' resolution; aggregate 2x live 1m bars accurately
      return { resolution: '1', aggregateMinutes: 2 };
    case 300:
      return { resolution: '5', aggregateMinutes: 1 };
    case 900:
      return { resolution: '15', aggregateMinutes: 1 };
    case 3600:
      return { resolution: '60', aggregateMinutes: 1 };
    default:
      throw makeHttpError(
        'TradingView FXCM live feed supports 1m, 2m, 5m, 15m, and 1h timeframes. Switch to 1m+ or turn on NXE API for sub-minute candles.',
        'TV_UNSUPPORTED_TIMEFRAME',
        400,
      );
  }
}

function pricescaleToPrecision(pricescale: number | null, fallback: number): number {
  if (!pricescale || !Number.isFinite(pricescale) || pricescale <= 1) {
    return fallback;
  }
  const digits = Math.round(Math.log10(pricescale));
  return Math.max(0, Math.min(10, digits));
}

function encodeTvMessage(method: string, params: unknown[]): string {
  const payload = JSON.stringify({ m: method, p: params });
  return `~m~${payload.length}~m~${payload}`;
}

function parseTvFrames(raw: string): string[] {
  const frames: string[] = [];
  let cursor = 0;
  while (cursor < raw.length) {
    if (!raw.startsWith('~m~', cursor)) break;
    const lenEnd = raw.indexOf('~m~', cursor + 3);
    if (lenEnd === -1) break;
    const len = Number(raw.slice(cursor + 3, lenEnd));
    if (!Number.isFinite(len) || len < 0) break;
    const bodyStart = lenEnd + 3;
    const bodyEnd = bodyStart + len;
    if (bodyEnd > raw.length) break;
    frames.push(raw.slice(bodyStart, bodyEnd));
    cursor = bodyEnd;
  }
  return frames;
}

function aggregateCandles(bars: TvCandle[], bucketSec: number): TvCandle[] {
  const map = new Map<number, TvCandle>();
  for (const bar of bars) {
    const bucket = Math.floor(bar.time / bucketSec) * bucketSec;
    const existing = map.get(bucket);
    if (!existing) {
      map.set(bucket, {
        time: bucket,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume ?? 0,
      });
    } else {
      existing.high = Math.max(existing.high, bar.high);
      existing.low = Math.min(existing.low, bar.low);
      existing.close = bar.close;
      existing.volume = (existing.volume ?? 0) + (bar.volume ?? 0);
    }
  }
  return Array.from(map.values()).sort((a, b) => a.time - b.time);
}

function roundPrice(val: number, precision: number): number {
  return Number(val.toFixed(precision));
}

function fetchTradingViewSeriesOnce(
  market: TvMarketDefinition,
  tf: number,
  barCount: number,
): Promise<TvCandlesResponse> {
  const { resolution, aggregateMinutes } = tfToTvResolution(tf);
  const requestBars = aggregateMinutes > 1 ? Math.max(barCount * aggregateMinutes + 4, 420) : Math.max(barCount, 220);

  return new Promise<TvCandlesResponse>((resolve, reject) => {
    const ws = new WebSocket(TRADINGVIEW_WS_URL, {
      headers: {
        Origin: TRADINGVIEW_ORIGIN,
        'User-Agent': 'Mozilla/5.0',
      },
      handshakeTimeout: 7000,
    });

    const chartSession = `cs_${Math.random().toString(36).slice(2, 12)}`;
    const barsByTime = new Map<number, TvCandle>();
    let resolvedPricescale: number | null = null;
    let serverTime = Math.floor(Date.now() / 1000);
    let settled = false;

    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
          ws.close();
        }
      } catch {
        // Ignore close errors
      }
      fn();
    };

    const timer = setTimeout(() => {
      if (barsByTime.size > 0) {
        finish(() => resolve(buildPayload()));
      } else {
        finish(() =>
          reject(
            makeHttpError(
              'Timed out waiting for live TradingView FXCM candle data. Please retry.',
              'TV_TIMEOUT',
              502,
            ),
          ),
        );
      }
    }, WS_TIMEOUT_MS);

    const buildPayload = (): TvCandlesResponse => {
      const precision = pricescaleToPrecision(resolvedPricescale, market.defaultPrecision);
      let candles: TvCandle[] = Array.from(barsByTime.values())
        .sort((a, b) => a.time - b.time)
        .map((c) => ({
          time: c.time,
          open: roundPrice(c.open, precision),
          high: roundPrice(c.high, precision),
          low: roundPrice(c.low, precision),
          close: roundPrice(c.close, precision),
          volume: c.volume,
        }));

      if (aggregateMinutes > 1) {
        candles = aggregateCandles(candles, tf).slice(-Math.max(barCount, 210));
      }

      const lastCandle = candles[candles.length - 1];
      const nowSec = Math.max(serverTime, lastCandle ? lastCandle.time : 0);
      const remainingSec = lastCandle ? Math.max(0, lastCandle.time + tf - nowSec) : tf;
      const price = lastCandle ? lastCandle.close : 0;
      const direction: 'GREEN' | 'RED' | 'DOJI' = !lastCandle
        ? 'DOJI'
        : lastCandle.close > lastCandle.open
          ? 'GREEN'
          : lastCandle.close < lastCandle.open
            ? 'RED'
            : 'DOJI';

      return {
        ok: true,
        provider: 'tradingview',
        exchange: market.exchange,
        tvSymbol: market.tvSymbol,
        asset: market.symbol,
        symbol: market.symbol,
        tf,
        precision,
        price,
        direction,
        remaining_sec: remainingSec,
        server_time: nowSec,
        count: candles.length,
        candles,
      };
    };

    ws.on('open', () => {
      try {
        ws.send(encodeTvMessage('set_auth_token', ['unauthorized_user_token']));
        ws.send(encodeTvMessage('chart_create_session', [chartSession, '']));
        ws.send(
          encodeTvMessage('resolve_symbol', [
            chartSession,
            'sds_sym_1',
            `=${JSON.stringify({ symbol: market.tvSymbol, adjustment: 'splits' })}`,
          ]),
        );
        ws.send(encodeTvMessage('create_series', [chartSession, 'sds_1', 's1', 'sds_sym_1', resolution, requestBars, '']));
      } catch {
        finish(() =>
          reject(
            makeHttpError('Failed to initialize TradingView FXCM stream.', 'TV_WS_ERROR', 502),
          ),
        );
      }
    });

    ws.on('message', (data: WebSocket.RawData) => {
      const text = typeof data === 'string' ? data : data.toString('utf8');
      const frames = parseTvFrames(text);
      for (const frame of frames) {
        if (frame.startsWith('~h~')) {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(`~m~${frame.length}~m~${frame}`);
          }
          continue;
        }
        let parsed: { m?: string; p?: unknown[]; t?: number } | null = null;
        try {
          parsed = JSON.parse(frame) as { m?: string; p?: unknown[]; t?: number };
        } catch {
          continue;
        }
        if (!parsed || typeof parsed !== 'object') continue;

        if (typeof parsed.t === 'number' && Number.isFinite(parsed.t)) {
          serverTime = Math.floor(parsed.t);
        }

        if (parsed.m === 'symbol_resolved' && Array.isArray(parsed.p)) {
          const info = parsed.p[2] as { pricescale?: number; source2?: { id?: string } } | undefined;
          if (info && typeof info.pricescale === 'number' && Number.isFinite(info.pricescale)) {
            resolvedPricescale = info.pricescale;
          }
        } else if (parsed.m === 'symbol_error' || parsed.m === 'series_error') {
          const detail = Array.isArray(parsed.p) ? String(parsed.p[2] ?? parsed.p[3] ?? '') : '';
          finish(() =>
            reject(
              makeHttpError(
                `TradingView FXCM feed error for ${market.name}${detail ? ` (${detail})` : ''}.`,
                'TV_SERIES_ERROR',
                502,
              ),
            ),
          );
          return;
        } else if ((parsed.m === 'timescale_update' || parsed.m === 'du') && Array.isArray(parsed.p)) {
          const payloadObj = parsed.p[1] as { sds_1?: { s?: Array<{ v?: number[] }> } } | undefined;
          const series = payloadObj?.sds_1?.s;
          if (Array.isArray(series)) {
            for (const entry of series) {
              const v = entry?.v;
              if (
                Array.isArray(v) &&
                v.length >= 5 &&
                typeof v[0] === 'number' &&
                Number.isFinite(v[0]) &&
                typeof v[1] === 'number' &&
                Number.isFinite(v[1]) &&
                typeof v[2] === 'number' &&
                Number.isFinite(v[2]) &&
                typeof v[3] === 'number' &&
                Number.isFinite(v[3]) &&
                typeof v[4] === 'number' &&
                Number.isFinite(v[4])
              ) {
                barsByTime.set(Math.floor(v[0]), {
                  time: Math.floor(v[0]),
                  open: v[1],
                  high: v[2],
                  low: v[3],
                  close: v[4],
                  volume: typeof v[5] === 'number' && Number.isFinite(v[5]) ? v[5] : undefined,
                });
              }
            }
            if (barsByTime.size > 0) {
              finish(() => resolve(buildPayload()));
              return;
            }
          }
        }
      }
    });

    ws.on('error', () => {
      finish(() =>
        reject(
          makeHttpError(
            'Could not connect to the live TradingView FXCM WebSocket feed.',
            'TV_UNREACHABLE',
            502,
          ),
        ),
      );
    });

    ws.on('close', () => {
      if (!settled) {
        if (barsByTime.size > 0) {
          finish(() => resolve(buildPayload()));
        } else {
          finish(() =>
            reject(
              makeHttpError(
                'TradingView FXCM feed closed before delivering candle data.',
                'TV_CLOSED',
                502,
              ),
            ),
          );
        }
      }
    });
  });
}

export async function fetchTradingViewCandles(
  assetInput: string,
  tf: number,
  barCount = 220,
  bypassCache = false,
): Promise<TvCandlesResponse> {
  if (!TRADINGVIEW_SUPPORTED_TFS.has(tf)) {
    throw makeHttpError(
      'TradingView FXCM live feed supports 1m, 2m, 5m, 15m, and 1h timeframes. Switch to 1m+ or enable NXE API for 5s/15s/30s.',
      'TV_UNSUPPORTED_TIMEFRAME',
      400,
    );
  }

  const market = resolveTradingViewMarket(assetInput);
  if (!market) {
    throw makeHttpError(
      `Market "${assetInput}" is not in the 45 verified TradingView FXCM pairs list.`,
      'TV_UNKNOWN_SYMBOL',
      400,
    );
  }

  const cacheKey = `${market.symbol}__${tf}`;
  if (!bypassCache) {
    const cached = candleCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      const ageSec = Math.max(0, (Date.now() - (cached.expiresAt - CACHE_TTL_MS)) / 1000);
      const adjustedServerTime = cached.payload.server_time + ageSec;
      const lastCandle = cached.payload.candles[cached.payload.candles.length - 1];
      return {
        ...cached.payload,
        server_time: adjustedServerTime,
        remaining_sec: lastCandle ? Math.max(0, lastCandle.time + tf - adjustedServerTime) : cached.payload.remaining_sec,
      };
    }

    const existing = inflightRequests.get(cacheKey);
    if (existing) {
      return existing;
    }
  }

  const promise = fetchTradingViewSeriesOnce(market, tf, barCount)
    .then((result) => {
      candleCache.set(cacheKey, {
        expiresAt: Date.now() + CACHE_TTL_MS,
        payload: result,
      });
      if (candleCache.size > 60) {
        const now = Date.now();
        for (const [k, v] of candleCache.entries()) {
          if (v.expiresAt <= now) candleCache.delete(k);
        }
      }
      return result;
    })
    .finally(() => {
      if (!bypassCache && inflightRequests.get(cacheKey) === promise) {
        inflightRequests.delete(cacheKey);
      }
    });

  if (!bypassCache) {
    inflightRequests.set(cacheKey, promise);
  }
  return promise;
}
