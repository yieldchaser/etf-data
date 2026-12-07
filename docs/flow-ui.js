(function (root) {
  'use strict';

  const QuantCore = (typeof root !== 'undefined' && root.QuantCore)
    || (typeof require === 'function' ? (function () { try { return require('./quant-core.js'); } catch (e) { return null; } })() : null);

  const MARKET_TABS = new Set(['matrix', 'pricelog', 'yields', 'periodic', 'drawdown', 'holdingperiod', 'seasonality', 'correlation', 'volatility', 'flows']);

  const RANGE_PRESETS = [
    { key: '1m', label: '1M', count: 22 },
    { key: '3m', label: '3M', count: 66 },
    { key: '6m', label: '6M', count: 130 },
    { key: '1y', label: '1Y', count: 252 },
    { key: '3y', label: '3Y', count: 756 },
    { key: '5y', label: '5Y', count: 1260 },
    { key: 'max', label: 'Max', count: null }
  ];

  const CHART_TABS = [
    { key: 'workbench', label: 'Workbench' },
    { key: 'daily', label: 'Daily flow' },
    { key: 'cumulative', label: 'Cumulative' },
    { key: 'percentile', label: 'Percentile' },
    { key: 'intensity', label: 'Z-score' },
    { key: 'price', label: 'Price + flow' }
  ];

  const CATEGORY_LABELS = {
    long_only: 'Unleveraged',
    daily_2x: 'Daily 2x',
    inverse: 'Targeted inverse',
    index_leverage: 'Index leverage'
  };

  const LOCAL_SOURCE_LABEL = 'Historical flow dataset';

  const COLORS = {
    text: '#e8edf3',
    muted: '#b1bdca',
    subtle: '#8d9aaa',
    grid: '#161b22',
    axis: '#334155',
    positive: '#34d399',
    negative: '#fb7185',
    accent: '#8bc7e3',
    cyan: '#22d3ee',
    accentSoft: '#38bdf8',
    neutral: '#64748b',
    warning: '#fbbf24'
  };

  const FLOW_CACHE = new Map();
  const FLOW_METRIC_CACHE = new Map();
  const LIVE_QUOTES_REMOTE_URL = 'https://raw.githubusercontent.com/yieldchaser/etf-data/live-quotes/etf_quotes.json';
  const LIVE_QUOTES_LOCAL_URL = 'data/live/etf_quotes.json';
  const LIVE_QUOTES_POLL_MS = 300000;
  const LIVE_QUOTES_TIMEOUT_MS = 15000;

  function formatLiveSessionLabel(sessionRaw) {
    const s = String(sessionRaw || '').trim().toLowerCase();
    if (s === 'overnight' || s === 'on') return 'Overnight';
    if (s === 'pre' || s === 'premarket' || s === 'pre_market' || s === 'pre-market') return 'Pre';
    if (s === 'after' || s === 'post' || s === 'afterhours' || s === 'after_hours' || s === 'after-hours' || s === 'postmarket') return 'After';
    if (s === 'closed') return 'Closed';
    if (s === 'live' || s === 'regular' || s === 'market' || s === 'intraday' || s === 'open') return 'Live';
    return '';
  }

  function formatEtClock(isoOrTs) {
    if (!isoOrTs) return '';
    try {
      const dt = new Date(isoOrTs);
      if (Number.isNaN(dt.getTime())) return '';
      const fmt = new Intl.DateTimeFormat('en-US', {
        timeZone: 'America/New_York',
        hour: '2-digit',
        minute: '2-digit',
        hour12: false
      });
      return `${fmt.format(dt)} ET`;
    } catch (_) {
      return '';
    }
  }

  function normalizeLiveQuotesMap(payload) {
    const out = {};
    if (!payload || typeof payload !== 'object') return out;
    const rawMap = payload.quotes || payload.tickers || payload.data || {};
    if (!rawMap || typeof rawMap !== 'object') return out;
    const fallbackSession = payload.session || null;
    const fallbackDate = payload.session_date || payload.date || null;
    for (const [tk, raw] of Object.entries(rawMap)) {
      if (!raw || typeof raw !== 'object') continue;
      const price = finiteNumber(raw.price ?? raw.last ?? raw.c ?? raw.regular_price);
      const prevClose = finiteNumber(raw.prev_close ?? raw.prevClose ?? raw.pc);
      let chgPct = finiteNumber(raw.chg_pct ?? raw.change_pct ?? raw.chgPct ?? raw.pct_change);
      if (chgPct === null && price !== null && prevClose !== null && prevClose > 0) {
        chgPct = ((price - prevClose) / prevClose) * 100;
      }
      const vol = finiteNumber(raw.volume ?? raw.vol ?? raw.v);
      const avgVol20 = finiteNumber(raw.avg_volume_20d ?? raw.avg_vol_20d);
      let rvol = finiteNumber(raw.rvol ?? raw.live_rvol);
      if (rvol === null && vol !== null && avgVol20 !== null && avgVol20 > 0) {
        rvol = vol / avgVol20;
      }
      out[String(tk).trim().toUpperCase()] = {
        price,
        prevClose,
        chgPct,
        vol,
        rvol,
        open: finiteNumber(raw.open ?? raw.o),
        high: finiteNumber(raw.high ?? raw.h),
        low: finiteNumber(raw.low ?? raw.l),
        date: raw.date ?? raw.d ?? raw.session_date ?? fallbackDate ?? null,
        session: raw.session ?? fallbackSession ?? null,
        extPrice: finiteNumber(raw.ext_price ?? raw.live_premarket_price ?? raw.extended_price),
        extChgPct: finiteNumber(raw.ext_chg_pct ?? raw.live_premarket_chg_pct ?? raw.extended_chg_pct),
        extSession: raw.ext_session ?? raw.live_ext_session ?? raw.session ?? fallbackSession ?? null
      };
    }
    return out;
  }

  async function fetchLiveQuotesPayload(options = {}) {
    if (typeof fetch !== 'function') return { payload: null, source: '' };
    const bucket = options.force ? Date.now() : Math.floor(Date.now() / 60000);
    const isBrowserHttp = typeof window !== 'undefined' && /^https?:$/i.test(String(window.location?.protocol || ''));

    const fetchJsonWithTimeout = async (url, timeoutMs) => {
      let timer = null;
      let localController = null;
      let onOuterAbort = null;
      try {
        const init = {};
        if (typeof AbortController !== 'undefined') {
          localController = new AbortController();
          init.signal = localController.signal;
          if (options.signal) {
            if (options.signal.aborted) return null;
            onOuterAbort = () => localController.abort();
            options.signal.addEventListener('abort', onOuterAbort, { once: true });
          }
          if (timeoutMs > 0) {
            timer = setTimeout(() => localController.abort(), timeoutMs);
          }
        }
        const res = await fetch(url, init).catch(() => null);
        if (!res || !res.ok) return null;
        const json = await res.json().catch(() => null);
        if (!json || typeof json !== 'object') return null;
        if (!json.quotes && !json.tickers && !json.data) return null;
        return json;
      } catch (_) {
        return null;
      } finally {
        if (timer) clearTimeout(timer);
        if (options.signal && onOuterAbort) {
          options.signal.removeEventListener('abort', onOuterAbort);
        }
      }
    };

    if (isBrowserHttp) {
      const remoteUrl = `${LIVE_QUOTES_REMOTE_URL}?v=${bucket}`;
      let remoteJson = await fetchJsonWithTimeout(remoteUrl, LIVE_QUOTES_TIMEOUT_MS);
      if (!remoteJson && !options.signal?.aborted) {
        const retryBucket = `${bucket}_${Date.now()}`;
        remoteJson = await fetchJsonWithTimeout(`${LIVE_QUOTES_REMOTE_URL}?v=${retryBucket}`, LIVE_QUOTES_TIMEOUT_MS);
      }
      if (remoteJson) return { payload: remoteJson, source: 'remote' };
    }

    if (options.signal?.aborted) return { payload: null, source: '' };
    const localUrl = `${LIVE_QUOTES_LOCAL_URL}?v=${bucket}`;
    const localJson = await fetchJsonWithTimeout(localUrl, isBrowserHttp ? LIVE_QUOTES_TIMEOUT_MS : 0);
    if (localJson) return { payload: localJson, source: 'local' };
    return { payload: null, source: '' };
  }

  function finiteNumber(value) {
    if (value === null || value === undefined || value === '' || typeof value === 'boolean') return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
  }

  function integerValue(value) {
    const number = finiteNumber(value);
    return number === null ? null : Math.trunc(number);
  }

  function effective1dFlow(item) {
    if (!item || item.flow_reversal) return 0;
    return finiteNumber(item.latest_flow) || 0;
  }

  function effective1dFlowOrNull(item) {
    if (!item) return null;
    if (item.flow_reversal) return 0;
    return finiteNumber(item.latest_flow);
  }

  function effectiveZScore(item) {
    if (!item || item.flow_reversal) return 0;
    return finiteNumber(item.flow_zscore) || 0;
  }

  function marketHistoryTab(search) {
    const tab = new URLSearchParams(search || '').get('tab');
    return MARKET_TABS.has(tab) ? tab : 'matrix';
  }

  function flowHistoryState(search) {
    const params = new URLSearchParams(search || '');
    const chart = params.get('chart') || 'workbench';
    const view = params.get('view');
    const ticker = String(params.get('flow') || params.get('ticker') || '').trim().toUpperCase();
    return {
      ticker,
      range: params.get('range') || '1y',
      priceEnabled: params.get('price') !== '0',
      chart: CHART_TABS.some(tab => tab.key === chart) ? chart : 'workbench',
      view: ['studio', 'scanner', 'matrix', 'volume_studies', 'macd_strategy', 'trough_peak'].includes(view) ? view : (ticker ? 'studio' : null)
    };
  }

  function reconcileFlowHistory(app, search) {
    const next = flowHistoryState(search);
    if (next.view) app.flowViewMode = next.view;
    else if (!next.ticker && 'flowViewMode' in app) app.flowViewMode = 'scanner';
    const studyParam = new URLSearchParams(search || '').get('study');
    if (studyParam && Array.isArray(app.vsStudiesList) && app.vsStudiesList.some(s => s.key === studyParam)) {
      app.vsActiveStudy = studyParam;
      if (typeof VolumeStudies !== 'undefined') VolumeStudies.state.study = studyParam;
    }
    app.flowTicker = next.ticker;
    app.flowRangePreset = next.range;
    app.flowPriceEnabled = next.priceEnabled;
    app.flowChartTab = next.chart;
    app.flowChartMessage = '';
    const chartChanged = typeof app.flowEnsureChartTab === 'function' ? app.flowEnsureChartTab() : false;
    if (chartChanged && app.flowData?.ticker === next.ticker && typeof app._flowWriteUrl === 'function') app._flowWriteUrl(false);
    app.flowSearchOpen = false;
    app.flowSearchActiveIndex = -1;
    app._flowMetricCacheKey = '';
    app._flowMetricCache = null;
    if (!next.ticker) {
      if (app.flowAbortController) app.flowAbortController.abort();
      app.flowRequestId += 1;
      app.flowAbortController = null;
      app.flowData = null;
      app.flowDataState = 'pending';
      app.flowDataError = '';
      return next;
    }
    if (app.flowData?.ticker === next.ticker) {
      app._flowApplyUrlRange();
      if (next.view === 'volume_studies' && typeof VolumeStudies !== 'undefined') {
        const opts = { catalogInstruments: app.flowCatalog?.instruments, liveQuotes: app.flowLiveQuotesPayload };
        if (typeof app.$nextTick === 'function') {
          app.$nextTick(() => VolumeStudies.loadTicker(next.ticker, opts));
        } else {
          VolumeStudies.loadTicker(next.ticker, opts);
        }
      }
      if (next.view === 'macd_strategy' && typeof MACDStrategy !== 'undefined') {
        if (app.flowLiveQuotesPayload && typeof MACDStrategy.setLiveQuotes === 'function') {
          MACDStrategy.setLiveQuotes(app.flowLiveQuotesPayload);
        }
        if (typeof app.$nextTick === 'function') {
          app.$nextTick(() => MACDStrategy.mount(next.ticker));
        } else {
          MACDStrategy.mount(next.ticker);
        }
      }
      if (next.view === 'trough_peak' && typeof TroughPeak !== 'undefined') {
        const opts = { catalogInstruments: app.flowCatalog?.instruments };
        if (typeof app.$nextTick === 'function') {
          app.$nextTick(() => TroughPeak.mount(next.ticker, opts));
        } else {
          TroughPeak.mount(next.ticker, opts);
        }
      }
      return next;
    }
    app.selectFlowTicker(next.ticker, { writeUrl: false, push: false });
    return next;
  }

  function escapeHtml(value) {
    return String(value ?? '')
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#039;');
  }

  function titleCaseCategory(value) {
    if (CATEGORY_LABELS[value]) return CATEGORY_LABELS[value];
    return String(value || 'Catalog')
      .replaceAll('_', ' ')
      .replace(/\b\w/g, character => character.toUpperCase());
  }

  function shortCategoryName(value) {
    const raw = String(value || 'Catalog').replace(/^\d+\.\s*/, '').replace(/\s*\(Pruned.*\)$/i, '');
    return raw
      .replace('Single-Stock Leveraged (Bull) — AI, Semis & High-Beta Tech', 'AI & Semis Single-Stock (Bull)')
      .replace('Single-Stock Leveraged (Bull) — Mega-Cap Giants, Crypto & Consumer', 'Mega-Cap & Crypto (Bull)')
      .replace('Technology, Semiconductor & Thematic (Bull)', 'Tech & Thematic (Bull)')
      .replace('Broad Market Equity Index (Bull)', 'Broad Market Index (Bull)')
      .replace('Sector Specific Leveraged (Bull)', 'Sector Specific (Bull)')
      .replace('Commodities, Energy & Volatility (Bull)', 'Commodities & Vol (Bull)')
      .replace('Fixed Income, Currencies & Crypto (Bull)', 'Fixed Income & Bonds (Bull)')
      .replace('Selective Benchmark Hedging / Tactical Shorts', 'Tactical Benchmark Shorts')
      .replace('Core Benchmarks, Factor Rotation & High-Beta Anchors', 'Core Anchors & Factors');
  }

  function formatMoney(value, options) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    const settings = options || {};
    const sign = settings.signed === false ? '' : number > 0 ? '+' : number < 0 ? '−' : '';
    const absolute = Math.abs(number);
    const prefix = number < 0 ? '−$' : '$';
    if (absolute >= 1e12) return `${sign === '−' ? '' : sign}${prefix}${(absolute / 1e12).toFixed(2)}T`;
    if (absolute >= 1e9) {
      const b = absolute / 1e9;
      const formattedB = (b >= 10 && b % 1 === 0) ? b.toFixed(0) : b.toFixed(2);
      return `${sign === '−' ? '' : sign}${prefix}${formattedB}B`;
    }
    if (absolute >= 1e6) {
      const m = absolute / 1e6;
      const formattedM = (m >= 100 && m % 1 === 0) ? m.toFixed(0) : m.toFixed(1);
      return `${sign === '−' ? '' : sign}${prefix}${formattedM}M`;
    }
    if (absolute >= 1e3) return `${sign === '−' ? '' : sign}${prefix}${(absolute / 1e3).toFixed(0)}K`;
    return `${sign === '−' ? '' : sign}${prefix}${absolute.toFixed(0)}`;
  }

  function formatNumber(value, digits) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    return number.toFixed(digits === undefined ? 2 : digits);
  }

  function formatPercent(value) {
    const number = finiteNumber(value);
    return number === null ? '—' : `${number.toFixed(1)}%`;
  }

  function formatSignedPercent(value) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    return `${number > 0 ? '+' : number < 0 ? '−' : ''}${Math.abs(number).toFixed(1)}%`;
  }

  function formatPrice(value) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    return `$${number.toFixed(number >= 100 ? 2 : 4)}`;
  }

  function daysSince(value) {
    if (!value) return null;
    const date = new Date(`${String(value).slice(0, 10)}T00:00:00Z`);
    if (Number.isNaN(date.getTime())) return null;
    const now = new Date();
    const today = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate());
    return Math.round((today - date.getTime()) / 86400000);
  }

  function completeRollingSums(records, windowSize) {
    const size = Math.max(1, Math.trunc(windowSize || 10));
    const output = new Array(records.length).fill(null);
    for (let index = size - 1; index < records.length; index += 1) {
      let total = 0;
      let complete = true;
      for (let offset = index - size + 1; offset <= index; offset += 1) {
        const value = finiteNumber(records[offset] && records[offset].flow);
        if (value === null) {
          complete = false;
          break;
        }
        total += value;
      }
      if (complete) output[index] = total;
    }
    return output;
  }

  function completeRollingMean(records, index, windowSize) {
    const size = Math.max(1, Math.trunc(windowSize || 20));
    if (index < size - 1) return null;
    let total = 0;
    for (let offset = index - size + 1; offset <= index; offset += 1) {
      const value = finiteNumber(records[offset] && records[offset].flow);
      if (value === null) return null;
      total += value;
    }
    return total / size;
  }

  function percentileAgainstSorted(sorted, value) {
    const target = finiteNumber(value);
    if (!sorted.length || target === null) return null;
    let lower = 0;
    let upper = sorted.length;
    while (lower < upper) {
      const middle = Math.floor((lower + upper) / 2);
      if (sorted[middle] < target) lower = middle + 1;
      else upper = middle;
    }
    const firstEqual = lower;
    let afterEqual = lower;
    while (afterEqual < sorted.length && sorted[afterEqual] === target) afterEqual += 1;
    const equal = afterEqual - firstEqual;
    const midrank = firstEqual + equal / 2;
    return (midrank / sorted.length) * 100;
  }

  function empiricalPercentile(distribution, value) {
    const sorted = (distribution || []).filter(Number.isFinite).slice().sort((left, right) => left - right);
    return percentileAgainstSorted(sorted, value);
  }

  // Minimum daily-flow standard deviation for dollar series. A fund whose recent flows are a few
  // thousand dollars a day (or exactly zero) has a near-zero sigma, so a $30k creation would read as
  // a ±2σ "shock". Below $250k a day, flows are noise for these funds, so sigma is floored there.
  // Unit-less inputs (normalised % of AUM, tests) are left alone.
  const FLOW_SIGMA_FLOOR_USD = 250000;
  function dollarSigmaFloor(values, current) {
    let m = Math.abs(current || 0);
    for (const v of values) { const a = Math.abs(v); if (a > m) m = a; }
    return m >= 1000 ? FLOW_SIGMA_FLOOR_USD : 0;
  }

  function priorOnlyZScore(records, index, windowSize, bessel) {
    const size = Math.max(5, Math.trunc(windowSize || 30));
    const current = finiteNumber(records[index] && records[index].flow);
    if (current === null) return null;
    const start = Math.max(0, index - size);
    const prior = [];
    for (let offset = start; offset < index; offset += 1) {
      const value = finiteNumber(records[offset] && records[offset].flow);
      if (value !== null) prior.push(value);
    }
    if (prior.length < 5) return null;
    const n = prior.length;
    const mean = prior.reduce((sum, value) => sum + value, 0) / n;
    const denom = bessel === false ? n : (n - 1);
    const variance = prior.reduce((sum, value) => sum + ((value - mean) ** 2), 0) / denom;
    const standardDeviation = Math.max(Math.sqrt(variance), dollarSigmaFloor(prior, current));
    if (!Number.isFinite(standardDeviation) || standardDeviation <= 1e-9) return null;
    return (current - mean) / standardDeviation;
  }

  function _calcMedian(sorted) {
    const n = sorted.length;
    if (!n) return null;
    const mid = Math.floor(n / 2);
    return (n % 2 !== 0) ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
  }

  function studentTCDF(t, df) {
    const v = Math.max(1, Math.trunc(df || 1));
    const theta = Math.atan(t / Math.sqrt(v));
    const cos = Math.cos(theta);
    const sin = Math.sin(theta);
    const cos2 = cos * cos;
    if (v === 1) return 0.5 + theta / Math.PI;
    if (v % 2 === 1) {
      let term = 1;
      let sum = 1;
      const k = (v - 1) / 2;
      for (let j = 1; j < k; j++) {
        term *= ((2 * j) / (2 * j + 1)) * cos2;
        sum += term;
      }
      return 0.5 + (theta + sin * cos * sum) / Math.PI;
    }
    let term = 1;
    let sum = 1;
    const k = v / 2;
    for (let j = 1; j < k; j++) {
      term *= ((2 * j - 1) / (2 * j)) * cos2;
      sum += term;
    }
    return 0.5 + 0.5 * sin * sum;
  }

  function robustPriorZScore(records, index, windowSize, isNormalizedOverride) {
    const size = Math.max(5, Math.trunc(windowSize || 30));
    const current = finiteNumber(records[index] && records[index].flow);
    if (current === null) return null;
    const start = Math.max(0, index - size);
    const prior = [];
    for (let offset = start; offset < index; offset += 1) {
      const value = finiteNumber(records[offset] && records[offset].flow);
      if (value !== null) prior.push(value);
    }
    if (prior.length < 5) return null;

    const maxAbs = Math.max(...prior.map(Math.abs));
    const scaleProbe = maxAbs > 0 ? maxAbs : Math.abs(current);
    const isNormalized = typeof isNormalizedOverride === 'boolean' ? isNormalizedOverride : (scaleProbe < 0.20);
    const tau_dust = isNormalized ? 1e-4 : Math.max(1e-4, scaleProbe * 1e-4);
    const sigma_floor = isNormalized ? 5e-4 : Math.max(1e-4, scaleProbe * 5e-4, dollarSigmaFloor(prior, current));

    const active = prior.filter(x => Math.abs(x) > tau_dust);
    const pAct = active.length / prior.length;

    if (active.length === 0) {
      if (Math.abs(current) <= 1e-12) return 0;
      const rawZeroZ = current / sigma_floor;
      return Math.max(-5, Math.min(5, rawZeroZ));
    }

    const sortedActive = [...active].sort((a, b) => a - b);
    const medianActive = _calcMedian(sortedActive) || 0;
    const absDevs = active.map(v => Math.abs(v - medianActive)).sort((a, b) => a - b);
    const madActive = _calcMedian(absDevs) || 0;
    let scaleActive = 1.4826 * madActive;
    if (scaleActive <= 1e-12 && active.length > 1) {
      const meanAbsDev = absDevs.reduce((s, v) => s + v, 0) / absDevs.length;
      scaleActive = 1.2533 * meanAbsDev;
    }

    const mStar = pAct * medianActive;
    const term1 = pAct * (scaleActive ** 2);
    const term2 = pAct * (1 - pAct) * (medianActive ** 2);
    const hurdleVariance = term1 + term2 + (sigma_floor ** 2);
    const sigmaHurdle = Math.sqrt(hurdleVariance);

    if (!Number.isFinite(sigmaHurdle) || sigmaHurdle <= 1e-9) return null;
    return (current - mStar) / sigmaHurdle;
  }

  function volumeAdjustedZScore(records, index, volumes, windowSize, prices) {
    const size = Math.max(5, Math.trunc(windowSize || 30));
    const currentFlow = finiteNumber(records[index] && records[index].flow);
    if (currentFlow === null || index < 5) return null;
    const getIntensity = (i) => {
      const f = finiteNumber(records[i] && records[i].flow);
      const priceFromArg = prices ? finiteNumber(prices[i]) : null;
      const nav = finiteNumber(records[i] && records[i].nav);
      const p = priceFromArg !== null ? priceFromArg : finiteNumber(records[i] && (records[i].close ?? records[i].c ?? nav));
      if (f === null || p === null || p <= 0) return null;
      const vol = volumes ? finiteNumber(volumes[i]) : null;
      if (vol === null || vol <= 0) return null;
      const dVol = vol * p;
      if (!Number.isFinite(dVol) || dVol <= 0) return null;
      return f / dVol;
    };
    const curInt = getIntensity(index);
    if (curInt === null) return null;
    const start = Math.max(0, index - size);
    const prior = [];
    for (let offset = start; offset < index; offset += 1) {
      const val = getIntensity(offset);
      if (val !== null) prior.push(val);
    }
    if (prior.length < 5) return null;
    const n = prior.length;
    const mean = prior.reduce((sum, value) => sum + value, 0) / n;
    const variance = prior.reduce((sum, value) => sum + ((value - mean) ** 2), 0) / (n - 1);
    // flow as a share of dollar volume: below 0.5% of turnover the variation is noise
    const sd = Math.max(Math.sqrt(variance), 0.005);
    return (Number.isFinite(sd) && sd > 1e-12) ? (curInt - mean) / sd : null;
  }

  function momentum5DZScore(records, index, rollingFive, windowSize) {
    const cur5 = finiteNumber(rollingFive && rollingFive[index]);
    if (cur5 === null || index < 10) return null;

    const size = Math.max(10, Math.trunc(windowSize || 30));
    const maxBlocks = Math.max(2, Math.floor(size / 5));

    // Disjoint 5-day blocks:
    const blocks = [];
    for (let m = 1; m <= maxBlocks; m++) {
      const blockIdx = index - 5 * m;
      if (blockIdx >= 4) {
        const val = finiteNumber(rollingFive[blockIdx]);
        if (val !== null) blocks.push(val);
      }
    }

    if (blocks.length < 2) return null;
    const K = blocks.length;
    const mean = blocks.reduce((a, b) => a + b, 0) / K;
    const variance = blocks.reduce((sum, b) => sum + ((b - mean) ** 2), 0) / (K - 1);
    const sB = Math.max(Math.sqrt(variance), dollarSigmaFloor(blocks, cur5) * Math.sqrt(5));
    if (!Number.isFinite(sB) || sB <= 1e-9) return null;

    const se = sB * Math.sqrt(1 + 1 / K);
    const tStat = (cur5 - mean) / se;
    const df = K - 1;

    const tProb = (df === 5 && typeof QuantCore !== 'undefined' && QuantCore && typeof QuantCore.studentT5CDF === 'function')
      ? QuantCore.studentT5CDF(tStat)
      : studentTCDF(tStat, df);

    const normQuantile = (typeof QuantCore !== 'undefined' && QuantCore && typeof QuantCore.normalQuantile === 'function')
      ? QuantCore.normalQuantile
      : (p) => {
          if (p <= 0.0) return -8.0;
          if (p >= 1.0) return 8.0;
          const q = p < 0.5 ? p : 1.0 - p;
          const t = Math.sqrt(-2.0 * Math.log(q));
          const x = t - (2.515517 + 0.802853 * t + 0.010328 * t * t) / (1.0 + 1.432788 * t + 0.189269 * t * t + 0.001308 * t * t * t);
          return p < 0.5 ? -x : x;
        };

    const pVal = Math.max(1e-12, Math.min(1 - 1e-12, tProb));
    const zEq = normQuantile(pVal);
    return Number.isFinite(zEq) ? zEq : (cur5 - mean) / se;
  }

  function neweyWest5DZScore(records, index, rollingFive, windowSize) {
    const cur5 = finiteNumber(rollingFive && rollingFive[index]);
    if (cur5 === null || index < 10) return null;
    const size = Math.max(10, Math.trunc(windowSize || 30));
    const start = Math.max(0, index - size - 4);
    const end = index - 5;
    const raw = [];
    let validSum = 0;
    let validN = 0;
    for (let i = start; i <= end; i++) {
      const f = finiteNumber(records[i] && records[i].flow);
      raw.push(f);
      if (f !== null) {
        validSum += f;
        validN += 1;
      }
    }
    if (validN < 10) return null;
    const meanF = validSum / validN;
    const L = raw.length;

    const gammas = [0, 0, 0, 0, 0];
    for (let h = 0; h <= 4; h++) {
      let sum = 0;
      for (let j = h; j < L; j++) {
        if (raw[j] !== null && raw[j - h] !== null) {
          sum += (raw[j] - meanF) * (raw[j - h] - meanF);
        }
      }
      gammas[h] = sum / validN;
    }

    const varS5 = 5 * gammas[0] + 8 * gammas[1] + 6 * gammas[2] + 4 * gammas[3] + 2 * gammas[4];
    const usdFloor = dollarSigmaFloor(raw.filter(v => v !== null), cur5 / 5);
    const floorVar = Math.max(1e-6, 2.5 * Math.max(0, gammas[0]), 5 * usdFloor * usdFloor);
    const se = Math.sqrt(Math.max(varS5, floorVar));
    if (!Number.isFinite(se) || se <= 1e-9) return null;
    return (cur5 - 5 * meanF) / se;
  }

  function causalPercentile10(rollingTen, index, minHistory = 1) {
    const cur = rollingTen && rollingTen[index];
    if (cur === null || cur === undefined || !Number.isFinite(cur)) return null;
    let less = 0;
    let equal = 0;
    let validCount = 0;
    for (let j = 0; j <= index; j++) {
      const val = rollingTen[j];
      if (val !== null && val !== undefined && Number.isFinite(val)) {
        validCount++;
        if (val < cur) less++;
        else if (val === cur) equal++;
      }
    }
    if (validCount < minHistory) return null;
    return ((less + 0.5 * equal) / validCount) * 100;
  }

  function flowMetricRows(records, volumeMap, priceMap) {
    const source = Array.isArray(records) ? records : [];
    const rollingTwenty = source.map((record, index) => completeRollingMean(source, index, 20));
    const rollingFive = completeRollingSums(source, 5);
    const rollingTen = completeRollingSums(source, 10);
    const rollingTwentySum = completeRollingSums(source, 20);
    const rollingSixtySum = completeRollingSums(source, 60);

    const volumes = source.map(record => {
      const v = (volumeMap && volumeMap[record.date]) ?? finiteNumber(record.volume);
      if (v !== null && v !== undefined && v > 0) return v;
      return null;
    });

    const rollingVolTwenty = volumes.map((_, index) => {
      const slice = volumes.slice(Math.max(0, index - 19), index + 1).filter(v => v !== null);
      return slice.length ? slice.reduce((a, b) => a + b, 0) / slice.length : null;
    });

    const prices = source.map(record => {
      return (priceMap && priceMap[record.date]) ?? finiteNumber(record.close) ?? finiteNumber(record.c) ?? finiteNumber(record.nav);
    });

    return source.map((record, index) => {
      const vol = volumes[index];
      const p = prices[index];
      const dollarVol = (vol !== null && vol > 0 && p !== null && p > 0) ? vol * p : null;
      const f = finiteNumber(record.flow);

      let flowShareOfTurnover = null;
      if (f !== null && dollarVol !== null && dollarVol > 0) {
        const prevVol = index > 0 ? volumes[index - 1] : null;
        const prevP = index > 0 ? prices[index - 1] : null;
        const prevD = (prevVol && prevP && prevP > 0) ? prevVol * prevP : dollarVol;
        const maxD = Math.max(prevD || 0, dollarVol);
        if (maxD > 0) {
          flowShareOfTurnover = (f / maxD) * 100;
        }
      }

      const conviction = (f !== null && dollarVol && dollarVol > 0) ? (Math.abs(f) / dollarVol) * 100 : null;

      return {
        date: record.date,
        flow: f,
        nav: finiteNumber(record.nav),
        close: p,
        performance: finiteNumber(record.performance),
        volume: vol,
        dollarVolume: dollarVol,
        convictionRatio: conviction,
        flowShareOfTurnover,
        rollingMean20: rollingTwenty[index],
        rollingVolume20: rollingVolTwenty[index],
        rollingSum5: rollingFive[index],
        rollingSum10: rollingTen[index],
        rollingSum20: rollingTwentySum[index],
        rollingSum60: rollingSixtySum[index],
        percentile10: causalPercentile10(rollingTen, index, 1),
        priorOnlyZScore: priorOnlyZScore(source, index, 30),
        robustZScore: robustPriorZScore(source, index, 30),
        volumeZScore: volumeAdjustedZScore(source, index, volumes, 30, prices),
        momentumZScore5D: momentum5DZScore(source, index, rollingFive, 30),
        neweyWestZScore5D: neweyWest5DZScore(source, index, rollingFive, 30),
        selectedCumulative: null
      };
    });
  }

  function selectWindowMetrics(rows, startIndex, endIndex) {
    if (!rows.length) return { selected: [], latest: null, numericSelected: 0 };
    const safeStart = Math.max(0, Math.min(Math.trunc(startIndex || 0), rows.length - 1));
    const safeEnd = Math.max(safeStart, Math.min(Math.trunc(endIndex === undefined ? rows.length - 1 : endIndex), rows.length - 1));
    let cumulative = null;
    const selected = rows.slice(safeStart, safeEnd + 1).map(row => {
      const value = finiteNumber(row.flow);
      if (value !== null) cumulative = (cumulative === null ? 0 : cumulative) + value;
      return { ...row, selectedCumulative: cumulative };
    });
    return {
      selected,
      latest: selected.length ? selected[selected.length - 1] : null,
      numericSelected: selected.filter(row => row.flow !== null).length
    };
  }

  function buildWindowMetrics(records, startIndex, endIndex) {
    return selectWindowMetrics(flowMetricRows(records), startIndex, endIndex);
  }

  function mapSignature(mapObj) {
    if (!mapObj || typeof mapObj !== 'object') return '0';
    const keys = Object.keys(mapObj);
    const n = keys.length;
    if (!n) return '0';
    const lastK = keys[n - 1];
    return `${n}:${keys[0]}:${lastK}:${mapObj[lastK]}`;
  }

  function cachedFlowMetricRows(revision, records, volumeMap, priceMap) {
    const key = `${String(revision || `${records.length}:unknown`)}:${mapSignature(volumeMap)}:${mapSignature(priceMap)}`;
    const cached = FLOW_METRIC_CACHE.get(key);
    if (cached) return cached;
    const rows = flowMetricRows(records, volumeMap, priceMap);
    FLOW_METRIC_CACHE.set(key, rows);
    if (FLOW_METRIC_CACHE.size > 8) FLOW_METRIC_CACHE.delete(FLOW_METRIC_CACHE.keys().next().value);
    return rows;
  }

  function expectedRevision(manifestEntry, catalogVersion) {
    if (!manifestEntry) return `pending:${catalogVersion || 'unknown'}`;
    return String(
      manifestEntry.revision
      || manifestEntry.content_sha256
      || [
        catalogVersion || 'unknown',
        manifestEntry.source_asof || manifestEntry.asof || manifestEntry.updated || 'unknown',
        manifestEntry.retrieved_at || manifestEntry.updated || 'unknown',
        manifestEntry.records ?? 'unknown'
      ].join(':')
    );
  }

  function payloadRevision(payload, item) {
    return String(
      payload.revision
      || [
        payload.ticker || item?.ticker || 'unknown',
        payload.catalog_version || item?.catalog_version || 'unknown',
        payload.schema_version || 1,
        payload.source_asof || payload.updated || payload.retrieved_at || 'unknown',
        payload.retrieved_at || payload.updated || 'unknown',
        Array.isArray(payload.data) ? payload.data.length : 0
      ].join(':')
    );
  }

  function normalizeFlowPayload(payload, item, manifestEntry) {
    if (!payload || typeof payload !== 'object') throw new Error('The flow payload is not a JSON object.');
    const expectedTicker = String(item?.ticker || '').toUpperCase();
    const payloadTicker = String(payload.ticker || '').toUpperCase();
    if (expectedTicker && payloadTicker && payloadTicker !== expectedTicker) throw new Error('Ticker does not match the curated catalog.');
    const source = payload.source || manifestEntry?.source || item?.source || 'Local dataset';
    const sourceProvider = payload.source_provider || manifestEntry?.source_provider || item?.source_provider || '';
    const flowCurrency = payload.flow_currency || manifestEntry?.flow_currency || item?.flow_currency || 'USD';
    const navCurrency = payload.nav_currency || manifestEntry?.nav_currency || item?.nav_currency || 'USD';
    const acceptedSources = new Set(['Local dataset', 'local dataset', 'Trackinsight', 'Historical dataset', 'Historical flow dataset', LOCAL_SOURCE_LABEL]);
    if (!acceptedSources.has(source) && sourceProvider !== 'Trackinsight' && sourceProvider !== 'Historical' && sourceProvider !== '') throw new Error('Unexpected local flow source.');
    if (flowCurrency !== 'USD' || navCurrency !== 'USD') throw new Error('Flow and NAV currency must be USD.');
    if (!Array.isArray(payload.data)) throw new Error('Flow history data must be an array.');
    if (payload.count !== undefined && integerValue(payload.count) !== payload.data.length) throw new Error('Flow history count does not match its data.');
    const seenDates = new Set();
    const records = payload.data.map((record, index) => {
      if (!record || typeof record !== 'object') throw new Error(`Flow history row ${index + 1} is invalid.`);
      const day = String(record.date || '').slice(0, 10);
      const parsed = new Date(`${day}T00:00:00Z`);
      if (!/^\d{4}-\d{2}-\d{2}$/.test(day) || Number.isNaN(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== day) {
        throw new Error(`Flow history row ${index + 1} has an invalid date.`);
      }
      if (seenDates.has(day)) throw new Error(`Flow history has a duplicate date for ${day}.`);
      seenDates.add(day);
      const nav = finiteNumber(record.nav);
      if (nav !== null && nav <= 0) throw new Error(`Flow history has a non-positive NAV on ${day}.`);
      return {
        date: day,
        flow: finiteNumber(record.usd_flow),
        nav,
        performance: finiteNumber(record.perf_pct),
        sourceCumulative: finiteNumber(record.cumulative_flow)
      };
    }).sort((left, right) => left.date.localeCompare(right.date));
    const schemaVersion = integerValue(payload.schema_version) || 1;
    const sourceAsOf = String(payload.source_asof || payload.asof || payload.updated || (records.length ? records[records.length - 1].date : '') || '');
    const sourceDay = sourceAsOf.slice(0, 10);
    if (schemaVersion >= 2 && records.length && sourceDay < records[records.length - 1].date) {
      throw new Error('Source date does not match the latest flow observation.');
    }
    const declaredStatus = String(payload.data_status || payload.data_quality?.status || '').toLowerCase();
    let state = schemaVersion >= 2
      ? (declaredStatus === 'stale' || declaredStatus === 'degraded' ? 'stale' : 'available')
      : 'legacy';
    const age = daysSince(sourceAsOf);
    if (sourceAsOf && age === null) throw new Error('Source date is invalid.');
    if (age !== null && age < 0) throw new Error('Source date is in the future.');
    const isLocalArchive = payload.source_mode === 'historical_local'
      || manifestEntry?.source_mode === 'historical_local'
      || payload.source?.network_fetch === false;
    if (schemaVersion >= 2 && state === 'available' && !isLocalArchive && age !== null && age > 7) state = 'stale';
    if (!records.length) state = 'empty';
    return Object.freeze({
      schemaVersion,
      revision: payloadRevision(payload, item),
      ticker: item?.ticker || payload.ticker || '',
      fundName: item?.fund_name || payload.fund_name || item?.ticker || payload.ticker || 'Catalog instrument',
      underlyingTicker: item?.underlying_ticker || payload.underlying_ticker || '',
      underlyingName: item?.underlying || item?.underlying_name || payload.underlying || payload.underlying_name || '',
      category: item?.category || payload.category || '',
      subgroup: item?.subgroup || payload.subgroup || '',
      issuer: item?.issuer || payload.issuer || '',
      leverageTarget: finiteNumber(item?.leverage_value ?? item?.leverage_target ?? payload.leverage_value ?? payload.leverage_target),
      direction: item?.direction || payload.direction || '',
      resetCadence: item?.reset_cadence || payload.reset_cadence || payload.reset_frequency || '',
      riskTier: item?.risk_tier || payload.risk_tier || '',
      alternatives: Array.isArray(item?.alternatives) ? item.alternatives.slice() : [],
      source,
      sourceLabel: LOCAL_SOURCE_LABEL,
      sourceProvider: sourceProvider || 'Historical',
      sourceMode: payload.source_mode || manifestEntry?.source_mode || 'historical_local',
      qualityStatus: declaredStatus || 'available',
      dataQuality: payload.data_quality || manifestEntry?.data_quality || null,
      flowCurrency,
      navCurrency,
      sourceAsOf,
      retrievedAt: payload.retrieved_at || manifestEntry?.retrieved_at || null,
      updated: payload.updated || manifestEntry?.updated || null,
      state,
      ageDays: age,
      records: Object.freeze(records.map(record => Object.freeze(record))),
      count: records.length
    });
  }

  function cacheKey(ticker, revision) {
    return `${String(ticker || '').toUpperCase()}@${String(revision || 'unknown')}`;
  }

  function statusFromManifest(manifest, manifestEntry) {
    if (!manifestEntry) return 'pending';
    if (Number(manifest?.schema_version || 1) < 2) return Number(manifestEntry.records || 0) > 0 ? 'legacy' : 'pending';
    const availability = String(manifestEntry.availability || manifestEntry.status || '').toLowerCase();
    const qualityValue = typeof manifestEntry.data_quality === 'object'
      ? manifestEntry.data_quality?.status
      : manifestEntry.data_quality;
    const quality = String(manifestEntry.data_status || qualityValue || '').toLowerCase();
    if (availability === 'missing') return 'pending';
    if (availability === 'unavailable') return 'unavailable';
    if (quality === 'pending' || quality === 'missing') return 'pending';
    if (quality === 'stale' || quality === 'degraded' || manifestEntry.fresh === false) return 'stale';
    if (availability === 'available') return 'available';
    return 'pending';
  }

  function statusLabel(state) {
    const labels = {
      available: 'Available',
      legacy: 'Legacy history',
      stale: 'Stale',
      pending: 'Pending',
      unavailable: 'Unavailable',
      empty: 'No observations',
      error: 'Load error',
      loading: 'Loading'
    };
    return labels[state] || 'Unavailable';
  }

  function finiteScale(scale, value) {
    const number = finiteNumber(value);
    return number === null ? null : scale(number);
  }

  function linePath(points) {
    let path = '';
    let drawing = false;
    for (const point of points) {
      const x = finiteNumber(point.x);
      const y = finiteNumber(point.y);
      if (x === null || y === null) {
        drawing = false;
        continue;
      }
      path += `${drawing ? ' L' : ' M'} ${x.toFixed(1)} ${y.toFixed(1)}`;
      drawing = true;
    }
    return path.trim();
  }

  function areaPath(points, baselineY) {
    const valid = [];
    const segments = [];
    let current = [];
    for (const point of points) {
      const x = finiteNumber(point.x);
      const y = finiteNumber(point.y);
      if (x === null || y === null) {
        if (current.length > 1) segments.push(current);
        current = [];
        continue;
      }
      current.push({ x, y });
      valid.push({ x, y });
    }
    if (current.length > 1) segments.push(current);
    if (!segments.length) return '';
    return segments.map(seg => {
      const first = seg[0];
      const last = seg[seg.length - 1];
      const top = seg.map((pt, idx) => `${idx === 0 ? 'M' : 'L'} ${pt.x.toFixed(1)} ${pt.y.toFixed(1)}`).join(' ');
      return `${top} L ${last.x.toFixed(1)} ${baselineY.toFixed(1)} L ${first.x.toFixed(1)} ${baselineY.toFixed(1)} Z`;
    }).join(' ');
  }

  function miniFlowSparklineSvg(values, width, height) {
    const w = width || 88;
    const h = height || 22;
    const series = Array.isArray(values) ? values.map(finiteNumber).filter(v => v !== null) : [];
    if (!series.length) return `<svg viewBox="0 0 ${w} ${h}" width="${w}" height="${h}" style="max-width:100%;height:auto" aria-hidden="true"></svg>`;
    const maxAbs = Math.max(0.01, ...series.map(v => Math.abs(v)));
    const midY = h / 2;
    const slot = w / series.length;
    const barW = Math.max(1.8, Math.min(4.2, slot * 0.76));
    let rects = `<line x1="0" y1="${midY.toFixed(1)}" x2="${w}" y2="${midY.toFixed(1)}" stroke="rgba(255,255,255,0.18)" stroke-width="1"/>`;
    series.forEach((val, idx) => {
      const x = idx * slot + (slot - barW) / 2;
      const barH = Math.max(1.2, (Math.abs(val) / maxAbs) * (midY - 2));
      const y = val >= 0 ? midY - barH : midY;
      const fill = val > 0 ? COLORS.positive : val < 0 ? COLORS.negative : COLORS.neutral;
      rects += `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${barW.toFixed(1)}" height="${barH.toFixed(1)}" rx="0.5" fill="${fill}" opacity="0.92"/>`;
    });
    const dollarMax = maxAbs < 1e5 ? maxAbs * 1e6 : maxAbs;
    const peakStr = dollarMax >= 1e9 ? `$${(dollarMax / 1e9).toFixed(2)}B` : dollarMax >= 1e6 ? `$${(dollarMax / 1e6).toFixed(1)}M` : dollarMax >= 1e3 ? `$${(dollarMax / 1e3).toFixed(0)}K` : `$${dollarMax.toFixed(0)}`;
    return `<svg viewBox="0 0 ${w} ${h}" width="${w}" height="${h}" role="img" aria-label="20D net flow pulse" style="display:block;margin:0 auto;max-width:100%;height:auto"><title>20D daily flow pulse (peak ±${peakStr})</title>${rects}</svg>`;
  }

  function axisNumber(value) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    const absolute = Math.abs(number);
    if (absolute >= 1e9) return `${number < 0 ? '−' : ''}$${(absolute / 1e9).toFixed(1)}B`;
    if (absolute >= 1e6) return `${number < 0 ? '−' : ''}$${(absolute / 1e6).toFixed(0)}M`;
    if (absolute >= 1e3) return `${number < 0 ? '−' : ''}$${(absolute / 1e3).toFixed(0)}K`;
    return `${number < 0 ? '−' : ''}$${absolute.toFixed(0)}`;
  }

  function formatShareVolume(value) {
    const number = finiteNumber(value);
    if (number === null) return '—';
    const absolute = Math.abs(number);
    if (absolute >= 1e9) return `${(absolute / 1e9).toFixed(1)}B shs`;
    if (absolute >= 1e6) return `${(absolute / 1e6).toFixed(1)}M shs`;
    if (absolute >= 1e3) return `${(absolute / 1e3).toFixed(0)}k shs`;
    return `${absolute.toLocaleString('en-US')} shs`;
  }

  function cleanCategoryName(value) {
    if (!value) return '';
    return String(value)
      .replace(/^\d+\.\s*/, '')
      .replace(/\s*\([^)]*Pruned[^)]*\)/gi, '')
      .trim();
  }

  function dateTickIndices(count, width) {
    if (count <= 1) return [0];
    const desired = width < 400 ? 2 : width < 500 ? 3 : width < 850 ? 4 : 6;
    return Array.from(new Set(Array.from({ length: desired }, (_, index) => Math.round((count - 1) * index / (desired - 1)))));
  }

  function axisDate(value, spanDays) {
    if (!value) return '—';
    const s = String(value);
    const parts = s.split('-');
    if (parts.length < 3) return s.slice(0, 7);
    const [year, month, day] = parts;
    const mNum = parseInt(month, 10);
    const dNum = parseInt(day, 10);
    const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const mStr = MONTHS[mNum - 1] || month;

    if (spanDays !== undefined && spanDays !== null) {
      if (spanDays <= 120) {
        return `${mStr} ${dNum}`;
      }
      if (spanDays <= 450) {
        return `${mStr} '${year.slice(2)}`;
      }
      return `${year}-${month}`;
    }

    return `${year}-${month}`;
  }

  function emptyChart(width, height, message) {
    return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${escapeHtml(message)}"><title>${escapeHtml(message)}</title><rect width="${width}" height="${height}" fill="#050505"/><text x="${width / 2}" y="${height / 2}" text-anchor="middle" fill="${COLORS.muted}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="12">${escapeHtml(message)}</text></svg>`;
  }

  function chartFrame(options) {
    const width = options.width;
    const height = options.height;
    const padding = options.padding;
    const chartWidth = width - padding.left - padding.right;
    const chartHeight = height - padding.top - padding.bottom;
    const xScale = index => padding.left + (options.records.length < 2 ? chartWidth / 2 : index * chartWidth / (options.records.length - 1));

    const recs = options.records || [];
    let spanDays = 365;
    if (recs.length > 1 && recs[0]?.date && recs[recs.length - 1]?.date) {
      const d1 = new Date(recs[0].date);
      const d2 = new Date(recs[recs.length - 1].date);
      spanDays = Math.max(1, Math.round((d2 - d1) / 86400000));
    }

    const indices = dateTickIndices(recs.length, width);
    const usedLabels = new Set();
    const dateTicks = indices.map(index => {
      const x = xScale(index);
      let label = axisDate(recs[index]?.date, spanDays);
      if (usedLabels.has(label)) {
        const d = String(recs[index]?.date || '').split('-');
        if (d.length >= 3) {
          const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
          label = `${MONTHS[parseInt(d[1], 10) - 1] || d[1]} ${parseInt(d[2], 10)}`;
        }
      }
      usedLabels.add(label);
      return `<text x="${x.toFixed(1)}" y="${height - 8}" text-anchor="${index === 0 ? 'start' : index === recs.length - 1 ? 'end' : 'middle'}" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(label)}</text>`;
    }).join('');
    return { width, height, padding, chartWidth, chartHeight, xScale, dateTicks };
  }

  function chartHoverOverlay(frame, rows, hoverIndex, targetY, yLabel, tooltipItems) {
    if (hoverIndex === null || hoverIndex === undefined || hoverIndex < 0 || hoverIndex >= rows.length) return '';
    const row = rows[hoverIndex];
    if (!row) return '';
    const x = frame.xScale(hoverIndex);
    const numY = finiteNumber(targetY);
    if (numY === null) return '';
    return `<g class="flow-hover-guide" pointer-events="none"><circle cx="${x.toFixed(1)}" cy="${numY.toFixed(1)}" r="5" fill="#22d3ee" stroke="#ffffff" stroke-width="2"/></g>`;
  }

  function flowResearchApp() {
    return {
      flowCatalog: null,
      flowManifest: null,
      flowInitialLoading: true,
      flowCatalogError: '',
      flowManifestError: '',
      flowTicker: '',
      flowData: null,
      flowDataState: 'loading',
      flowDataError: '',
      flowResolvedStates: {},
      flowSearchQuery: '',
      flowSearchOpen: false,
      flowSearchActiveIndex: -1,
      flowTierFilter: 'all',
      flowCategoryFilter: 'all',
      flowStatusFilter: 'all',
      flowActiveCategoryTab: 'featured',
      flowUniverseDrawerOpen: false,
      flowHoverIndex: null,
      flowHoverChart: null,
      flowViewMode: 'scanner',
      vsActiveStudy: 'vol',
      vsRange: '1y',
      vsUnit: 'shares',
      vsAvailableYears: [],
      vsStudiesList: [
        { key: 'vol', label: 'Daily Volume', desc: 'Daily trading volume with causal Prior SMA-20, DoW-63 RVOL, and Amihud illiquidity' },
        { key: 'osc', label: 'Volume Oscillator', desc: '5D vs causal Prior SMA-20 volume pace spread (%)' },
        { key: 'net', label: 'Net Volume', desc: 'Bulk Volume Classification (BVC) signed flow with 21D cumulative rolling sum & 63D OLS divergence' },
        { key: 'cmf', label: 'Chaikin Money Flow', desc: 'True-Range CLV Chaikin Money Flow (21D) with 252D expanding Z-score & 63D OLS divergence' },
        { key: 'obv', label: 'On-Balance Volume', desc: 'BVC-weighted cumulative volume flow re-based to 0 with 63D OLS divergence' },
        { key: 'pvt', label: 'Price-Volume Trend', desc: 'Yang-Zhang volatility-normalized cumulative PVT re-based to 0 with 63D OLS divergence' },
        { key: 'heatmap', label: 'Volume Heatmap', desc: 'MicroCVI Volume Climax & Drought 18-Column Calendar Grid' }
      ],
      flowSwitcherSort: 'aum',
      flowBattleMode: 'paired',
      flowShowMarketPulse: true,
      flowShowOutliers: true,
      flowScannerSort: 'abs_z',
      flowScannerAsc: false,
      flowScannerRegime: 'all',
      flowScannerDirection: 'all',
      flowScatterFilter: 'all',
      flowScatterHoverTicker: null,
      flowScatterActiveTicker: null,
      flowScatterMode: 'nominal',
      // Fund Flows scanner columns. `note` is what 10 years of pooled history
      // shows for the setup (docs/SIGNALS_STUDY.md, "Fund flows"); `setup`
      // keys the fund's own record in behavior_profiles.all.
      flowScannerColumns: [
        { list: 'dipAccum', setup: 'dip', title: 'Inflows after a drop', color: '251,146,60',
          rule: 'Price down hard over 20 days, money flowing in' },
        { list: 'exhaustionLow', setup: 'washout', title: 'Outflows after a drop', color: '52,211,153',
          rule: 'Price down hard over 20 days, money flowing out' },
        { list: 'climaxInflowTop', setup: 'climax', title: 'Inflows after a rally', color: '34,211,238',
          rule: 'Price up strongly over 20 days, money flowing in' },
        { list: 'distributionTop', setup: 'dist', title: 'Outflows after a rally', color: '251,113,133',
          rule: 'Price up strongly over 20 days, money flowing out' },
      ],
      flowShowCatalogDrawer: false,
      flowVolumeCache: null,
      flowLiveQuotesPayload: null,
      flowLiveQuotes: {},
      flowLiveQuotesUpdatedAt: '',
      flowLiveQuotesSession: '',
      flowLiveQuotesSource: '',
      flowLiveQuotesLoading: false,
      _liveQuotesInterval: null,
      _liveQuotesAbort: null,
      flowWorkbenchPriceEnabled: true,
      flowWorkbenchCumEnabled: true,
      flowWorkbenchDailyEnabled: true,
      flowWorkbenchVolumeEnabled: true,
      flowWorkbenchZScoreEnabled: true,
      flowWorkbenchVelocityEnabled: true,
      flowWorkbenchShocksEnabled: false,
      flowScaleMode: 'usd',
      flowZModel: 'standard',
      flowPeerFilter: 'all',
      flowMeasureActive: false,
      flowMeasureDragging: false,
      flowMeasureStartIdx: null,
      flowMeasureCurrentIdx: null,
      flowMeasureResult: null,
      flowTableOpen: false,

      flowCycleZModel() {
        const models = ['standard', 'robust', 'volume', 'momentum', 'newey_west'];
        const curIdx = models.indexOf(this.flowZModel);
        this.flowZModel = models[(curIdx + 1) % models.length];
        this.flowWorkbenchZScoreEnabled = true;
        this._flowWorkbenchBaseKey = '';
      },

      get flowZModelLabel() {
        switch (this.flowZModel) {
          case 'robust': return 'Hurdle Robust';
          case 'volume': return 'Vol-Adj';
          case 'momentum': return '5D Block';
          case 'newey_west': return 'NW MA(4)';
          default: return '30D Std';
        }
      },

      get flowZModelTooltip() {
        switch (this.flowZModel) {
          case 'robust':
            return 'Active Model: Hurdle Robust. Outlier-resistant zero-inflated MAD score that prevents giant single-day prints from suppressing subsequent flow shocks. Click to cycle.';
          case 'volume':
            return 'Active Model: Turnover-Normalized Volume Z-Score. Measures daily net flow as a fraction of trading dollar volume to reveal market order imbalance urgency. Click to cycle.';
          case 'momentum':
            return 'Active Model: 5-Day Block Cumulative Flow Momentum Z-Score. Identifies persistent multi-day capital accumulation campaigns. Click to cycle.';
          case 'newey_west':
            return 'Active Model: Newey-West HAC MA(4) Z-Score. Autocorrelation-consistent standardized flow residuals. Click to cycle.';
          default:
            return 'Active Model: 30D Gaussian Prior-Only Z-Score. Evaluates daily net flow against preceding 30 sessions (excluding current day). Click to cycle.';
        }
      },

      flowActiveZScore(row) {
        if (!row) return null;
        if (this.flowZModel === 'robust') return finiteNumber(row.robustZScore);
        if (this.flowZModel === 'volume') return finiteNumber(row.volumeZScore);
        if (this.flowZModel === 'momentum') return finiteNumber(row.momentumZScore5D);
        if (this.flowZModel === 'newey_west') return finiteNumber(row.neweyWestZScore5D ?? row.nwZScore ?? row.robustZScore);
        return finiteNumber(row.priorOnlyZScore);
      },
      _flowWorkbenchBaseKey: '',
      _flowWorkbenchBaseSvg: '',
      _flowWorkbenchScales: null,
      _flowUrlTimer: null,
      _rangeRaf: null,
      _pendingStartIndex: undefined,
      _pendingEndIndex: undefined,
      flowChartTab: 'workbench',
      flowChartMessage: '',
      flowChartTooltip: { visible: false, index: 0 },
      flowStartIndex: 0,
      flowEndIndex: 0,
      flowActiveThumb: 'end',
      flowHoverThumb: null,
      flowRangePreset: '1y',
      flowPriceEnabled: true,
      flowViewportWidth: typeof window === 'undefined' ? 1000 : window.innerWidth,
      flowChartHostWidth: 0,
      flowAbortController: null,
      flowBootstrapControllers: [],
      flowRequestId: 0,
      flowDestroyed: false,
      flowHistoryHandler: null,
      _vsYearsHandler: null,
      _vsRangeHandler: null,
      _tpTickerHandler: null,
      _flowEntryMap: {},
      _flowMetricCacheKey: '',
      _flowMetricCache: null,

      get flowRangePresets() {
        const total = this.flowData?.records?.length || 0;
        if (total < 2) return RANGE_PRESETS;
        const filtered = RANGE_PRESETS.filter(p => {
          if (p.key === 'max') return true;
          return p.count && p.count < total * 0.90;
        });
        return filtered.length ? filtered : RANGE_PRESETS.filter(p => p.key === 'max');
      },

      get flowDisplayCategory() {
        return cleanCategoryName(this.flowSelectedInstrument?.category);
      },

      get flowChartTabs() {
        return CHART_TABS;
      },

      get flowPrimaryInstruments() {
        return Array.isArray(this.flowCatalog?.instruments) ? this.flowCatalog.instruments : [];
      },

      get flowSwitcherInstruments() {
        const list = Array.isArray(this.flowCatalog?.instruments) ? [...this.flowCatalog.instruments] : [];
        if (this.flowSwitcherSort === 'alpha') {
          return list.sort((a, b) => String(a.ticker || '').localeCompare(String(b.ticker || '')));
        }
        if (this.flowSwitcherSort === 'zscore') {
          return list.sort((a, b) => {
            const za = Math.abs(effectiveZScore(a));
            const zb = Math.abs(effectiveZScore(b));
            if (zb !== za) return zb - za;
            return (finiteNumber(b.aum_m) || 0) - (finiteNumber(a.aum_m) || 0);
          });
        }
        return list.sort((a, b) => {
          const aa = finiteNumber(a.aum_m) || 0;
          const ab = finiteNumber(b.aum_m) || 0;
          if (ab !== aa) return ab - aa;
          return String(a.ticker || '').localeCompare(String(b.ticker || ''));
        });
      },

      _syncSwitcherSelects() {
        const tk = this.flowTicker;
        const apply = () => {
          if (typeof document === 'undefined' || !tk) return;
          for (const id of ['vs-ticker-select', 'macd-ticker-select', 'tp-ticker-select']) {
            const sel = document.getElementById(id);
            if (sel && sel.value !== tk) {
              sel.value = tk;
            }
          }
        };
        if (typeof this.$nextTick === 'function') {
          this.$nextTick(apply);
        } else {
          apply();
        }
      },

      setFlowSwitcherSort(mode) {
        const valid = ['aum', 'alpha', 'zscore'].includes(mode) ? mode : 'aum';
        this.flowSwitcherSort = valid;
        if (typeof TroughPeak !== 'undefined' && typeof TroughPeak.refreshPicker === 'function') {
          TroughPeak.refreshPicker(valid);
        }
        this._syncSwitcherSelects();
      },

      formatSwitcherOption(item) {
        if (!item) return '';
        const aumM = finiteNumber(item.aum_m);
        let aumTag = '';
        if (aumM !== null && aumM > 0) {
          aumTag = aumM >= 1000 ? ` · $${(aumM / 1000).toFixed(1)}B` : ` · $${Math.round(aumM)}M`;
        }
        return `${item.ticker} (${item.leverage || '1x'}${aumTag}) — ${item.fund_name || item.ticker}`;
      },

      get flowFeaturedInstruments() {
        return this.flowPrimaryInstruments.filter(item => item.featured);
      },

      get flowAllEntries() {
        return this.flowPrimaryInstruments.map(item => ({ ...item, tier: 'primary' }));
      },

      get flowSelectedInstrument() {
        return this._flowEntryMap[this.flowTicker] || null;
      },

      get flowCategories() {
        const values = new Set(this.flowPrimaryInstruments.map(item => item.category));
        return Array.from(values).sort();
      },

      get flowCategoryTabs() {
        const counts = {};
        const catMap = {};
        for (const item of this.flowPrimaryInstruments) {
          const c = item.category || '';
          counts[c] = (counts[c] || 0) + 1;
          const numMatch = c.match(/^(\d+)\./);
          if (numMatch) {
            catMap[numMatch[1]] = c;
          }
        }
        const getRaw = num => catMap[num] || '';
        const getCount = num => counts[catMap[num]] || 0;
        const total = this.flowPrimaryInstruments.length || finiteNumber(this.flowCatalog?.counts?.instruments) || 0;
        const featuredCount = this.flowFeaturedInstruments.length || finiteNumber(this.flowCatalog?.counts?.featured) || 0;

        return [
          { key: 'all', label: `All (${total})`, count: total, title: `All ${total} Leveraged & Inverse ETFs` },
          { key: 'featured', label: `Featured (${featuredCount})`, count: featuredCount, title: `${featuredCount} Featured Anchor ETFs` },
          { key: 'ai_semis', label: `AI & Semis 2X (${getCount('4')})`, raw: getRaw('4'), count: getCount('4') },
          { key: 'mega_crypto', label: `Mega & Crypto 2X (${getCount('5')})`, raw: getRaw('5'), count: getCount('5') },
          { key: 'tech_3x', label: `Tech & Semis 3X (${getCount('2')})`, raw: getRaw('2'), count: getCount('2') },
          { key: 'sectors_3x', label: `Sectors 3X (${getCount('3')})`, raw: getRaw('3'), count: getCount('3') },
          { key: 'shorts', label: `Shorts & Hedges (${getCount('9')})`, raw: getRaw('9'), count: getCount('9') },
          { key: 'commodities', label: `Commodities & Vol (${getCount('6')})`, raw: getRaw('6'), count: getCount('6') },
          { key: 'broad_index', label: `Broad Index (${getCount('1')})`, raw: getRaw('1'), count: getCount('1') },
          { key: 'rates_fixed', label: `Rates & Crypto (${getCount('7')})`, raw: getRaw('7'), count: getCount('7') },
          { key: 'intl', label: `International (${getCount('8')})`, raw: getRaw('8'), count: getCount('8') },
          { key: 'core_anchors', label: `Core Anchors & Factors (${getCount('10')})`, raw: getRaw('10'), count: getCount('10') }
        ];
      },

      get flowActiveCategoryInstruments() {
        const key = this.flowActiveCategoryTab;
        if (key === 'featured') return this.flowFeaturedInstruments;
        if (key === 'all') return this.flowPrimaryInstruments;
        const tab = this.flowCategoryTabs.find(t => t.key === key);
        if (!tab || !tab.raw) return this.flowPrimaryInstruments;
        return this.flowPrimaryInstruments.filter(item => item.category === tab.raw);
      },

      get flowGroupedUniverse() {
        const groups = [];
        for (const tab of this.flowCategoryTabs) {
          if (tab.key === 'all' || tab.key === 'featured') continue;
          const items = this.flowPrimaryInstruments.filter(item => item.category === tab.raw);
          if (!items.length) continue;
          const totalAum = items.reduce((sum, item) => sum + (finiteNumber(item.aum_m) || 0), 0);
          groups.push({
            key: tab.key,
            label: tab.label,
            fullName: tab.raw,
            count: items.length,
            totalAumM: totalAum,
            items: items.slice().sort((a, b) => a.ticker.localeCompare(b.ticker))
          });
        }
        return groups;
      },

      get flowActiveHoverRow() {
        const rows = this.flowSelectedRows;
        if (!rows.length) return null;
        if (this.flowHoverIndex !== null && rows[this.flowHoverIndex]) {
          return rows[this.flowHoverIndex];
        }
        return rows[rows.length - 1];
      },

      get flowIsHovering() {
        return this.flowHoverIndex !== null;
      },

      get flowUniversePulse() {
        const items = this.flowPrimaryInstruments;
        if (!items.length) {
          return {
            totalFlow1d: 0,
            inflowCount1d: 0,
            outflowCount1d: 0,
            flatCount1d: 0,
            totalFlow20d: 0,
            bullFlow20d: 0,
            bearFlow20d: 0,
            accumulationCount: 0,
            distributionCount: 0,
            balancedCount: 0,
            extremeOutlierCount: 0,
            totalAumM: 0,
            topInflowTicker: '—',
            topInflowVal: 0,
            topOutflowTicker: '—',
            topOutflowVal: 0
          };
        }
        let totalFlow1d = 0;
        let bullFlow1d = 0;
        let bearFlow1d = 0;
        let inflowCount1d = 0;
        let outflowCount1d = 0;
        let flatCount1d = 0;
        let totalFlow20d = 0;
        let bullFlow20d = 0;
        let bearFlow20d = 0;
        let accumulationCount = 0;
        let distributionCount = 0;
        let balancedCount = 0;
        let accumulationAumM = 0;     // AUM in each regime: a count treats a $50M fund like a $20B one
        let distributionAumM = 0;
        let shockInflows = 0;
        let shockOutflows = 0;
        let extremeOutlierCount = 0;
        let totalAumM = 0;
        let topInflowTicker = '—';
        let topInflowVal = -Infinity;
        let topOutflowTicker = '—';
        let topOutflowVal = Infinity;

        for (const item of items) {
          const f1 = effective1dFlow(item);
          const f20 = finiteNumber(item.flow_20d) ?? (finiteNumber(item.source_summary?.flow_30d_m) || 0) * 1e6;
          const z = effectiveZScore(item);
          const lev = finiteNumber(item.leverage_value) || 0;
          const aum = finiteNumber(item.aum_m) || 0;
          totalFlow1d += f1;
          totalFlow20d += f20;
          totalAumM += aum;
          if (lev < 0) {
            bearFlow1d += f1;
            bearFlow20d += f20;
          } else {
            bullFlow1d += f1;
            bullFlow20d += f20;
          }
          if (f1 > 0) inflowCount1d += 1;
          else if (f1 < 0) outflowCount1d += 1;
          else flatCount1d += 1;
          if (f1 > topInflowVal) {
            topInflowVal = f1;
            topInflowTicker = item.ticker;
          }
          if (f1 < topOutflowVal) {
            topOutflowVal = f1;
            topOutflowTicker = item.ticker;
          }
          if (item.regime === 'ACCUMULATION') { accumulationCount += 1; accumulationAumM += aum; }
          else if (item.regime === 'DISTRIBUTION') { distributionCount += 1; distributionAumM += aum; }
          else balancedCount += 1;

          // Material flow shock: |Z| >= 1.8 AND (|flow| >= $500K or % AUM >= 1.0%)
          const pctAum = aum > 0 ? (Math.abs(f1) / (aum * 1e6)) * 100 : 0;
          const isMaterial = Math.abs(f1) >= 500000 || pctAum >= 1.0;
          if (Math.abs(z) >= 1.8 && isMaterial) {
            extremeOutlierCount += 1;
            if (f1 > 0) shockInflows += 1;
            else shockOutflows += 1;
          }
        }
        const netSpread1d = bullFlow1d - bearFlow1d;
        const netSpread20d = bullFlow20d - bearFlow20d;
        const macroRegimeLabel = distributionCount > accumulationCount ? '20D De-Risking Bias' : '20D Accumulation Expansion';

        return {
          totalFlow1d,
          bullFlow1d,
          bearFlow1d,
          netSpread1d,
          inflowCount1d,
          outflowCount1d,
          flatCount1d,
          totalFlow20d,
          bullFlow20d,
          bearFlow20d,
          netSpread20d,
          accumulationCount,
          distributionCount,
          balancedCount,
          accumulationAumShare: totalAumM > 0 ? accumulationAumM / totalAumM : null,
          distributionAumShare: totalAumM > 0 ? distributionAumM / totalAumM : null,
          shockInflows,
          shockOutflows,
          extremeOutlierCount,
          macroRegimeLabel,
          totalAumM,
          topInflowTicker,
          topInflowVal: Number.isFinite(topInflowVal) ? topInflowVal : 0,
          topOutflowTicker,
          topOutflowVal: Number.isFinite(topOutflowVal) ? topOutflowVal : 0
        };
      },

      get flowTapeData() {
        const pulse = this.flowUniversePulse;
        const items = this.flowPrimaryInstruments;
        let totalFlow5d = 0;
        let sumSq = 0;
        let totalAbs = 0;
        let bullZSum = 0;
        let bullZCount = 0;
        let bearZSum = 0;
        let bearZCount = 0;
        for (const it of items) {
          const f5 = finiteNumber(it.flow_5d) || 0;
          totalFlow5d += f5;
          const f1Abs = Math.abs(effective1dFlow(it));
          totalAbs += f1Abs;
          const z = effectiveZScore(it);
          const lev = finiteNumber(it.leverage_value) || 0;
          if (lev < 0) {
            bearZSum += z;
            bearZCount += 1;
          } else {
            bullZSum += z;
            bullZCount += 1;
          }
        }
        if (totalAbs > 0) {
          for (const it of items) {
            const f1Abs = Math.abs(effective1dFlow(it));
            const share = f1Abs / totalAbs;
            sumSq += share * share;
          }
        }
        const hhi = sumSq > 0 ? sumSq : null;
        const effFunds = hhi !== null ? (1 / hhi).toFixed(1) : '—';
        const bullAvgZ = bullZCount ? bullZSum / bullZCount : 0;
        const bearAvgZ = bearZCount ? bearZSum / bearZCount : 0;
        const spreadZ = bullAvgZ - bearAvgZ;

        return {
          totalFlow1d: pulse.totalFlow1d,
          inflowCount1d: pulse.inflowCount1d,
          outflowCount1d: pulse.outflowCount1d,
          totalFlow5d,
          totalFlow20d: pulse.totalFlow20d,
          bullFlow20d: pulse.bullFlow20d,
          bearFlow20d: pulse.bearFlow20d,
          accCount: pulse.accumulationCount,
          distCount: pulse.distributionCount,
          spreadZ: `${spreadZ >= 0 ? '+' : ''}${spreadZ.toFixed(2)}σ`,
          hhi: hhi !== null ? hhi.toFixed(3) : '—',
          effFunds
        };
      },

      get flowTopMovers() {
        const items = this.flowPrimaryInstruments;
        if (!items.length) return { inflows: [], outflows: [] };
        // Skip reversal pairs (a creation undone the next day: a source error).
        const valid = items.filter(it => it.latest_flow !== null && Number.isFinite(it.latest_flow) && !it.flow_reversal);
        const sortedDesc = [...valid].sort((a, b) => (b.latest_flow || 0) - (a.latest_flow || 0));
        const sortedAsc = [...valid].sort((a, b) => (a.latest_flow || 0) - (b.latest_flow || 0));
        return {
          inflows: sortedDesc.slice(0, 3).map(it => ({
            ticker: it.ticker,
            name: it.underlying || it.fund_name,
            leverage: it.leverage || '+2x',
            flow1d: it.latest_flow,
            flow5d: it.flow_5d,
            zscore: it.flow_zscore,
            regime: it.regime || 'BALANCED'
          })),
          outflows: sortedAsc.slice(0, 3).map(it => ({
            ticker: it.ticker,
            name: it.underlying || it.fund_name,
            leverage: it.leverage || '-2x',
            flow1d: it.latest_flow,
            flow5d: it.flow_5d,
            zscore: it.flow_zscore,
            regime: it.regime || 'BALANCED'
          }))
        };
      },

      get flowScatterCounts() {
        const items = this.flowPrimaryInstruments;
        let washout = 0, momentum = 0, dipAccum = 0, distribution = 0, neutral = 0;
        const isVol = this.flowScatterMode === 'vol_adjusted';
        for (const item of items) {
          const ret = isVol ? (finiteNumber(item.z_price_20d) || 0) : (finiteNumber(item.nav_return_20d_pct) || 0);
          const z = isVol ? (finiteNumber(item.z_flow_5d) || 0) : effectiveZScore(item);
          if (ret < 0 && z <= -0.4) washout += 1;
          else if (ret >= 0 && z >= 0.4) momentum += 1;
          else if (ret < 0 && z >= 0.4) dipAccum += 1;
          else if (ret >= 0 && z <= -0.4) distribution += 1;
          else neutral += 1;
        }
        return {
          all: items.length,
          washout,
          momentum,
          dipAccum,
          trap: dipAccum,
          distribution,
          squeeze: distribution,
          neutral
        };
      },

      flowSigned(v, digits = 1, suffix = '') {
        const n = Number(v);
        if (!Number.isFinite(n)) return '—';
        return `${n > 0 ? '+' : ''}${n.toFixed(digits)}${suffix}`;
      },

      // This fund's own record in a setup: next 20 days vs its typical 20 days.
      // What the pooled history says about a setup, from catalog.flow_evidence
      // (recomputed on every build, so the wording follows the data).
      flowSetupEvidence(setup) {
        const ev = this.flowCatalog?.flow_evidence;
        const st = ev?.setups?.[setup];
        if (!st) return { verdict: '', eras: [] };
        const verdict = st.verdict === 'consistent_positive'
          ? 'Did better than funds with the same price move in every period: a small but steady edge.'
          : st.verdict === 'consistent_negative'
            ? 'Did worse than funds with the same price move in every period: a small but steady drag.'
            : 'No reliable pattern: better in some periods, worse in others.';
        const eras = (ev.eras || []).map((label, i) => ({ label, v: st.excess_20d_pct[i], n: st.n[i] }));
        return { verdict, eras };
      },

      flowSetupRecord(item, setup) {
        const p = item.prof || {};
        const n = p[`${setup}_episodes`] || 0;
        const beat = p[`${setup}_beat_rate`], ex = p[`${setup}_avg_excess`];
        if (beat == null || ex == null) return { text: `This fund: too little history (${n} time${n === 1 ? '' : 's'})`, cls: '' };
        return { text: `This fund, ${n} times: beat its typical 20 days in ${Math.round(beat)}%, avg ${this.flowSigned(ex, 1, '%')}`,
                 cls: ex >= 0 ? 'flow-positive' : 'flow-negative' };
      },

      get flowActiveCycleAnomalies() {
        const items = this.flowPrimaryInstruments;
        const dipAccum = [];
        const exhaustionLow = [];
        const climaxInflowTop = [];
        const distributionTop = [];

        for (const it of items) {
          const ret20 = finiteNumber(it.nav_return_20d_pct) || 0;
          const z = effectiveZScore(it);
          const zp = finiteNumber(it.z_price_20d) || 0;
          const zf5 = finiteNumber(it.z_flow_5d) || 0;
          const vol20 = finiteNumber(it.volatility_20d_pct) || 0;
          const f1 = effective1dFlow(it);
          const f5 = finiteNumber(it.flow_5d) || 0;
          const f20 = finiteNumber(it.flow_20d) || 0;
          const aum = finiteNumber(it.aum_m) || 0;
          const prof = it.behavior_profiles?.all || {};
          const name = it.underlying || it.fund_name || it.ticker;

          const entry = {
            ticker: it.ticker,
            name,
            category: it.category,
            leverage: it.leverage,
            ret20,
            z,
            zp,
            zf5,
            vol20,
            flow1d: f1,
            flow5d: f5,
            flow20d: f20,
            aum,
            prof
          };

          // Same setup definitions as the pooled evidence (catalog.flow_evidence,
          // scripts/flow_study.py): 20-day price z of +/-1 and 5-day flow z of
          // +/-0.8, both in units of the fund's own 60-day variability.
          // Long funds only: the evidence is pooled over long funds, and for an
          // inverse fund 'price down, money in' is the opposite bet.
          if ((finiteNumber(it.leverage_value) || 0) < 0) continue;
          const isMaterial = Math.abs(f5) >= 100000;
          const isDip = zp <= -1.0 && zf5 >= 0.8 && isMaterial;
          const isWash = zp <= -1.0 && zf5 <= -0.8 && isMaterial;
          const isClimax = zp >= 1.0 && zf5 >= 0.8 && isMaterial;
          const isDist = zp >= 1.0 && zf5 <= -0.8 && isMaterial;

          if (isDip) {
            dipAccum.push(entry);
          } else if (isWash) {
            exhaustionLow.push(entry);
          } else if (isClimax) {
            climaxInflowTop.push(entry);
          } else if (isDist) {
            distributionTop.push(entry);
          }
        }

        dipAccum.sort((a, b) => b.zf5 - a.zf5 || a.zp - b.zp);
        exhaustionLow.sort((a, b) => a.zf5 - b.zf5 || a.z - b.z);
        climaxInflowTop.sort((a, b) => b.zf5 - a.zf5 || b.z - a.z);
        distributionTop.sort((a, b) => a.zf5 - b.zf5 || b.zp - a.zp);

        const slicedDip = dipAccum.slice(0, 8);
        const slicedExhaust = exhaustionLow.slice(0, 8);
        const slicedClimax = climaxInflowTop.slice(0, 8);
        const slicedDist = distributionTop.slice(0, 8);
        const totalAnomalies = slicedDip.length + slicedExhaust.length + slicedClimax.length + slicedDist.length;

        return {
          dipAccum: slicedDip,
          totalDipAccum: dipAccum.length,
          exhaustionLow: slicedExhaust,
          totalExhaustionLow: exhaustionLow.length,
          climaxInflowTop: slicedClimax,
          totalClimaxInflowTop: climaxInflowTop.length,
          distributionTop: slicedDist,
          totalDistributionTop: distributionTop.length,
          totalAnomalies
        };
      },

      flowHandleScatterClick(event) {
        const circle = event.target.closest('[data-ticker]');
        if (circle) {
          const ticker = circle.getAttribute('data-ticker');
          if (ticker) {
            this.selectFlowTicker(ticker, { writeUrl: true, push: true, switchToStudio: true });
          }
        }
      },

      flowHandleScatterMouseMove(event) {
        const circle = event.target.closest('[data-ticker]');
        if (circle) {
          const ticker = circle.getAttribute('data-ticker');
          if (this.flowScatterHoverTicker !== ticker) {
            this.flowScatterHoverTicker = ticker;
          }
        } else if (this.flowScatterHoverTicker !== null) {
          this.flowScatterHoverTicker = null;
        }
      },

      get flowScatterSvg() {
        const items = this.flowPrimaryInstruments;
        const width = Math.max(300, this.flowChartWidth || 800);
        const height = width < 500 ? 320 : 380;
        const pad = { left: 52, right: 32, top: 32, bottom: 48 };
        const chartW = width - pad.left - pad.right;
        const chartH = height - pad.top - pad.bottom;
        const isVol = this.flowScatterMode === 'vol_adjusted';

        // Dynamic, un-clamped domain bounds ensuring all catalog points are positioned accurately
        const xs = items.map(it => isVol ? (finiteNumber(it.z_price_20d) || 0) : (finiteNumber(it.nav_return_20d_pct) || 0));
        const ys = items.map(it => isVol ? (finiteNumber(it.z_flow_5d) || 0) : effectiveZScore(it));

        let minX, maxX, minY, maxY;
        if (isVol) {
          const maxAbsXRaw = xs.length ? Math.max(3.0, ...xs.map(Math.abs)) : 3.0;
          const maxAbsYRaw = ys.length ? Math.max(3.0, ...ys.map(Math.abs)) : 3.0;
          maxX = Math.min(6.0, Math.max(3.5, Math.ceil((maxAbsXRaw * 1.05) / 0.5) * 0.5));
          minX = -maxX;
          maxY = Math.min(6.0, Math.max(3.5, Math.ceil((maxAbsYRaw * 1.05) / 0.5) * 0.5));
          minY = -maxY;
        } else {
          const maxAbsRetRaw = xs.length ? Math.max(30, ...xs.map(Math.abs)) : 30;
          const maxAbsZRaw = ys.length ? Math.max(3.2, ...ys.map(Math.abs)) : 3.2;
          maxX = Math.min(100, Math.ceil((maxAbsRetRaw * 1.05) / 10) * 10);
          minX = -maxX;
          maxY = Math.min(6.0, Math.max(4.0, Math.ceil((maxAbsZRaw * 1.05) / 2) * 2));
          minY = -maxY;
        }

        const xPos = x => pad.left + ((x - minX) / (maxX - minX)) * chartW;
        const yPos = y => pad.top + ((maxY - y) / (maxY - minY)) * chartH;
        const xZero = xPos(0);
        const yZero = yPos(0);

        const counts = this.flowScatterCounts;
        const filter = this.flowScatterFilter || 'all';

        // Quadrant Background Fills & Outlines
        const qBgWashout = `<rect x="${pad.left}" y="${yZero.toFixed(1)}" width="${(xZero - pad.left).toFixed(1)}" height="${(pad.top + chartH - yZero).toFixed(1)}" fill="rgba(52,211,153,0.025)" stroke="rgba(52,211,153,0.06)" stroke-width="0.5"/>`;
        const qBgMomentum = `<rect x="${xZero.toFixed(1)}" y="${pad.top}" width="${(pad.left + chartW - xZero).toFixed(1)}" height="${(yZero - pad.top).toFixed(1)}" fill="rgba(34,211,238,0.025)" stroke="rgba(34,211,238,0.06)" stroke-width="0.5"/>`;
        const qBgTrap = `<rect x="${pad.left}" y="${pad.top}" width="${(xZero - pad.left).toFixed(1)}" height="${(yZero - pad.top).toFixed(1)}" fill="rgba(251,146,60,0.02)" stroke="rgba(251,146,60,0.06)" stroke-width="0.5"/>`;
        const qBgSqueeze = `<rect x="${xZero.toFixed(1)}" y="${yZero.toFixed(1)}" width="${(pad.left + chartW - xZero).toFixed(1)}" height="${(pad.top + chartH - yZero).toFixed(1)}" fill="rgba(167,139,250,0.02)" stroke="rgba(167,139,250,0.06)" stroke-width="0.5"/>`;

        // Compact quadrant headers hugging the origin so corners remain unobstructed for outliers
        const qn = width < 500; const qW = qn ? 92 : 162; const qL = (full, short) => qn ? short : full;
        const lblTrap = `
          <g pointer-events="none">
            <rect x="${(xZero - 8 - qW).toFixed(1)}" y="${pad.top + 6}" width="${qW}" height="22" rx="3" fill="rgba(8,12,18,0.72)" stroke="rgba(251,146,60,0.3)" stroke-width="0.8"/>
            <text x="${(xZero - 8).toFixed(1)}" y="${pad.top + 20}" text-anchor="end" fill="#fb923c" font-family="ui-monospace, monospace" font-size="9" font-weight="700" letter-spacing="0.03em">${qL('PRICE ↓ · INFLOWS', 'P↓ · IN')} (${counts.dipAccum})</text>
          </g>`;
        const lblMomentum = `
          <g pointer-events="none">
            <rect x="${(xZero + 8).toFixed(1)}" y="${pad.top + 6}" width="${qW}" height="22" rx="3" fill="rgba(8,12,18,0.72)" stroke="rgba(34,211,238,0.3)" stroke-width="0.8"/>
            <text x="${(xZero + 16).toFixed(1)}" y="${pad.top + 20}" fill="#22d3ee" font-family="ui-monospace, monospace" font-size="9" font-weight="700" letter-spacing="0.03em">${qL('PRICE ↑ · INFLOWS', 'P↑ · IN')} (${counts.momentum})</text>
          </g>`;
        const lblWashout = `
          <g pointer-events="none">
            <rect x="${(xZero - 8 - qW).toFixed(1)}" y="${(pad.top + chartH - 28).toFixed(1)}" width="${qW}" height="22" rx="3" fill="rgba(8,12,18,0.72)" stroke="rgba(52,211,153,0.3)" stroke-width="0.8"/>
            <text x="${(xZero - 8).toFixed(1)}" y="${(pad.top + chartH - 14).toFixed(1)}" text-anchor="end" fill="#34d399" font-family="ui-monospace, monospace" font-size="9" font-weight="700" letter-spacing="0.03em">${qL('PRICE ↓ · OUTFLOWS', 'P↓ · OUT')} (${counts.washout})</text>
          </g>`;
        const lblSqueeze = `
          <g pointer-events="none">
            <rect x="${(xZero + 8).toFixed(1)}" y="${(pad.top + chartH - 28).toFixed(1)}" width="${qn ? qW : 172}" height="22" rx="3" fill="rgba(8,12,18,0.72)" stroke="rgba(167,139,250,0.3)" stroke-width="0.8"/>
            <text x="${(xZero + 16).toFixed(1)}" y="${(pad.top + chartH - 14).toFixed(1)}" fill="#a78bfa" font-family="ui-monospace, monospace" font-size="9" font-weight="700" letter-spacing="0.03em">${qL('PRICE ↑ · OUTFLOWS', 'P↑ · OUT')} (${counts.distribution})</text>
          </g>`;

        // Axes and zero guidelines
        const crossX = `<line x1="${xZero.toFixed(1)}" y1="${pad.top}" x2="${xZero.toFixed(1)}" y2="${(pad.top + chartH).toFixed(1)}" stroke="rgba(255,255,255,0.22)" stroke-width="1.2" stroke-dasharray="3 3"/>`;
        const crossY = `<line x1="${pad.left}" y1="${yZero.toFixed(1)}" x2="${(pad.left + chartW).toFixed(1)}" y2="${yZero.toFixed(1)}" stroke="rgba(255,255,255,0.22)" stroke-width="1.2" stroke-dasharray="3 3"/>`;

        // Reference Lines
        let zRefLines = '';
        if (isVol) {
          const yPos15 = yPos(1.5);
          const yNeg15 = yPos(-1.5);
          const xPos15 = xPos(1.5);
          const xNeg15 = xPos(-1.5);
          zRefLines = `<line x1="${pad.left}" y1="${yPos15.toFixed(1)}" x2="${(pad.left + chartW).toFixed(1)}" y2="${yPos15.toFixed(1)}" stroke="rgba(34,211,238,0.2)" stroke-width="1" stroke-dasharray="2 4"/><line x1="${pad.left}" y1="${yNeg15.toFixed(1)}" x2="${(pad.left + chartW).toFixed(1)}" y2="${yNeg15.toFixed(1)}" stroke="rgba(245,158,11,0.2)" stroke-width="1" stroke-dasharray="2 4"/><line x1="${xPos15.toFixed(1)}" y1="${pad.top}" x2="${xPos15.toFixed(1)}" y2="${(pad.top + chartH).toFixed(1)}" stroke="rgba(34,211,238,0.15)" stroke-width="1" stroke-dasharray="2 4"/><line x1="${xNeg15.toFixed(1)}" y1="${pad.top}" x2="${xNeg15.toFixed(1)}" y2="${(pad.top + chartH).toFixed(1)}" stroke="rgba(245,158,11,0.15)" stroke-width="1" stroke-dasharray="2 4"/>`;
        } else {
          const yPos18 = yPos(1.8);
          const yNeg18 = yPos(-1.8);
          zRefLines = `<line x1="${pad.left}" y1="${yPos18.toFixed(1)}" x2="${(pad.left + chartW).toFixed(1)}" y2="${yPos18.toFixed(1)}" stroke="rgba(34,211,238,0.2)" stroke-width="1" stroke-dasharray="2 4"/><line x1="${pad.left}" y1="${yNeg18.toFixed(1)}" x2="${(pad.left + chartW).toFixed(1)}" y2="${yNeg18.toFixed(1)}" stroke="rgba(245,158,11,0.2)" stroke-width="1" stroke-dasharray="2 4"/>`;
        }

        // Select top prominent outlier tickers to show sleek labels directly on chart
        const outlierScores = items.map(it => {
          const xVal = isVol ? (finiteNumber(it.z_price_20d) || 0) : (finiteNumber(it.nav_return_20d_pct) || 0);
          const yVal = isVol ? (finiteNumber(it.z_flow_5d) || 0) : effectiveZScore(it);
          const aum = finiteNumber(it.aum_m) || 0;
          const score = isVol
            ? (Math.abs(yVal) * 1.5 + Math.abs(xVal) * 1.5 + (aum > 1000 ? 2 : 0))
            : (Math.abs(yVal) * 1.5 + Math.abs(xVal) / 10 + (aum > 1000 ? 2 : 0));
          return { item: it, xVal, yVal, score };
        });
        outlierScores.sort((a, b) => b.score - a.score);
        const labelBudget = width < 500 ? 9 : 16;
        const labeledTickers = new Set(outlierScores.slice(0, labelBudget).map(o => o.item.ticker));
        const labelRank = new Map(outlierScores.map((o, i) => [o.item.ticker, i]));
        const dotObstacles = [];

        let dots = '';
        let activeOverlay = '';
        const rawLabels = [];

        for (const item of items) {
          const xVal = isVol ? (finiteNumber(item.z_price_20d) || 0) : (finiteNumber(item.nav_return_20d_pct) || 0);
          const yVal = isVol ? (finiteNumber(item.z_flow_5d) || 0) : effectiveZScore(item);
          const ret = finiteNumber(item.nav_return_20d_pct) || 0;
          const z = effectiveZScore(item);
          let quad = 'neutral';
          if (xVal < 0 && yVal <= -0.4) quad = 'washout';
          else if (xVal >= 0 && yVal >= 0.4) quad = 'momentum';
          else if (xVal < 0 && yVal >= 0.4) quad = 'trap';
          else if (xVal >= 0 && yVal <= -0.4) quad = 'squeeze';

          const matchesFilter = filter === 'all' || quad === filter || (filter === 'dipAccum' && quad === 'trap') || (filter === 'distribution' && quad === 'squeeze');
          const isSelected = (this.flowViewMode !== 'scanner' && this.flowTicker === item.ticker) || this.flowScatterActiveTicker === item.ticker;
          const isHovered = this.flowScatterHoverTicker === item.ticker;

          // Axes are capped (±100% / ±6σ); a point beyond the cap is pinned to
          // the plot edge and ringed instead of being drawn off the canvas.
          const xC = Math.max(minX, Math.min(maxX, xVal));
          const yC = Math.max(minY, Math.min(maxY, yVal));
          const offScale = xC !== xVal || yC !== yVal;
          const cx = xPos(xC);
          const cy = yPos(yC);

          let dotColor = '#64748b';
          if (quad === 'washout') dotColor = '#34d399';
          else if (quad === 'momentum') dotColor = '#22d3ee';
          else if (quad === 'trap') dotColor = '#fb923c';
          else if (quad === 'squeeze') dotColor = '#a78bfa';

          const r = isSelected ? 6.5 : (isHovered ? 6.0 : (Math.abs(yVal) >= 1.8 ? 4.8 : 3.4));
          const opacity = isSelected ? 1.0 : (isHovered ? 1.0 : (matchesFilter ? 0.88 : 0.16));
          const stroke = isSelected ? '#ffffff' : (isHovered ? '#ffffff' : '#090d16');
          const strokeW = isSelected ? 2.2 : (isHovered ? 2.0 : 1.0);

          const safeTicker = escapeHtml(item.ticker);
          const safeDesc = escapeHtml(item.underlying || item.fund_name || item.ticker);
          const tipText = (offScale ? 'Off-scale, shown at the axis edge. ' : '') + (isVol
            ? `${safeTicker} (${safeDesc}): Price Z ${xVal >= 0 ? '+' : ''}${xVal.toFixed(2)}σ, Flow 5D Z ${yVal >= 0 ? '+' : ''}${yVal.toFixed(2)}σ, Opp Score ${item.opportunity_score || 25}/100 · Click to Open Studio`
            : `${safeTicker} (${safeDesc}): 20D Ret ${ret >= 0 ? '+' : ''}${ret.toFixed(1)}%, Flow Z ${z >= 0 ? '+' : ''}${z.toFixed(2)}σ, 1D Flow ${escapeHtml(formatMoney(effective1dFlowOrNull(item)))} · Click to Open Studio`);

          dots += `<g data-ticker="${safeTicker}" role="button" tabindex="0" aria-label="${safeTicker} ${ret >= 0 ? '+' : ''}${ret.toFixed(1)}% ${z.toFixed(2)} sigma" style="cursor:pointer">
            <title>${tipText}</title>
            <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="12" fill="transparent" stroke="transparent"/>
            <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${r}" fill="${dotColor}" stroke="${stroke}" stroke-width="${strokeW}" opacity="${opacity}" style="pointer-events:none;transition:r 0.15s,opacity 0.15s"/>
            ${offScale ? `<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${(r + 3).toFixed(1)}" fill="none" stroke="${dotColor}" stroke-width="0.9" stroke-dasharray="2 2" opacity="${opacity}" style="pointer-events:none"/>` : ''}
          </g>`;

          if (matchesFilter && labeledTickers.has(item.ticker) && !isSelected) {
            let lx = cx > xZero ? cx + 6 : cx - 6;
            let anchor = cx > xZero ? 'start' : 'end';
            let ly = cy + 3.2;
            if (cx > pad.left + chartW - 55) {
              lx = cx - 6;
              anchor = 'end';
            } else if (cx < pad.left + 55) {
              lx = cx + 6;
              anchor = 'start';
            }
            if (cy < pad.top + 28) {
              ly = cy + 12;
            } else if (cy > pad.top + chartH - 24) {
              ly = cy - 6;
            }
            rawLabels.push({ ticker: item.ticker, cx, cy, r, lx, ly, anchor, color: dotColor });
          }
          if (matchesFilter) dotObstacles.push({ ticker: item.ticker, cx, cy, r });

          if (isSelected) {
            const anchor = (cx > pad.left + chartW - 90) ? 'end' : (cx > xZero ? 'start' : 'end');
            const lx = anchor === 'start' ? cx + 10 : cx - 10;
            const badgeW = item.ticker.length * 7 + 10;
            const rx = anchor === 'start' ? lx : lx - badgeW;
            activeOverlay = `<g pointer-events="none">
              <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="5.5" fill="#ffffff" stroke="#090d16" stroke-width="1.5"/>
              <rect x="${rx.toFixed(1)}" y="${(cy - 9).toFixed(1)}" width="${badgeW}" height="16" rx="3" fill="#090d16" stroke="rgba(255,255,255,0.25)" stroke-width="1"/>
              <text x="${(anchor === 'start' ? rx + 5 : rx + 5).toFixed(1)}" y="${(cy + 2.5).toFixed(1)}" text-anchor="start" fill="#f4f4f5" font-family="ui-monospace, monospace" font-size="9.5" font-weight="600">${safeTicker}</text>
            </g>`;
          }
        }

        // Label placement. Obstacles are the quadrant headers, labels already
        // placed AND every visible dot, so a name never sits on top of a
        // neighbouring point. Each label tries its preferred side of the dot,
        // then the other side, at a few heights; a label moved off its dot's
        // row gets a thin leader line. Labels are placed most-prominent first;
        // one with no free spot is dropped (its dot keeps the tooltip).
        const placed = [
          { x0: xZero - 8 - qW, x1: xZero - 8, y0: pad.top + 6, y1: pad.top + 28 },
          { x0: xZero + 8, x1: xZero + 8 + qW, y0: pad.top + 6, y1: pad.top + 28 },
          { x0: xZero - 8 - qW, x1: xZero - 8, y0: pad.top + chartH - 28, y1: pad.top + chartH - 6 },
          { x0: xZero + 8, x1: xZero + 8 + (qn ? qW : 172), y0: pad.top + chartH - 28, y1: pad.top + chartH - 6 },
        ];
        const CHAR_W = 5.9;
        const boxAt = (ticker, lx, ly, anchor) => {
          const w = ticker.length * CHAR_W + 2;
          const x0 = anchor === 'end' ? lx - w : lx;
          return { x0, x1: x0 + w, y0: ly - 8.5, y1: ly + 2.5 };
        };
        const overlapsBox = (b) => placed.some(q => b.x0 < q.x1 && b.x1 > q.x0 && b.y0 < q.y1 && b.y1 > q.y0);
        const overlapsDot = (b, own) => dotObstacles.some(d => {
          if (d.ticker === own) return false;
          const nx = Math.max(b.x0, Math.min(d.cx, b.x1));
          const ny = Math.max(b.y0, Math.min(d.cy, b.y1));
          const rr = d.r + 1;
          return (d.cx - nx) ** 2 + (d.cy - ny) ** 2 < rr * rr;
        });
        const inPlot = (b) => b.x0 >= pad.left + 2 && b.x1 <= pad.left + chartW - 2 && b.y0 >= pad.top + 2 && b.y1 <= pad.top + chartH - 2;
        rawLabels.sort((a, b) => (labelRank.get(a.ticker) ?? 1e9) - (labelRank.get(b.ticker) ?? 1e9));
        const shown = [];
        for (const lbl of rawLabels) {
          const sides = [lbl.anchor, lbl.anchor === 'start' ? 'end' : 'start'];
          let done = false;
          for (const dy of [0, -10, 10, -19, 19]) {
            for (const anchor of sides) {
              const lx = anchor === 'start' ? lbl.cx + lbl.r + 3 : lbl.cx - lbl.r - 3;
              const ly = lbl.cy + 3.2 + dy;
              const b = boxAt(lbl.ticker, lx, ly, anchor);
              if (!inPlot(b) || overlapsBox(b) || overlapsDot(b, lbl.ticker)) continue;
              Object.assign(lbl, { lx, ly, anchor, leader: dy !== 0 });
              placed.push(b); shown.push(lbl); done = true;
              break;
            }
            if (done) break;
          }
        }
        const labels = shown.map(lbl => {
          const leader = lbl.leader
            ? `<line x1="${lbl.cx.toFixed(1)}" y1="${lbl.cy.toFixed(1)}" x2="${(lbl.anchor === 'start' ? lbl.lx - 1 : lbl.lx + 1).toFixed(1)}" y2="${(lbl.ly - 3).toFixed(1)}" stroke="${lbl.color}" stroke-width="0.6" opacity="0.55" pointer-events="none"/>`
            : '';
          return `${leader}<text x="${lbl.lx.toFixed(1)}" y="${lbl.ly.toFixed(1)}" text-anchor="${lbl.anchor}" fill="${lbl.color}" font-family="ui-monospace, monospace" font-size="9" font-weight="700" pointer-events="none" opacity="0.9">${escapeHtml(lbl.ticker)}</text>`;
        }).join('');

        // Dynamic X-Ticks
        let xTicks = '';
        if (isVol) {
          let xStep = maxX <= 3.5 ? 1 : 2;
          while ((2 * Math.floor(maxX) / xStep + 1) * 40 > chartW && xStep < maxX) xStep *= 2;
          const xTickVals = [];
          for (let v = -Math.floor(maxX); v <= Math.floor(maxX); v += xStep) {
            xTickVals.push(v);
          }
          xTicks = xTickVals.map(val => {
            const x = xPos(val);
            const formatted = val === 0 ? '0σ' : (val > 0 ? `+${val}σ` : `${val}σ`);
            return `<text x="${x.toFixed(1)}" y="${height - 24}" text-anchor="middle" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="10">${formatted}</text>`;
          }).join('');
        } else {
          // Keep ~44px between tick labels so narrow screens don't run them together.
          let xStep = maxX <= 30 ? 10 : (maxX <= 60 ? 15 : 20);
          for (const st of [xStep, 25, 50, 100]) {
            if (st < xStep) continue;
            xStep = st;
            if ((2 * Math.floor(maxX / st) + 1) * 44 <= chartW) break;
          }
          // Multiples of the step, so 0% is always a tick.
          const xTickVals = [];
          for (let v = -Math.floor(maxX / xStep) * xStep; v <= maxX; v += xStep) {
            xTickVals.push(v);
          }
          xTicks = xTickVals.map(val => {
            const x = xPos(val);
            return `<text x="${x.toFixed(1)}" y="${height - 24}" text-anchor="middle" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="10">${val >= 0 ? '+' : ''}${val}%</text>`;
          }).join('');
        }

        // Dynamic Rounded Y-Ticks (Clean even sigmas: +4.0σ, +2.0σ, 0σ, -2.0σ, -4.0σ)
        const yTickVals = [maxY, maxY / 2, 0, -maxY / 2, -maxY];
        const yTicks = yTickVals.map(val => {
          const y = yPos(val);
          const formatted = val === 0 ? '0σ' : (val > 0 ? `+${val.toFixed(1)}σ` : `${val.toFixed(1)}σ`);
          return `<text x="${pad.left - 8}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="10">${formatted}</text>`;
        }).join('');

        const xAxisLabel = isVol ? 'VOLATILITY-STANDARDIZED PRICE DISPLACEMENT (Z_PRICE σ)' : '20-SESSION NAV PRICE RETURN (%)';
        const yAxisLabel = isVol ? '5D FLOW THRUST VARIANCE (Z_FLOW 5D σ)' : 'DAILY FLOW Z-SCORE (σ)';
        const axisLabels = `<text x="${(pad.left + chartW / 2).toFixed(1)}" y="${height - 6}" text-anchor="middle" fill="${COLORS.muted}" font-family="ui-sans-serif, sans-serif" font-size="9.5" font-weight="600" letter-spacing="0.04em">${xAxisLabel}</text><text transform="rotate(-90)" x="${-(pad.top + chartH / 2).toFixed(1)}" y="${pad.left - 38}" text-anchor="middle" fill="${COLORS.muted}" font-family="ui-sans-serif, sans-serif" font-size="9.5" font-weight="600" letter-spacing="0.04em">${yAxisLabel}</text>`;

        return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Price return versus Flow Z-score distribution map" style="width:100%;height:auto;display:block">
          <title>${isVol ? 'Volatility-Standardized Price Displacement vs 5D Flow Thrust Variance Map' : 'Price Return versus Flow Z-Score Map'}</title>
          ${qBgWashout}${qBgMomentum}${qBgTrap}${qBgSqueeze}
          ${lblWashout}${lblMomentum}${lblTrap}${lblSqueeze}
          ${zRefLines}${crossX}${crossY}
          ${xTicks}${yTicks}${axisLabels}
          ${dots}
          ${labels}
          ${activeOverlay}
        </svg>`;
      },

      get flowEmpiricalEdgeLedger() {
        const item = this.flowSelectedInstrument;
        const records = this.flowData?.records || [];
        if (!item || records.length < 5) return null;

        const volMap = this.flowVolumeCache?.series?.[this.flowTicker] || null;
        const allMetricRows = cachedFlowMetricRows(`${this.flowTicker || 'none'}:${this.flowData?.revision || 'none'}`, records, volMap, null);
        if (!allMetricRows.length) return null;

        // --- 1. 20D Price Range & Flow Alignment ---
        const recent20 = allMetricRows.slice(-20);
        const prices20 = recent20.map(r => finiteNumber(r.nav)).filter(v => v !== null);
        let rangePct = 50;
        let minP = 0, maxP = 0, curP = 0;
        let rangeState = 'BALANCED';
        let rangeBadge = 'MID-RANGE';
        let rangeDesc = 'Trading midway through 20-session high/low envelope.';

        if (prices20.length >= 2) {
          minP = Math.min(...prices20);
          maxP = Math.max(...prices20);
          curP = prices20[prices20.length - 1];
          if (maxP > minP) {
            rangePct = Math.round(Math.max(0, Math.min(100, (curP - minP) / (maxP - minP) * 100)));
          }
          const f20 = finiteNumber(item.flow_20d) ?? (allMetricRows[allMetricRows.length - 1]?.rollingSum20 ?? 0);
          if (rangePct >= 80 && f20 < 0) {
            rangeState = 'DISTRIBUTION';
            rangeBadge = 'OUTFLOWS NEAR HIGH';
            rangeDesc = `Near the top of its 20-day range (${rangePct}%) while money left (${formatMoney(f20)}). Outflows after a rally have not reliably come before a drop.`;
          } else if (rangePct <= 20 && f20 > 0) {
            rangeState = 'ACCUMULATION';
            rangeBadge = 'INFLOWS NEAR LOW';
            rangeDesc = `Near the bottom of its 20-day range (${rangePct}%) while money came in (${formatMoney(f20)}). Buyers after a drop is the one flow pattern with a small, steady edge in this data.`;
          } else if (rangePct >= 80 && f20 > 0) {
            rangeState = 'ACCUMULATION';
            rangeBadge = 'INFLOWS NEAR HIGH';
            rangeDesc = `Near the top of its 20-day range (${rangePct}%) with money coming in (${formatMoney(f20)}). Inflows after a rally have not predicted either way.`;
          } else if (rangePct <= 20 && f20 < 0) {
            rangeState = 'DISTRIBUTION';
            rangeBadge = 'OUTFLOWS NEAR LOW';
            rangeDesc = `Near the bottom of its 20-day range (${rangePct}%) while money left (${formatMoney(f20)}).`;
          } else {
            rangeState = 'BALANCED';
            rangeBadge = 'MID-RANGE';
            rangeDesc = `Trading at ${rangePct}% of 20D range ($${minP.toFixed(2)} → $${maxP.toFixed(2)}). 20D net flow: ${formatMoney(f20)}.`;
          }
        }

        let rangeSparklineSvg = '';
        if (prices20.length >= 2) {
          const w = 260;
          const h = 40;
          const padX = 8;
          const plotW = w - padX * 2;
          const barY = 18;
          const barH = 6;
          const xMid = padX + plotW / 2;

          let themeColor = '#94a3b8';
          if (rangeBadge === 'INFLOWS NEAR HIGH') themeColor = '#34d399';
          else if (rangeBadge === 'OUTFLOWS NEAR HIGH') themeColor = '#f59e0b';
          else if (rangeBadge === 'INFLOWS NEAR LOW') themeColor = '#22d3ee';
          else if (rangeBadge === 'OUTFLOWS NEAR LOW') themeColor = '#fb7185';

          const curPinX = padX + (Math.max(0, Math.min(100, rangePct)) / 100) * plotW;
          const fillW = Math.max(2, (Math.max(0, Math.min(100, rangePct)) / 100) * plotW);
          const curLabelX = Math.max(padX + 24, Math.min(w - padX - 24, curPinX));

          rangeSparklineSvg = `<svg viewBox="0 0 ${w} ${h}" style="width:100%;height:40px;display:block" role="img" aria-label="20D Price range position channel meter">
            <text x="${padX}" y="${barY - 5}" text-anchor="start" fill="#94a3b8" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">0% LOW</text>
            <text x="${xMid.toFixed(1)}" y="${barY - 5}" text-anchor="middle" fill="rgba(255,255,255,0.4)" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">50% MID</text>
            <text x="${(w - padX)}" y="${barY - 5}" text-anchor="end" fill="#94a3b8" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">100% HIGH</text>
            <rect x="${padX}" y="${barY}" width="${plotW}" height="${barH}" rx="3" fill="rgba(255,255,255,0.05)"/>
            <rect x="${padX}" y="${barY}" width="${fillW.toFixed(1)}" height="${barH}" rx="3" fill="${themeColor}" opacity="0.45"/>
            <line x1="${xMid.toFixed(1)}" y1="${barY - 3}" x2="${xMid.toFixed(1)}" y2="${barY + barH + 3}" stroke="rgba(255,255,255,0.3)" stroke-width="1.2"/>
            <circle cx="${curPinX.toFixed(1)}" cy="${(barY + barH / 2).toFixed(1)}" r="3.5" fill="${themeColor}"/>
            <circle cx="${curPinX.toFixed(1)}" cy="${(barY + barH / 2).toFixed(1)}" r="6" fill="${themeColor}" opacity="0.25"/>
            <text x="${curLabelX.toFixed(1)}" y="${barY + barH + 12}" text-anchor="middle" fill="${themeColor}" font-family="ui-monospace, monospace" font-size="8" font-weight="700">${curP != null ? `$${curP.toFixed(2)} (${rangePct}%)` : `${rangePct}%`}</text>
          </svg>`;
        }

        // --- 2. Historical Flow Shock Edge & Regime ---
        let posShocks = 0;
        let negShocks = 0;
        let extremePosShocks = 0;
        let extremeNegShocks = 0;
        let posFwdGains = 0;
        let posEvaluated = 0;
        let posSumRet = 0;
        let negFwdGains = 0;
        let negEvaluated = 0;
        let negSumRet = 0;

        // Next 5 days after a flow spike, entered the day after and compared
        // causally with previously realized 5-day windows [0 .. i - 6].
        // Spikes < 5 days apart count once.
        const fwd5 = i => {
          const a0 = allMetricRows[i + 1]?.nav, a5 = allMetricRows[i + 6]?.nav;
          return a0 && a5 ? (a5 / a0 - 1) * 100 : null;
        };
        let prefixSum = 0;
        let prefixCount = 0;
        let lastPos = -99, lastNeg = -99;
        for (let i = 0; i < allMetricRows.length; i++) {
          if (i >= 6) {
            const realized = fwd5(i - 6);
            if (realized !== null) {
              prefixSum += realized;
              prefixCount += 1;
            }
          }
          const z = finiteNumber(this.flowActiveZScore(allMetricRows[i]));
          if (z === null) continue;
          const typical5 = prefixCount >= 5 ? (prefixSum / prefixCount) : null;
          if (z >= 1.5) {
            posShocks++;
            if (z >= 2.0) extremePosShocks++;
            const r = fwd5(i);
            if (r !== null && typical5 !== null && i - lastPos >= 5) {
              lastPos = i;
              posSumRet += r - typical5;
              posEvaluated++;
              if (r > typical5) posFwdGains++;
            }
          } else if (z <= -1.5) {
            negShocks++;
            if (z <= -2.0) extremeNegShocks++;
            const r = fwd5(i);
            if (r !== null && typical5 !== null && i - lastNeg >= 5) {
              lastNeg = i;
              negSumRet += r - typical5;
              negEvaluated++;
              if (r > typical5) negFwdGains++;
            }
          }
        }

        const latestZ = finiteNumber(this.flowActiveZScore(allMetricRows[allMetricRows.length - 1])) || 0;
        const isShockActiveToday = Math.abs(latestZ) >= 1.5;
        let shockBadge = 'NORMAL FLOW';
        let shockBadgeState = 'BALANCED';

        if (latestZ >= 2.0) {
          shockBadge = `EXTREME INFLOW (+${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'ACCUMULATION';
        } else if (latestZ >= 1.5) {
          shockBadge = `ELEVATED INFLOW (+${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'ACCUMULATION';
        } else if (latestZ <= -2.0) {
          shockBadge = `EXTREME OUTFLOW (${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'DISTRIBUTION';
        } else if (latestZ <= -1.5) {
          shockBadge = `ELEVATED OUTFLOW (${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'DISTRIBUTION';
        } else if (latestZ >= 0.75) {
          shockBadge = `MILD INFLOW (+${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'ACCUMULATION';
        } else if (latestZ <= -0.75) {
          shockBadge = `MILD OUTFLOW (${latestZ.toFixed(2)}σ)`;
          shockBadgeState = 'DISTRIBUTION';
        }

        let shockStatLine = '';
        let shockSubtext = '';
        const posWinRate = posEvaluated > 0 ? (posFwdGains / posEvaluated * 100).toFixed(1) : null;
        const posAvgRet = posEvaluated > 0 ? (posSumRet / posEvaluated).toFixed(2) : null;
        const negWinRate = negEvaluated > 0 ? (negFwdGains / negEvaluated * 100).toFixed(1) : null;
        const negAvgRet = negEvaluated > 0 ? (negSumRet / negEvaluated).toFixed(2) : null;

        const MIN_N = 8;
        const rec = (n, wr, avg) => n >= MIN_N
          ? `beat its typical 5 days ${wr}% of ${n} times (avg ${avg >= 0 ? '+' : ''}${avg}%)`
          : `has too few cases to judge (${n})`;
        const zTxt = `${latestZ >= 0 ? '+' : ''}${latestZ.toFixed(2)}σ`;
        if (latestZ >= 1.0) {
          shockStatLine = `After inflow spikes: ${posEvaluated >= MIN_N ? `${posWinRate}% beat typical` : 'too few to judge'} (n = ${posEvaluated})`;
          shockSubtext = `Today ${zTxt}. After past ≥+1.5σ inflow days this fund ${rec(posEvaluated, posWinRate, Number(posAvgRet))}.`;
        } else if (latestZ <= -1.0) {
          shockStatLine = `After outflow spikes: ${negEvaluated >= MIN_N ? `${negWinRate}% beat typical` : 'too few to judge'} (n = ${negEvaluated})`;
          shockSubtext = `Today ${zTxt}. After past ≤−1.5σ outflow days this fund ${rec(negEvaluated, negWinRate, Number(negAvgRet))}.`;
        } else {
          shockStatLine = `Flow spikes in window: ${posShocks} inflow · ${negShocks} outflow`;
          shockSubtext = `Today's flow is normal (${zTxt}). After inflow spikes this fund ${rec(posEvaluated, posWinRate, Number(posAvgRet))}; after outflow spikes it ${rec(negEvaluated, negWinRate, Number(negAvgRet))}.`;
        }

        // SVG Distribution Gauge for Card 2 (shockMeterSvg)
        const smW = 260;
        const smH = 40;
        const smPadX = 8;
        const smPlotW = smW - smPadX * 2;
        const smBarY = 18;
        const smBarH = 6;
        const zToX = z => smPadX + Math.max(0, Math.min(1, (z + 3) / 6)) * smPlotW;
        const xNeg15 = zToX(-1.5);
        const xPos15 = zToX(1.5);
        const xZero = zToX(0);
        const curZX = zToX(latestZ);
        let zThemeColor = '#94a3b8';
        if (latestZ >= 1.5) zThemeColor = '#22d3ee';
        else if (latestZ <= -1.5) zThemeColor = '#fb7185';
        else if (latestZ >= 0.75) zThemeColor = '#38bdf8';
        else if (latestZ <= -0.75) zThemeColor = '#f59e0b';

        const curLabelX = Math.max(smPadX + 16, Math.min(smW - smPadX - 16, curZX));

        const shockMeterSvg = `<svg viewBox="0 0 ${smW} ${smH}" style="width:100%;height:40px;display:block" role="img" aria-label="Z-Score historical distribution position meter">
          <rect x="${smPadX}" y="${smBarY}" width="${smPlotW}" height="${smBarH}" rx="3" fill="rgba(255,255,255,0.05)"/>
          <rect x="${smPadX}" y="${smBarY}" width="${(xNeg15 - smPadX).toFixed(1)}" height="${smBarH}" rx="3" fill="rgba(251,113,133,0.22)"/>
          <rect x="${xNeg15.toFixed(1)}" y="${smBarY}" width="${(xPos15 - xNeg15).toFixed(1)}" height="${smBarH}" fill="rgba(255,255,255,0.03)"/>
          <rect x="${xPos15.toFixed(1)}" y="${smBarY}" width="${(smPadX + smPlotW - xPos15).toFixed(1)}" height="${smBarH}" rx="3" fill="rgba(34,211,238,0.22)"/>
          <line x1="${xNeg15.toFixed(1)}" y1="${smBarY - 2}" x2="${xNeg15.toFixed(1)}" y2="${smBarY + smBarH + 2}" stroke="rgba(251,113,133,0.5)" stroke-width="1"/>
          <line x1="${xZero.toFixed(1)}" y1="${smBarY - 3}" x2="${xZero.toFixed(1)}" y2="${smBarY + smBarH + 3}" stroke="rgba(255,255,255,0.3)" stroke-width="1.2"/>
          <line x1="${xPos15.toFixed(1)}" y1="${smBarY - 2}" x2="${xPos15.toFixed(1)}" y2="${smBarY + smBarH + 2}" stroke="rgba(34,211,238,0.5)" stroke-width="1"/>
          <text x="${xNeg15.toFixed(1)}" y="${smBarY - 5}" text-anchor="middle" fill="#fb7185" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">−1.5σ</text>
          <text x="${xZero.toFixed(1)}" y="${smBarY - 5}" text-anchor="middle" fill="rgba(255,255,255,0.4)" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">0σ</text>
          <text x="${xPos15.toFixed(1)}" y="${smBarY - 5}" text-anchor="middle" fill="#22d3ee" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">+1.5σ</text>
          <circle cx="${curZX.toFixed(1)}" cy="${(smBarY + smBarH / 2).toFixed(1)}" r="3.5" fill="${zThemeColor}"/>
          <circle cx="${curZX.toFixed(1)}" cy="${(smBarY + smBarH / 2).toFixed(1)}" r="6" fill="${zThemeColor}" opacity="0.25"/>
          <text x="${curLabelX.toFixed(1)}" y="${smBarY + smBarH + 12}" text-anchor="middle" fill="${zThemeColor}" font-family="ui-monospace, monospace" font-size="8" font-weight="700">${latestZ >= 0 ? '+' : ''}${latestZ.toFixed(2)}σ</text>
        </svg>`;

        // --- 3. 5D Velocity & Capital Sponsorship / Flow Thrust ---
        let ret5d = null;
        if (allMetricRows.length >= 6) {
          const pNow = finiteNumber(allMetricRows[allMetricRows.length - 1].nav);
          const p5Ago = finiteNumber(allMetricRows[allMetricRows.length - 6].nav);
          if (pNow !== null && p5Ago !== null && p5Ago > 0) {
            ret5d = (pNow - p5Ago) / p5Ago * 100;
          }
        }
        const flow5d = finiteNumber(item.flow_5d) ?? (allMetricRows[allMetricRows.length - 1]?.rollingSum5 ?? 0);

        let thrustBadge = 'NO NET FLOW';
        let thrustBadgeState = 'BALANCED';
        let thrustStatLine = '';
        let thrustSubtext = '';
        const isThrustActive = ret5d !== null && (Math.abs(ret5d) >= 1.0 || Math.abs(flow5d) >= 100000);

        if (ret5d !== null && ret5d >= 1.0 && flow5d > 0) {
          thrustBadge = 'UP WITH INFLOWS';
          thrustBadgeState = 'ACCUMULATION';
          thrustStatLine = `5D Move: +${ret5d.toFixed(2)}% · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price up and money coming in over the last 5 sessions.`;
        } else if (ret5d !== null && ret5d >= 1.0 && flow5d < 0) {
          thrustBadge = 'UP WITH OUTFLOWS';
          thrustBadgeState = 'DISTRIBUTION';
          thrustStatLine = `5D Move: +${ret5d.toFixed(2)}% · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price up while money left over the last 5 sessions.`;
        } else if (ret5d !== null && ret5d <= -1.0 && flow5d > 0) {
          thrustBadge = 'DOWN WITH INFLOWS';
          thrustBadgeState = 'ACCUMULATION';
          thrustStatLine = `5D Move: ${ret5d.toFixed(2)}% · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price down while money came in over the last 5 sessions: buyers stepping into the drop.`;
        } else if (ret5d !== null && ret5d <= -1.0 && flow5d < 0) {
          thrustBadge = 'DOWN WITH OUTFLOWS';
          thrustBadgeState = 'DISTRIBUTION';
          thrustStatLine = `5D Move: ${ret5d.toFixed(2)}% · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price down and money leaving over the last 5 sessions.`;
        } else if (flow5d > 0) {
          thrustBadge = 'FLAT, INFLOWS';
          thrustBadgeState = 'ACCUMULATION';
          thrustStatLine = `5D Move: ${ret5d !== null ? (ret5d >= 0 ? '+' : '') + ret5d.toFixed(2) + '%' : '0.00%'} · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price roughly flat while money came in over the last 5 sessions.`;
        } else if (flow5d < 0) {
          thrustBadge = 'FLAT, OUTFLOWS';
          thrustBadgeState = 'DISTRIBUTION';
          thrustStatLine = `5D Move: ${ret5d !== null ? (ret5d >= 0 ? '+' : '') + ret5d.toFixed(2) + '%' : '0.00%'} · 5D Flow: ${formatMoney(flow5d)}`;
          thrustSubtext = `Price roughly flat while money left over the last 5 sessions.`;
        } else {
          thrustBadge = 'NO NET FLOW';
          thrustBadgeState = 'BALANCED';
          thrustStatLine = `5D Move: ${ret5d !== null ? (ret5d >= 0 ? '+' : '') + ret5d.toFixed(2) + '%' : '0.00%'} · Flow Balanced`;
          thrustSubtext = `No net flow and little price change over the last 5 sessions.`;
        }

        // SVG Dual Comparison Meter for Card 3 (thrustMeterSvg)
        const tmW = 260;
        const tmH = 40;
        const tmPadX = 8;
        const tmPlotW = tmW - tmPadX * 2;
        const tmBarY = 18;
        const tmBarH = 6;
        const tmCenter = tmPadX + tmPlotW / 2;

        const rVal = ret5d !== null ? Math.max(-10, Math.min(10, ret5d)) : 0;
        const retRatio = rVal / 10;
        const f5Abs = Math.abs(flow5d);
        const maxHist5D = Math.max(1e6, ...allMetricRows.slice(-60).map(r => Math.abs(finiteNumber(r.rollingSum5) || 0)));
        const fRef = Math.max(1e6, maxHist5D);
        const flowRatio = Math.max(-1, Math.min(1, flow5d / fRef));
        const combinedThrust = (retRatio * 0.5) + (flowRatio * 0.5);
        const thrustW = Math.max(2, Math.abs(combinedThrust) * (tmPlotW / 2));
        const thrustX = combinedThrust >= 0 ? tmCenter : tmCenter - thrustW;
        const curThrustPinX = tmCenter + combinedThrust * (tmPlotW / 2);

        const isConvergent = (rVal > 0 && flow5d > 0) || (rVal < 0 && flow5d < 0);
        const tagText = Math.abs(rVal) < 0.5 && Math.abs(flow5d) < 1e5 ? 'NEUTRAL' : (isConvergent ? 'CONVERGENT' : 'DIVERGENT');
        const tagColor = tagText === 'CONVERGENT' ? '#34d399' : tagText === 'DIVERGENT' ? '#f59e0b' : '#94a3b8';
        const curThrustLabelX = Math.max(tmPadX + 24, Math.min(tmW - tmPadX - 24, curThrustPinX));

        const thrustMeterSvg = `<svg viewBox="0 0 ${tmW} ${tmH}" style="width:100%;height:40px;display:block" role="img" aria-label="5D Price Move and Flow Thrust comparison meter">
          <text x="${tmPadX}" y="${tmBarY - 5}" text-anchor="start" fill="#94a3b8" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">NAV 5D: ${ret5d != null ? (ret5d >= 0 ? '+' : '') + ret5d.toFixed(1) + '%' : '—'}</text>
          <text x="${tmCenter.toFixed(1)}" y="${tmBarY - 5}" text-anchor="middle" fill="rgba(255,255,255,0.4)" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">0%</text>
          <text x="${tmW - tmPadX}" y="${tmBarY - 5}" text-anchor="end" fill="#94a3b8" font-family="ui-monospace, monospace" font-size="7.5" font-weight="600">FLOW 5D: ${formatMoney(flow5d)}</text>
          <rect x="${tmPadX}" y="${tmBarY}" width="${tmPlotW}" height="${tmBarH}" rx="3" fill="rgba(255,255,255,0.05)"/>
          <line x1="${tmCenter.toFixed(1)}" y1="${tmBarY - 3}" x2="${tmCenter.toFixed(1)}" y2="${tmBarY + tmBarH + 3}" stroke="rgba(255,255,255,0.3)" stroke-width="1.2"/>
          <rect x="${thrustX.toFixed(1)}" y="${tmBarY}" width="${thrustW.toFixed(1)}" height="${tmBarH}" rx="2" fill="${tagColor}" opacity="0.85"/>
          <circle cx="${curThrustPinX.toFixed(1)}" cy="${(tmBarY + tmBarH / 2).toFixed(1)}" r="3.5" fill="${tagColor}"/>
          <circle cx="${curThrustPinX.toFixed(1)}" cy="${(tmBarY + tmBarH / 2).toFixed(1)}" r="6" fill="${tagColor}" opacity="0.25"/>
          <text x="${curThrustLabelX.toFixed(1)}" y="${tmBarY + tmBarH + 12}" text-anchor="middle" fill="${tagColor}" font-family="ui-monospace, monospace" font-size="8" font-weight="700">${tagText} · ${ret5d != null ? (ret5d >= 0 ? '+' : '') + ret5d.toFixed(2) + '%' : ''}</text>
        </svg>`;

        return {
          rangePct,
          rangeBadge,
          rangeState,
          rangeDesc,
          rangeSparklineSvg,
          minP: prices20.length >= 2 ? minP : null,
          maxP: prices20.length >= 2 ? maxP : null,
          curP: prices20.length >= 2 ? curP : null,
          shockBadge,
          shockBadgeState,
          shockStatLine,
          shockSubtext,
          shockMeterSvg,
          thrustBadge,
          thrustBadgeState,
          thrustStatLine,
          thrustSubtext,
          thrustMeterSvg,
          isShockActiveToday,
          isThrustActive
        };
      },

      get flowCategoryHeatmapRows() {
        const rows = this.flowCategoryMatrixRows;
        if (!rows.length) return [];
        const max1d = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.flow_1d) || 0)));
        const max5d = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.flow_5d) || 0)));
        const max20d = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.flow_20d) || 0)));
        const max60d = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.flow_60d) || 0)));
        const maxYtd = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.flow_ytd) || 0)));
        const maxCum = Math.max(1, ...rows.map(r => Math.abs(finiteNumber(r.cumulative) || 0)));

        const heatStyle = (val, maxCol) => {
          const v = finiteNumber(val) || 0;
          if (Math.abs(v) < 1000) return 'background: transparent; color: #64748b; text-align: right;';
          const ratio = Math.min(1, Math.abs(v) / (maxCol || 1));
          const alpha = 0.05 + ratio * 0.22;
          if (v > 0) {
            return `background: rgba(52, 211, 153, ${alpha.toFixed(2)}); color: #34d399; font-weight: ${ratio > 0.4 ? '600' : '500'}; text-align: right;`;
          }
          return `background: rgba(251, 113, 133, ${alpha.toFixed(2)}); color: #fb7185; font-weight: ${ratio > 0.4 ? '600' : '500'}; text-align: right;`;
        };

        return rows.map(r => ({
          ...r,
          style1d: heatStyle(r.flow_1d, max1d),
          style5d: heatStyle(r.flow_5d, max5d),
          style20d: heatStyle(r.flow_20d, max20d),
          style60d: heatStyle(r.flow_60d, max60d),
          styleYtd: heatStyle(r.flow_ytd, maxYtd),
          styleCum: heatStyle(r.cumulative, maxCum)
        }));
      },

      get flowCategoryUniverseTotals() {
        const rows = this.flowCategoryMatrixRows;
        if (!rows.length) return null;
        let count = 0, aum_m = 0, flow_1d = 0, flow_5d = 0, flow_20d = 0, flow_60d = 0, flow_ytd = 0, cumulative = 0, zSum = 0, accumulation = 0, distribution = 0;
        for (const r of rows) {
          count += r.count;
          aum_m += r.aum_m;
          flow_1d += r.flow_1d;
          flow_5d += r.flow_5d;
          flow_20d += r.flow_20d;
          flow_60d += r.flow_60d;
          flow_ytd += r.flow_ytd;
          cumulative += r.cumulative;
          zSum += r.zSum;
          accumulation += r.accumulation;
          distribution += r.distribution;
        }
        return {
          count,
          aum_m,
          flow_1d,
          flow_5d,
          flow_20d,
          flow_60d,
          flow_ytd,
          cumulative,
          avgZ: count ? zSum / count : 0,
          accumulation,
          distribution
        };
      },

      get flowOutlierCards() {
        const items = this.flowPrimaryInstruments.slice();
        if (!items.length) return [];
        const candidates = items.filter(it => {
          const z = Math.abs(effectiveZScore(it));
          const f1 = Math.abs(effective1dFlow(it));
          const aum = finiteNumber(it.aum_m) || 0;
          const pctAum = aum > 0 ? (f1 / (aum * 1e6)) * 100 : 0;
          return (z >= 1.5 && (f1 >= 500000 || pctAum >= 1.0)) || z >= 2.5;
        });
        const pool = candidates.length >= 6 ? candidates : items;
        pool.sort((a, b) => {
          const za = Math.abs(effectiveZScore(a));
          const zb = Math.abs(effectiveZScore(b));
          const fa = Math.abs(effective1dFlow(a));
          const fb = Math.abs(effective1dFlow(b));
          const scoreA = za * 1.5 + Math.log10(Math.max(1000, fa));
          const scoreB = zb * 1.5 + Math.log10(Math.max(1000, fb));
          return scoreB - scoreA;
        });
        return pool.slice(0, 6).map(item => {
          const z = effectiveZScore(item);
          const f1 = effective1dFlow(item);
          const f20 = finiteNumber(item.flow_20d) ?? 0;
          const aumVal = finiteNumber(item.aum_m) || 0;
          const flowPctAum = (aumVal > 0 && f1 !== null) ? ((f1 / (aumVal * 1e6)) * 100) : null;
          return {
            ticker: item.ticker,
            fund_name: item.fund_name,
            underlying: item.underlying || item.fund_name,
            leverage: String(item.leverage || '+2x').toLowerCase(),
            issuer: item.issuer || '',
            flow1d: f1,
            flow20d: f20,
            flowPctAum,
            zscore: z,
            shockType: f1 > 0 ? 'INFLOW SHOCK' : f1 < 0 ? 'OUTFLOW SHOCK' : 'FLAT FLOW',
            badgeState: f1 > 0 ? 'ACCUMULATION' : f1 < 0 ? 'DISTRIBUTION' : 'BALANCED',
            regime: item.regime || 'BALANCED',
            aum_m: aumVal,
            sparklineSvg: miniFlowSparklineSvg(item.sparkline_20d || [], 86, 20)
          };
        });
      },

      get flowPeerTitle() {
        const current = this.flowSelectedInstrument;
        if (!current) return 'Peer Flow Comparison';
        const cleanU = String(current.underlying || '').replace(/\s*\([^)]*\)\s*$/, '').trim() || current.ticker;
        return `${cleanU} & Category Peers`;
      },

      get flowPeerSubtitle() {
        const current = this.flowSelectedInstrument;
        if (!current) return 'Click any peer instrument to switch the studio to its historical series.';
        const cleanU = String(current.underlying || '').replace(/\s*\([^)]*\)\s*$/, '').trim() || current.ticker;
        return `Direct ${cleanU} pairs and top tactical category instruments ranked by flow momentum.`;
      },

      get flowPeerComparisonRows() {
        const current = this.flowSelectedInstrument;
        if (!current) return [];
        const items = this.flowPrimaryInstruments;
        const normU = raw => String(raw || '').trim().replace(/\s*\([^)]*\)\s*$/, '').trim().toUpperCase();
        const targetUnderlying = normU(current.underlying);

        // 1. Direct peers sharing the underlying target (e.g. MSTR, TSLA, Semis, etc.)
        let directPeers = items.filter(item => normU(item.underlying) === targetUnderlying);
        directPeers.sort((a, b) => {
          if (a.ticker === current.ticker) return -1;
          if (b.ticker === current.ticker) return 1;
          return (finiteNumber(b.aum_m) || 0) - (finiteNumber(a.aum_m) || 0);
        });

        // 2. Category peers
        const directTickers = new Set(directPeers.map(p => p.ticker));
        let categoryPeers = items
          .filter(item => item.category === current.category && !directTickers.has(item.ticker) && ((item.flow_20d !== 0 && item.flow_20d !== null) || (effective1dFlow(item) !== 0) || (item.aum_m > 0)))
          .sort((a, b) => Math.abs(effectiveZScore(b)) - Math.abs(effectiveZScore(a)));

        let selectedPool = [];
        if (this.flowPeerFilter === 'direct') {
          selectedPool = directPeers;
        } else if (this.flowPeerFilter === 'cat') {
          selectedPool = [current, ...categoryPeers];
        } else {
          selectedPool = [...directPeers, ...categoryPeers];
        }

        return selectedPool.slice(0, 16).map(item => {
          const isDirect = normU(item.underlying) === targetUnderlying;
          const cleanUnderlying = String(item.underlying || '').replace(/\s*\([^)]*\)\s*$/, '').trim() || item.ticker;
          const aumVal = finiteNumber(item.aum_m) || 0;
          const f1 = effective1dFlowOrNull(item);
          const z1 = item.flow_reversal ? 0 : finiteNumber(item.flow_zscore);
          const flowPctAum = (aumVal > 0 && f1 !== null) ? (f1 / (aumVal * 1e6)) * 100 : null;
          return {
            ...item,
            latest_flow: f1,
            flow_zscore: z1,
            isDirect,
            cleanUnderlying,
            flow_pct_aum: flowPctAum,
            sparklineSvg: miniFlowSparklineSvg(item.sparkline_20d || [], 88, 22)
          };
        });
      },

      get flowScannerRows() {
        const query = this.flowSearchQuery.trim().toUpperCase();
        const rows = [];
        for (const item of this.flowAllEntries) {
          if (this.flowTierFilter === 'featured' && !item.featured) continue;
          if (this.flowCategoryFilter !== 'all' && item.category !== this.flowCategoryFilter) continue;
          if (this.flowScannerRegime !== 'all' && item.regime !== this.flowScannerRegime) continue;
          const lev = finiteNumber(item.leverage_value) || 0;
          if (this.flowScannerDirection === 'bull' && lev < 0) continue;
          if (this.flowScannerDirection === 'bear' && lev >= 0) continue;
          if (query) {
            const haystack = [item.ticker, item.fund_name, item.underlying, item.issuer, item.leverage]
              .filter(Boolean)
              .join(' ')
              .toUpperCase();
            if (!haystack.includes(query)) continue;
          }
          const aumVal = finiteNumber(item.aum_m) || 0;
          const f1Val = effective1dFlowOrNull(item);
          const flow_pct_aum = (aumVal > 0 && f1Val !== null) ? ((f1Val / (aumVal * 1e6)) * 100) : null;
          const lq = this.flowLiveQuotes?.[item.ticker] || null;
          rows.push({
            ...item,
            flow_pct_aum,
            livePrice: lq ? finiteNumber(lq.price) : null,
            liveChgPct: lq ? finiteNumber(lq.chgPct) : null,
            liveVol: lq ? finiteNumber(lq.vol) : null,
            liveRvol: lq ? finiteNumber(lq.rvol) : null,
            liveSession: lq ? (lq.session || this.flowLiveQuotesSession || '') : '',
            liveExtPrice: lq ? finiteNumber(lq.extPrice) : null,
            liveExtChgPct: lq ? finiteNumber(lq.extChgPct) : null,
            liveExtSession: lq ? (lq.extSession || '') : '',
            sparklineSvg: miniFlowSparklineSvg(item.sparkline_20d || [], 76, 18)
          });
        }
        const key = this.flowScannerSort;
        const dir = this.flowScannerAsc ? 1 : -1;
        rows.sort((a, b) => {
          let va = 0;
          let vb = 0;
          if (key === 'ticker') return dir * a.ticker.localeCompare(b.ticker);
          if (key === 'live_price' || key === 'live_chg_pct' || key === 'live_vol') {
            const prop = key === 'live_price' ? 'livePrice' : (key === 'live_chg_pct' ? 'liveChgPct' : 'liveVol');
            const na = finiteNumber(a[prop]);
            const nb = finiteNumber(b[prop]);
            if (na === null && nb === null) return a.ticker.localeCompare(b.ticker);
            if (na === null) return 1;
            if (nb === null) return -1;
            if (na === nb) return a.ticker.localeCompare(b.ticker);
            return dir * (na - nb);
          }
          const z1 = it => effectiveZScore(it);
          if (key === 'abs_z') {
            va = Math.abs(z1(a));
            vb = Math.abs(z1(b));
          } else if (key === 'zscore') {
            va = z1(a);
            vb = z1(b);
          } else if (key === 'flow_1d') {
            va = effective1dFlow(a);
            vb = effective1dFlow(b);
          } else if (key === 'flow_pct_aum') {
            va = finiteNumber(a.flow_pct_aum) || 0;
            vb = finiteNumber(b.flow_pct_aum) || 0;
          } else if (key === 'flow_5d') {
            va = finiteNumber(a.flow_5d) || 0;
            vb = finiteNumber(b.flow_5d) || 0;
          } else if (key === 'flow_20d') {
            va = finiteNumber(a.flow_20d) || 0;
            vb = finiteNumber(b.flow_20d) || 0;
          } else if (key === 'flow_60d') {
            va = finiteNumber(a.flow_60d) || 0;
            vb = finiteNumber(b.flow_60d) || 0;
          } else if (key === 'flow_ytd') {
            va = finiteNumber(a.flow_ytd) || 0;
            vb = finiteNumber(b.flow_ytd) || 0;
          } else if (key === 'cumulative') {
            va = finiteNumber(a.latest_cumulative_flow) || 0;
            vb = finiteNumber(b.latest_cumulative_flow) || 0;
          } else if (key === 'pressure') {
            va = finiteNumber(a.pressure) || 0;
            vb = finiteNumber(b.pressure) || 0;
          } else if (key === 'nav_20d') {
            va = finiteNumber(a.nav_return_20d_pct) || 0;
            vb = finiteNumber(b.nav_return_20d_pct) || 0;
          } else if (key === 'aum') {
            va = finiteNumber(a.aum_m) || 0;
            vb = finiteNumber(b.aum_m) || 0;
          }
          if (va === vb) return a.ticker.localeCompare(b.ticker);
          return dir * (va - vb);
        });
        return rows;
      },

      get flowCategoryMatrixRows() {
        const groups = {};
        for (const item of this.flowPrimaryInstruments) {
          const cat = item.category || 'Uncategorized';
          if (!groups[cat]) {
            groups[cat] = {
              category: cat,
              shortName: shortCategoryName(cat),
              count: 0,
              aum_m: 0,
              flow_1d: 0,
              flow_5d: 0,
              flow_20d: 0,
              flow_60d: 0,
              flow_ytd: 0,
              cumulative: 0,
              zSum: 0,
              pressureSum: 0,
              accumulation: 0,
              distribution: 0,
              topTicker: item.ticker,
              topFlow20d: -Infinity
            };
          }
          const g = groups[cat];
          const f20 = finiteNumber(item.flow_20d) || 0;
          g.count += 1;
          g.aum_m += finiteNumber(item.aum_m) || 0;
          g.flow_1d += effective1dFlow(item);
          g.flow_5d += finiteNumber(item.flow_5d) || 0;
          g.flow_20d += f20;
          g.flow_60d += finiteNumber(item.flow_60d) || 0;
          g.flow_ytd += finiteNumber(item.flow_ytd) || 0;
          g.cumulative += finiteNumber(item.latest_cumulative_flow) || 0;
          g.zSum += effectiveZScore(item);
          g.pressureSum += finiteNumber(item.pressure) || 0;
          if (item.regime === 'ACCUMULATION') g.accumulation += 1;
          if (item.regime === 'DISTRIBUTION') g.distribution += 1;
          if (Math.abs(f20) > g.topFlow20d) {
            g.topFlow20d = Math.abs(f20);
            g.topTicker = item.ticker;
            g.topFlow20dVal = f20;
          }
        }
        return Object.values(groups)
          .sort((a, b) => a.category.localeCompare(b.category))
          .map(g => ({
            ...g,
            avgZ: g.count ? g.zSum / g.count : 0,
            avgPressure: g.count ? g.pressureSum / g.count : 0
          }));
      },

      get _flowAllBattleRows() {
        const byUnderlying = {};
        for (const item of this.flowPrimaryInstruments) {
          const rawU = String(item.underlying || '').trim();
          if (!rawU) continue;
          let u = rawU.replace(/\s*\([^)]*\)\s*$/, '').trim();
          if (u === 'Palantir Technologies') u = 'Palantir';
          if (u === 'Coinbase Global') u = 'Coinbase';
          if (u === 'S&P 500 VIX') u = 'Volatility (VIX)';

          if (!byUnderlying[u]) {
            byUnderlying[u] = {
              underlying: u,
              underlying_id: item.underlying_id || (QuantCore && typeof QuantCore.canonicalUnderlyingId === 'function' ? QuantCore.canonicalUnderlyingId(item.underlying, item.ticker) : u.toUpperCase()),
              tickers: [],
              bullTickers: [],
              bearTickers: [],
              bullFlow20d: 0,
              bearFlow20d: 0,
              bullFlow1d: 0,
              bearFlow1d: 0,
              totalFlow1d: 0,
              totalFlow20d: 0,
              totalAumM: 0,
              maxAbsZ: 0,
              leadTicker: item.ticker
            };
          }
          const entry = byUnderlying[u];
          const f1 = effective1dFlow(item);
          const f20 = finiteNumber(item.flow_20d) || 0;
          const lev = finiteNumber(item.leverage_value) || 0;
          const z = Math.abs(effectiveZScore(item));
          entry.tickers.push(item.ticker);
          if (lev < 0) {
            entry.bearTickers.push(item.ticker);
            entry.bearFlow20d += f20;
            entry.bearFlow1d += f1;
          } else {
            entry.bullTickers.push(item.ticker);
            entry.bullFlow20d += f20;
            entry.bullFlow1d += f1;
          }
          entry.totalFlow1d += f1;
          entry.totalFlow20d += f20;
          entry.totalAumM += finiteNumber(item.aum_m) || 0;
          if (z >= entry.maxAbsZ) entry.maxAbsZ = z;
          if (Math.abs(f20) >= (entry.leadAbsFlow20d || 0)) {
            entry.leadAbsFlow20d = Math.abs(f20);
            entry.leadTicker = item.ticker;
          }
        }

        return Object.values(byUnderlying).map(row => {
          const bullishForce = Math.max(0, row.bullFlow20d) + Math.max(0, -row.bearFlow20d);
          const bearishForce = Math.max(0, -row.bullFlow20d) + Math.max(0, row.bearFlow20d);
          const totalForce = bullishForce + bearishForce;
          const bullSharePct = totalForce > 0 ? Math.round((bullishForce / totalForce) * 100) : 50;
          const bearSharePct = 100 - bullSharePct;
          // Money into bear funds is a bearish bet, so positioning nets it out.
          const netBull20d = row.bullFlow20d - row.bearFlow20d;
          const bullLeads = Math.abs(row.bullFlow20d) >= Math.abs(row.bearFlow20d);  // which side's flow drives the label
          let biasState = 'BALANCED';
          let biasLabel = 'Mixed';
          if (totalForce > 0 && bullSharePct >= 65) {
            biasState = 'ACCUMULATION';
            biasLabel = bullLeads ? 'Buying bulls' : 'Selling bears';
          } else if (totalForce > 0 && bullSharePct <= 35) {
            biasState = 'DISTRIBUTION';
            biasLabel = bullLeads ? 'Selling bulls' : 'Buying bears';
          }
          return {
            ...row,
            bullSharePct,
            bearSharePct,
            netBull20d,
            biasState,
            biasLabel
          };
        });
      },

      get flowBattleCounts() {
        const all = this._flowAllBattleRows;
        const paired = all.filter(r => r.bullTickers.length > 0 && r.bearTickers.length > 0).length;
        const major = all.filter(r => r.tickers.length >= 2 || r.totalAumM >= 250).length;
        return { paired, major };
      },

      get flowUnderlyingBattleRows() {
        const mode = this.flowBattleMode || 'paired';
        const allRows = this._flowAllBattleRows;
        if (mode === 'paired') {
          return allRows
            .filter(r => r.bullTickers.length > 0 && r.bearTickers.length > 0)
            .sort((a, b) => b.totalAumM - a.totalAumM);
        }
        return allRows
          .filter(r => r.tickers.length >= 2 || r.totalAumM >= 250)
          .sort((a, b) => b.totalAumM - a.totalAumM)
          .slice(0, 20);
      },

      setFlowScannerSort(column) {
        if (this.flowScannerSort === column) {
          this.flowScannerAsc = !this.flowScannerAsc;
        } else {
          this.flowScannerSort = column;
          this.flowScannerAsc = column === 'ticker';
        }
      },

      get flowStatusForTicker() {
        return ticker => {
          const item = this._flowEntryMap[String(ticker || '').toUpperCase()];
          if (!item) return 'unavailable';
          const resolved = this.flowResolvedStates[item.ticker];
          if (resolved) return resolved;
          return statusFromManifest(this.flowManifest, this.flowManifest?.etfs?.[item.ticker]);
        };
      },

      get flowStatusLabelForTicker() {
        return ticker => statusLabel(this.flowStatusForTicker(ticker));
      },

      get flowSearchResults() {
        const query = this.flowSearchQuery.trim().toUpperCase();
        const results = [];
        for (const item of this.flowAllEntries) {
          if (this.flowTierFilter === 'featured' && !item.featured) continue;
          if (this.flowCategoryFilter !== 'all' && item.category !== this.flowCategoryFilter) continue;
          const state = this.flowStatusForTicker(item.ticker);
          if (this.flowStatusFilter !== 'all' && state !== this.flowStatusFilter) continue;
          if (query) {
            const haystack = [
              item.ticker,
              item.fund_name,
              item.underlying,
              item.underlying_name,
              item.issuer,
              item.category,
              item.trackinsight_key,
              item.leverage
            ]
              .filter(Boolean)
              .join(' ')
              .toUpperCase();
            if (!haystack.includes(query)) continue;
          }
          let score = item.featured ? 100 : 0;
          if (item.ticker === query) score += 2000;
          else if (item.ticker.startsWith(query)) score += 800;
          else if ((item.underlying || '').toUpperCase().startsWith(query)) score += 300;
          else if ((item.fund_name || '').toUpperCase().startsWith(query)) score += 200;
          results.push({ item, state, score });
        }
        results.sort((left, right) => right.score - left.score || left.item.ticker.localeCompare(right.item.ticker));
        return results;
      },

      get flowSelectedStateLabel() {
        return statusLabel(this.flowDataState);
      },

      get flowSourceStatusLabel() {
        if (this.flowCatalogError) return 'Catalog unavailable';
        if (this.flowManifestError) return 'Coverage manifest unavailable';
        const manifest = this.flowManifest;
        if (!manifest) return 'Coverage pending';
        if (manifest.complete === true && manifest.status === 'complete') return 'Complete historical dataset';
        if (manifest.status === 'stale' || manifest.fresh === false) return 'Stale dataset';
        return 'Incomplete dataset';
      },

      get flowLiveQuotesCount() {
        return Object.keys(this.flowLiveQuotes || {}).length;
      },

      get flowSelectedLiveQuote() {
        return this.flowLiveQuotes?.[this.flowTicker] || null;
      },

      flowLiveSessionBadge(quote) {
        return formatLiveSessionLabel(quote?.extSession || quote?.session || this.flowLiveQuotesSession) || 'Live';
      },

      get flowLiveTapeStatusLabel() {
        if (this.flowLiveQuotesLoading && !this.flowLiveQuotesCount) return 'Syncing…';
        if (this.flowLiveQuotesCount > 0) {
          const sess = formatLiveSessionLabel(this.flowLiveQuotesSession) || 'Live';
          const clock = formatEtClock(this.flowLiveQuotesUpdatedAt);
          return clock ? `${sess} · ${clock}` : sess;
        }
        return 'Static EOD fallback';
      },

      async refreshLiveQuotes(options = {}) {
        if (this.flowDestroyed) return null;
        if (this._liveQuotesAbort) {
          this._liveQuotesAbort.abort();
          this._liveQuotesAbort = null;
        }
        const controller = typeof AbortController !== 'undefined' ? new AbortController() : null;
        this._liveQuotesAbort = controller;
        if (options.force) this.flowLiveQuotesLoading = true;
        try {
          const res = await fetchLiveQuotesPayload({
            force: Boolean(options.force),
            signal: controller ? controller.signal : undefined
          }).catch(() => null);
          if (this.flowDestroyed) return null;
          if (res && res.payload) {
            this.flowLiveQuotesPayload = res.payload;
            this.flowLiveQuotes = normalizeLiveQuotesMap(res.payload);
            this.flowLiveQuotesUpdatedAt = res.payload.updated_utc || res.payload.updated_at || res.payload.timestamp || '';
            this.flowLiveQuotesSession = res.payload.session || '';
            this.flowLiveQuotesSource = res.source || '';
            if (typeof VolumeStudies !== 'undefined' && typeof VolumeStudies.setLiveQuotes === 'function') {
              VolumeStudies.setLiveQuotes(res.payload);
            }
            if (typeof MACDStrategy !== 'undefined' && typeof MACDStrategy.setLiveQuotes === 'function') {
              MACDStrategy.setLiveQuotes(res.payload);
            }
            return res.payload;
          }
          return null;
        } catch (_) {
          return null;
        } finally {
          if (this._liveQuotesAbort === controller) this._liveQuotesAbort = null;
          this.flowLiveQuotesLoading = false;
        }
      },

      get flowCoverage() {
        const primary = this.flowPrimaryInstruments;
        const entries = this.flowManifest?.etfs && typeof this.flowManifest.etfs === 'object' ? this.flowManifest.etfs : {};
        const covered = primary.filter(item => {
          const entry = entries[item.ticker];
          return entry && Number(entry.records || 0) > 0;
        });
        const sourceDates = covered
          .map(item => String(entries[item.ticker].source_asof || entries[item.ticker].asof || ''))
          .filter(Boolean)
          .sort();
        return {
          covered: covered.length,
          primary: primary.length,
          pending: Math.max(0, primary.length - covered.length),
          manifestFiles: integerValue(this.flowManifest?.counts?.files) ?? null,
          generated: this.flowManifest?.source_asof || null,
          sourceAsOf: this.flowManifest?.source_asof || (sourceDates.length ? sourceDates[sourceDates.length - 1] : null)
        };
      },

      get flowRangeCount() {
        return Math.max(0, this.flowEndIndex - this.flowStartIndex + 1);
      },

      get flowMaxRecordIndex() {
        return Math.max(0, (this.flowData?.records?.length || 0) - 1);
      },

      get flowRangeStartDate() {
        return this.flowData?.records?.[this.flowStartIndex]?.date || '';
      },

      get flowRangeEndDate() {
        return this.flowData?.records?.[this.flowEndIndex]?.date || '';
      },

      get flowWindowMetrics() {
        const records = this.flowData?.records || [];
        const ticker = this.flowTicker;
        if (!this.flowVolumeCache && typeof require === 'function') {
          try {
            const h = require('./data/flows/etf_history.json');
            if (h && h.history) {
              const series = {};
              for (const [k, bars] of Object.entries(h.history)) {
                if (Array.isArray(bars)) {
                  const vm = {};
                  for (const b of bars) {
                    if (b.d && b.v !== undefined) vm[b.d] = b.v;
                  }
                  series[k] = vm;
                }
              }
              this.flowVolumeCache = { series };
            }
          } catch (_) {
            try {
              const h = require('./docs/data/flows/etf_history.json');
              if (h && h.history) {
                const series = {};
                for (const [k, bars] of Object.entries(h.history)) {
                  if (Array.isArray(bars)) {
                    const vm = {};
                    for (const b of bars) {
                      if (b.d && b.v !== undefined) vm[b.d] = b.v;
                    }
                    series[k] = vm;
                  }
                }
                this.flowVolumeCache = { series };
              }
            } catch (__) {
              try {
                this.flowVolumeCache = require('./data/flows/volume.json');
              } catch (___) {
                try {
                  this.flowVolumeCache = require('./docs/data/flows/volume.json');
                } catch (____) {}
              }
            }
          }
        }
        const volMap = this.flowVolumeCache?.series?.[ticker] || null;
        const key = `${ticker || 'none'}:${this.flowData?.revision || 'none'}:${this.flowStartIndex}:${this.flowEndIndex}:${mapSignature(volMap)}`;
        if (this._flowMetricCacheKey === key && this._flowMetricCache) return this._flowMetricCache;
        const rows = cachedFlowMetricRows(`${ticker || 'none'}:${this.flowData?.revision || 'none'}`, records, volMap, null);
        const metrics = selectWindowMetrics(rows, this.flowStartIndex, this.flowEndIndex);
        this._flowMetricCacheKey = key;
        this._flowMetricCache = metrics;
        return metrics;
      },

      get flowSelectedRows() {
        return this.flowWindowMetrics.selected;
      },

      get flowKpis() {
        const selected = this.flowSelectedRows;
        if (!selected.length) {
          return {
            latest: null,
            trailingTwenty: null,
            cumulative: null,
            percentile: null,
            zScore: null,
            coverage: '0 of 0 sessions'
          };
        }
        const latest = selected[selected.length - 1];
        const trailing = selected.slice(-20);
        const trailingComplete = trailing.length === 20 && trailing.every(row => row.flow !== null);
        return {
          latest: latest.flow,
          latestDate: latest.date,
          trailingTwenty: trailingComplete ? trailing.reduce((sum, row) => sum + row.flow, 0) : null,
          cumulative: latest.selectedCumulative,
          percentile: latest.percentile10,
          zScore: this.flowActiveZScore(latest),
          coverage: `${this.flowWindowMetrics.numericSelected} of ${selected.length} sessions with numeric flow`
        };
      },

      get flowPriceAvailable() {
        const values = this.flowSelectedRows.map(row => row.nav).filter(Number.isFinite);
        const flows = this.flowSelectedRows.map(row => row.flow).filter(Number.isFinite);
        return values.length >= 2 && flows.length >= 1;
      },

      get flowChartWidth() {
        const viewport = finiteNumber(this.flowViewportWidth) || 1000;
        const fromViewport = Math.max(280, Math.min(1180, Math.round(viewport - 48)));
        // Draw at the real container width when it is narrower (phones), so charts neither
        // overflow their card nor get scaled down into unreadably small text.
        const host = finiteNumber(this.flowChartHostWidth);
        return host && host >= 200 ? Math.min(fromViewport, Math.round(host)) : fromViewport;
      },

      _flowMeasureChartHost() {
        if (typeof document === 'undefined') return;
        const el = [...document.querySelectorAll('.flow-research .flow-workbench-chart, .flow-research .flow-scatter-svg-wrap')]
          .find(node => node.offsetParent && node.clientWidth > 0);
        if (!el) return;
        const width = el.clientWidth;
        if (Math.abs(width - (this.flowChartHostWidth || 0)) > 1) this.flowChartHostWidth = width;
      },

      get flowDailyChartSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        const height = width < 500 ? 285 : 330;
        if (rows.length < 2) return emptyChart(width, height, 'Select at least two source observations.');
        const frame = chartFrame({ records: rows, width, height, padding: { left: width < 500 ? 54 : 68, right: 18, top: 24, bottom: 34 } });
        const values = rows.flatMap(row => [finiteNumber(row.flow), finiteNumber(row.rollingMean20)]).filter(value => value !== null);
        if (!values.length) return emptyChart(width, height, 'Daily net flow is unavailable for this window.');
        const maximum = Math.max(1, ...values.map(value => Math.abs(value))) * 1.08;
        const yScale = value => frame.padding.top + frame.chartHeight / 2 - value / maximum * frame.chartHeight / 2;
        const zeroY = yScale(0);
        const slot = frame.chartWidth / Math.max(1, rows.length);
        const barWidth = Math.max(0.8, Math.min(11, slot * 0.72));
        let bars = '';
        rows.forEach((row, index) => {
          const flow = finiteNumber(row.flow);
          if (flow === null) return;
          const center = frame.xScale(index);
          const x = center - barWidth / 2;
          const y = yScale(flow);
          const barHeight = Math.max(1.4, Math.abs(y - zeroY));
          const top = flow >= 0 ? y : zeroY;
          const fill = flow === 0 ? COLORS.neutral : flow > 0 ? COLORS.positive : COLORS.negative;
          bars += `<rect x="${x.toFixed(1)}" y="${top.toFixed(1)}" width="${barWidth.toFixed(1)}" height="${barHeight.toFixed(1)}" rx="0.6" fill="${fill}" opacity="0.88"/>`;
        });
        const meanPoints = rows.map((row, index) => ({ x: frame.xScale(index), y: finiteScale(yScale, row.rollingMean20) }));
        const grid = [maximum, maximum / 2, 0, -maximum / 2, -maximum].map(value => {
          const y = yScale(value);
          const isZero = value === 0;
          const isOuter = Math.abs(value) === maximum;
          const dash = isZero ? '' : ' stroke-dasharray="3 3"';
          const label = (isZero || isOuter)
            ? `<text x="${frame.padding.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(axisNumber(value))}</text>`
            : '';
          return `<line x1="${frame.padding.left}" y1="${y.toFixed(1)}" x2="${width - frame.padding.right}" y2="${y.toFixed(1)}" stroke="${isZero ? COLORS.axis : COLORS.grid}" stroke-width="1"${dash}/>${label}`;
        }).join('');
        const description = `Daily ETF estimated net flow in US dollars for ${rows.length} selected sessions. Positive and negative bars diverge from a neutral zero line. A line shows the complete 20-observation rolling mean; incomplete windows are gaps.`;
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'main' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const hFlow = finiteNumber(hRow.flow);
          const hY = hFlow !== null ? yScale(hFlow) : zeroY;
          const items = [];
          if (hFlow !== null) {
            items.push({
              color: hFlow >= 0 ? COLORS.positive : COLORS.negative,
              label: 'Daily Flow',
              value: formatMoney(hFlow)
            });
          }
          const hMean = finiteNumber(hRow.rollingMean20);
          if (hMean !== null) {
            items.push({
              color: COLORS.cyan,
              label: '20D Mean',
              value: formatMoney(hMean)
            });
          }
          const hCum = finiteNumber(hRow.selectedCumulative);
          if (hCum !== null) {
            items.push({
              color: (hCum || 0) >= 0 ? '#38bdf8' : '#fb7185',
              label: 'Cumulative',
              value: formatMoney(hCum)
            });
          }
          const hZ = finiteNumber(hRow.priorOnlyZScore);
          if (hZ !== null) {
            items.push({
              color: hZ >= 1.5 ? COLORS.cyan : hZ <= -1.5 ? COLORS.warning : '#94a3b8',
              label: 'Z-Score',
              value: `${hZ >= 0 ? '+' : ''}${hZ.toFixed(2)}σ`
            });
          }
          const hNav = finiteNumber(hRow.nav);
          if (this.flowPriceEnabled && hNav !== null) {
            items.push({
              color: '#a78bfa',
              label: 'NAV / Price',
              value: formatPrice(hNav)
            });
          }
          overlay = chartHoverOverlay(frame, rows, this.flowHoverIndex, hY, null, items);
        }
        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${frame.padding.left}" data-pad-right="${frame.padding.right}" data-chart-width="${width}" role="img" aria-labelledby="flow-daily-title flow-daily-desc"><title id="flow-daily-title">Daily ETF estimated net flow</title><desc id="flow-daily-desc">${escapeHtml(description)}</desc>${grid}${bars}<path d="${linePath(meanPoints)}" fill="none" stroke="${COLORS.cyan}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>${overlay}${frame.dateTicks}</svg>`;
      },

      get flowCumulativeChartSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        const height = width < 500 ? 265 : 310;
        if (rows.length < 2) return emptyChart(width, height, 'Select at least two source observations.');
        const frame = chartFrame({ records: rows, width, height, padding: { left: width < 500 ? 58 : 72, right: 18, top: 22, bottom: 34 } });
        const values = rows.map(row => finiteNumber(row.selectedCumulative)).filter(value => value !== null);
        if (!values.length) return emptyChart(width, height, 'Selected-window cumulative flow is unavailable for this window.');
        const minimum = Math.min(0, ...values);
        const maximum = Math.max(0, ...values);
        const paddingValue = Math.max(1, (maximum - minimum) * 0.08);
        const low = minimum - paddingValue;
        const high = maximum + paddingValue;
        const yScale = value => frame.padding.top + (high - value) / (high - low) * frame.chartHeight;
        const zeroY = yScale(0);
        const linePoints = rows.map((row, index) => ({ x: frame.xScale(index), y: finiteScale(yScale, row.selectedCumulative) }));
        const area = areaPath(linePoints, zeroY);
        const grid = [high, 0, low].map(value => {
          const y = yScale(value);
          return `<line x1="${frame.padding.left}" y1="${y.toFixed(1)}" x2="${width - frame.padding.right}" y2="${y.toFixed(1)}" stroke="${value === 0 ? COLORS.axis : COLORS.grid}" stroke-width="1"/><text x="${frame.padding.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(axisNumber(value))}</text>`;
        }).join('');
        const last = rows[rows.length - 1];
        const lastY = finiteScale(yScale, last.selectedCumulative);
        const lastColor = (last.selectedCumulative || 0) >= 0 ? COLORS.cyan : COLORS.negative;
        const lastPoint = lastY === null ? '' : `<circle cx="${frame.xScale(rows.length - 1).toFixed(1)}" cy="${lastY.toFixed(1)}" r="3.5" fill="${lastColor}"/>`;
        const description = `Selected-window cumulative source-reported aggregate net flow, summed from a zero baseline before ${rows[0].date}. Missing daily values carry the prior cumulative value and are not converted to zero.`;
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'main' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const hVal = finiteNumber(hRow.selectedCumulative);
          const hY = hVal !== null ? yScale(hVal) : zeroY;
          const items = [];
          if (hVal !== null) {
            items.push({
              color: hVal >= 0 ? COLORS.cyan : COLORS.negative,
              label: 'Cumulative',
              value: formatMoney(hVal)
            });
          }
          const hFlow = finiteNumber(hRow.flow);
          if (hFlow !== null) {
            items.push({
              color: hFlow >= 0 ? COLORS.positive : COLORS.negative,
              label: 'Daily Flow',
              value: formatMoney(hFlow)
            });
          }
          const hMean = finiteNumber(hRow.rollingMean20);
          if (hMean !== null) {
            items.push({
              color: '#38bdf8',
              label: '20D Mean',
              value: formatMoney(hMean)
            });
          }
          const hNav = finiteNumber(hRow.nav);
          if (this.flowPriceEnabled && hNav !== null) {
            items.push({
              color: '#a78bfa',
              label: 'NAV / Price',
              value: formatPrice(hNav)
            });
          }
          overlay = chartHoverOverlay(frame, rows, this.flowHoverIndex, hY, null, items);
        }
        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${frame.padding.left}" data-pad-right="${frame.padding.right}" data-chart-width="${width}" role="img" aria-labelledby="flow-cumulative-title flow-cumulative-desc"><title id="flow-cumulative-title">Selected-window cumulative source-reported aggregate net flow</title><desc id="flow-cumulative-desc">${escapeHtml(description)}</desc><defs><linearGradient id="flow-cum-grad" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${COLORS.cyan}" stop-opacity="0.22"/><stop offset="100%" stop-color="${COLORS.cyan}" stop-opacity="0.0"/></linearGradient></defs>${grid}${area ? `<path d="${area}" fill="url(#flow-cum-grad)"/>` : ''}<path d="${linePath(linePoints)}" fill="none" stroke="${COLORS.cyan}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>${lastPoint}${overlay}${frame.dateTicks}</svg>`;
      },

      get flowPercentileChartSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        const height = width < 500 ? 270 : 310;
        if (rows.length < 2) return emptyChart(width, height, 'Select at least two source observations.');
        const frame = chartFrame({ records: rows, width, height, padding: { left: width < 500 ? 52 : 66, right: width < 500 ? 48 : 62, top: 22, bottom: 34 } });
        const flowValues = rows.map(row => finiteNumber(row.rollingSum10)).filter(value => value !== null);
        const percentiles = rows.map(row => finiteNumber(row.percentile10)).filter(value => value !== null);
        if (!flowValues.length || !percentiles.length) return emptyChart(width, height, 'A complete 10-observation flow/percentile window is unavailable for this window.');
        const maximum = Math.max(1, ...flowValues.map(value => Math.abs(value))) * 1.08;
        const yFlow = value => frame.padding.top + frame.chartHeight / 2 - value / maximum * frame.chartHeight / 2;
        const yPercentile = value => frame.padding.top + frame.chartHeight - value / 100 * frame.chartHeight;
        const zeroY = yFlow(0);
        const slot = frame.chartWidth / Math.max(1, rows.length);
        const barWidth = Math.max(0.8, Math.min(9, slot * 0.58));
        let bars = '';
        rows.forEach((row, index) => {
          const value = finiteNumber(row.rollingSum10);
          if (value === null) return;
          const center = frame.xScale(index);
          const y = yFlow(value);
          const top = value >= 0 ? y : zeroY;
          const barHeight = Math.max(1.2, Math.abs(y - zeroY));
          const fill = value === 0 ? COLORS.neutral : value > 0 ? COLORS.positive : COLORS.negative;
          bars += `<rect x="${(center - barWidth / 2).toFixed(1)}" y="${top.toFixed(1)}" width="${barWidth.toFixed(1)}" height="${barHeight.toFixed(1)}" fill="${fill}" opacity="0.65"/>`;
        });
        const percentilePoints = rows.map((row, index) => ({ x: frame.xScale(index), y: finiteScale(yPercentile, row.percentile10) }));
        const leftAxis = [maximum, 0, -maximum].map(value => {
          const y = yFlow(value);
          return `<text x="${frame.padding.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${COLORS.accent}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(axisNumber(value))}</text>`;
        }).join('');
        const rightAxis = [100, 50, 0].map(value => {
          const y = yPercentile(value);
          return `<line x1="${frame.padding.left}" y1="${y.toFixed(1)}" x2="${width - frame.padding.right}" y2="${y.toFixed(1)}" stroke="${COLORS.grid}" stroke-width="1"/><text x="${width - frame.padding.right + 7}" y="${(y + 4).toFixed(1)}" text-anchor="start" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${value}%</text>`;
        }).join('');
        const description = 'The left axis shows complete trailing 10-observation source-reported aggregate net flow in US dollars. The right axis shows the tie-aware empirical percentile of that flow against all complete 10-observation windows in available source history. Missing values remain gaps.';
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'main' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const hPct = finiteNumber(hRow.percentile10);
          const hY = hPct !== null ? yPercentile(hPct) : null;
          const items = [];
          if (hPct !== null) {
            items.push({
              color: COLORS.cyan,
              label: '10D Percentile',
              value: `${hPct.toFixed(0)}%`
            });
          }
          const hSum10 = finiteNumber(hRow.rollingSum10);
          if (hSum10 !== null) {
            items.push({
              color: (hSum10 || 0) >= 0 ? COLORS.positive : COLORS.negative,
              label: '10D Flow Sum',
              value: formatMoney(hSum10)
            });
          }
          const hFlow = finiteNumber(hRow.flow);
          if (hFlow !== null) {
            items.push({
              color: hFlow >= 0 ? COLORS.positive : COLORS.negative,
              label: 'Daily Flow',
              value: formatMoney(hFlow)
            });
          }
          overlay = chartHoverOverlay(frame, rows, this.flowHoverIndex, hY, null, items);
        }
        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${frame.padding.left}" data-pad-right="${frame.padding.right}" data-chart-width="${width}" role="img" aria-labelledby="flow-percentile-title flow-percentile-desc"><title id="flow-percentile-title">Ten-observation flow percentile</title><desc id="flow-percentile-desc">${escapeHtml(description)}</desc>${leftAxis}${rightAxis}${bars}<path d="${linePath(percentilePoints)}" fill="none" stroke="${COLORS.cyan}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>${overlay}${frame.dateTicks}</svg>`;
      },

      get flowIntensityChartSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        const height = width < 500 ? 270 : 310;
        if (rows.length < 2) return emptyChart(width, height, 'Select at least two source observations.');
        const frame = chartFrame({ records: rows, width, height, padding: { left: width < 500 ? 46 : 58, right: 18, top: 22, bottom: 34 } });
        const values = rows.map(row => finiteNumber(this.flowActiveZScore(row))).filter(value => value !== null);
        if (!values.length) return emptyChart(width, height, 'A prior-only z-score is unavailable for this window.');
        const extent = Math.max(3, ...values.map(value => Math.abs(value)));
        const maximum = Math.ceil(extent * 1.05 * 2) / 2;
        const yScale = value => frame.padding.top + frame.chartHeight / 2 - value / maximum * frame.chartHeight / 2;
        const zeroY = yScale(0);
        const yPos2 = yScale(2);
        const yNeg2 = yScale(-2);
        const zoneBg = `<rect x="${frame.padding.left}" y="${frame.padding.top}" width="${frame.chartWidth}" height="${Math.max(0, yPos2 - frame.padding.top).toFixed(1)}" fill="rgba(34,211,238,0.06)"/><rect x="${frame.padding.left}" y="${yNeg2.toFixed(1)}" width="${frame.chartWidth}" height="${Math.max(0, (frame.padding.top + frame.chartHeight) - yNeg2).toFixed(1)}" fill="rgba(251,113,133,0.06)"/>`;
        const slot = frame.chartWidth / Math.max(1, rows.length);
        const barWidth = Math.max(0.8, Math.min(9, slot * 0.62));
        let bars = '';
        rows.forEach((row, index) => {
          const value = finiteNumber(this.flowActiveZScore(row));
          if (value === null) return;
          const center = frame.xScale(index);
          const y = yScale(value);
          const top = value >= 0 ? y : zeroY;
          const barHeight = Math.max(1.2, Math.abs(y - zeroY));
          const fill = value === 0 ? COLORS.neutral : value >= 2 ? COLORS.cyan : value > 0 ? COLORS.positive : value <= -2 ? '#f43f5e' : COLORS.negative;
          bars += `<rect x="${(center - barWidth / 2).toFixed(1)}" y="${top.toFixed(1)}" width="${barWidth.toFixed(1)}" height="${barHeight.toFixed(1)}" fill="${fill}"/>`;
        });
        const grid = [maximum, 2, 0, -2, -maximum].filter((v, i, a) => a.indexOf(v) === i).map(value => {
          const y = yScale(value);
          const isThreshold = Math.abs(value) === 2;
          const stroke = value === 0 ? COLORS.axis : isThreshold ? 'rgba(34,211,238,0.22)' : COLORS.grid;
          const dash = isThreshold ? ' stroke-dasharray="3 3"' : '';
          return `<line x1="${frame.padding.left}" y1="${y.toFixed(1)}" x2="${width - frame.padding.right}" y2="${y.toFixed(1)}" stroke="${stroke}" stroke-width="1"${dash}/><text x="${frame.padding.left - 6}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${value > 0 ? '+' : ''}${value.toFixed(1)}</text>`;
        }).join('');
        const description = 'Prior-only z-score for daily ETF estimated net flow. Each value uses the preceding 30 available sessions and excludes the current observation from its mean and standard deviation. Missing values remain gaps.';
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'main' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const hZ = finiteNumber(this.flowActiveZScore(hRow));
          const hY = hZ !== null ? yScale(hZ) : zeroY;
          const items = [];
          if (hZ !== null) {
            items.push({
              color: hZ >= 1.5 ? COLORS.cyan : hZ <= -1.5 ? COLORS.negative : '#94a3b8',
              label: 'Flow Z-Score',
              value: `${hZ >= 0 ? '+' : ''}${hZ.toFixed(2)}σ`
            });
          }
          const hFlow = finiteNumber(hRow.flow);
          if (hFlow !== null) {
            items.push({
              color: hFlow >= 0 ? COLORS.positive : COLORS.negative,
              label: 'Daily Flow',
              value: formatMoney(hFlow)
            });
          }
          const hMean = finiteNumber(hRow.rollingMean20);
          if (hMean !== null) {
            items.push({
              color: '#38bdf8',
              label: '20D Mean',
              value: formatMoney(hMean)
            });
          }
          overlay = chartHoverOverlay(frame, rows, this.flowHoverIndex, hY, null, items);
        }
        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${frame.padding.left}" data-pad-right="${frame.padding.right}" data-chart-width="${width}" role="img" aria-labelledby="flow-intensity-title flow-intensity-desc"><title id="flow-intensity-title">Prior-only daily flow z-score</title><desc id="flow-intensity-desc">${escapeHtml(description)}</desc>${zoneBg}${grid}${bars}${overlay}${frame.dateTicks}</svg>`;
      },

      get flowPriceChartSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        const height = width < 500 ? 370 : 430;
        const prices = rows.map(row => finiteNumber(row.nav)).filter(value => value !== null);
        const flows = rows.map(row => finiteNumber(row.flow)).filter(value => value !== null);
        if (!this.flowPriceEnabled) return '';
        if (prices.length < 2 || !flows.length) return emptyChart(width, height, 'Price and flow are unavailable for this window.');

        const padLeft = width < 500 ? 54 : 68;
        const padRight = width < 500 ? 54 : 68;
        const padTop = 22;
        const padBottom = 34;
        const totalChartH = height - padTop - padBottom;
        const upperHeight = Math.round(totalChartH * 0.64);
        const lowerHeight = totalChartH - upperHeight - 24;
        const dividerY = padTop + upperHeight + 12;
        const lowerTop = padTop + upperHeight + 24;

        const frame = chartFrame({ records: rows, width, height, padding: { left: padLeft, right: padRight, top: padTop, bottom: padBottom } });

        const minimumPrice = Math.min(...prices);
        const maximumPrice = Math.max(...prices);
        const pricePadding = Math.max((maximumPrice - minimumPrice) * 0.08, maximumPrice * 0.005);
        const lowPrice = Math.max(0, minimumPrice - pricePadding);
        const highPrice = maximumPrice + pricePadding;

        const maximumFlow = Math.max(1, ...flows.map(value => Math.abs(value))) * 1.08;

        const yPrice = value => padTop + (highPrice - value) / (highPrice - lowPrice || 1) * upperHeight;
        const zeroFlowY = lowerTop + lowerHeight / 2;
        const yFlow = value => zeroFlowY - (value / maximumFlow) * (lowerHeight / 2);
        const yZ = z => zeroFlowY - (Math.max(-3, Math.min(3, z)) / 3.0) * (lowerHeight / 2);

        // Upper Pane: Regime tint bands in background
        let regimeBands = '';
        const slot = frame.chartWidth / Math.max(1, rows.length);
        rows.forEach((row, idx) => {
          const p = finiteNumber(row.nav);
          const x = frame.xScale(idx);
          if (idx >= 5 && row.nav !== null && rows[idx - 5]?.nav !== null) {
            const pDiff = row.nav - rows[idx - 5].nav;
            const flowSum = finiteNumber(row.rollingSum5) || 0;
            if (pDiff > 0 && flowSum < 0) {
              regimeBands += `<rect x="${(x - slot / 2).toFixed(1)}" y="${padTop}" width="${slot.toFixed(1)}" height="${upperHeight}" fill="rgba(192,132,252,0.06)"/>`;
            } else if (flowSum > 0 && pDiff > 0) {
              regimeBands += `<rect x="${(x - slot / 2).toFixed(1)}" y="${padTop}" width="${slot.toFixed(1)}" height="${upperHeight}" fill="rgba(52,211,153,0.05)"/>`;
            } else if (flowSum < 0 && pDiff < 0) {
              regimeBands += `<rect x="${(x - slot / 2).toFixed(1)}" y="${padTop}" width="${slot.toFixed(1)}" height="${upperHeight}" fill="rgba(251,113,133,0.05)"/>`;
            }
          }
        });

        // Price path
        const pricePoints = rows.map((row, index) => ({ x: frame.xScale(index), y: finiteScale(yPrice, row.nav) }));

        // Structural Turning-Point Climax Markers on Price Path (causal trailing 21D extrema)
        let climaxMarkers = '';
        let lastBottomIdx = -99;
        let lastTopIdx = -99;
        rows.forEach((row, idx) => {
          if (row.nav === null) return;
          const x = frame.xScale(idx);
          const y = yPrice(row.nav);
          const z = finiteNumber(this.flowActiveZScore(row));

          let isWashout = false;
          let isEuphoria = false;
          let isBottomClimax = false;
          let isTopClimax = false;

          if (idx >= 5) {
            const prevNav = finiteNumber(rows[idx - 5]?.nav);
            if (prevNav !== null && prevNav > 0 && row.nav !== null) {
              const ret5 = (row.nav - prevNav) / prevNav;
              if (ret5 <= -0.05 && z !== null && z <= -1.8) isWashout = true;
              if (ret5 >= 0.06 && z !== null && z >= 1.8) isEuphoria = true;
            }
          }

          const wStart = Math.max(0, idx - 20);
          let isMin = true;
          let isMax = true;
          for (let k = wStart; k < idx; k++) {
            const kn = finiteNumber(rows[k].nav);
            if (kn !== null && kn <= row.nav) isMin = false;
            if (kn !== null && kn >= row.nav) isMax = false;
          }
          if (isMin && idx >= 10 && (idx - lastBottomIdx) >= 5 && (z || 0) >= 0.2) {
            isBottomClimax = true;
            lastBottomIdx = idx;
          }
          if (isMax && idx >= 10 && (idx - lastTopIdx) >= 5 && (z || 0) <= -0.2) {
            isTopClimax = true;
            lastTopIdx = idx;
          }

          const safeDate = escapeHtml(row.date);
          if (isBottomClimax) {
            climaxMarkers += `<path d="M ${x.toFixed(1)} ${(y + 16).toFixed(1)} L ${(x - 5).toFixed(1)} ${(y + 24).toFixed(1)} L ${(x + 5).toFixed(1)} ${(y + 24).toFixed(1)} Z" fill="#10b981" stroke="#05070a" stroke-width="1.2">
              <title>${safeDate}: Bottom Climax (Positive flow surge at trailing 21D trough)</title>
            </path>`;
          } else if (isTopClimax) {
            climaxMarkers += `<path d="M ${x.toFixed(1)} ${(y - 16).toFixed(1)} L ${(x - 5).toFixed(1)} ${(y - 24).toFixed(1)} L ${(x + 5).toFixed(1)} ${(y - 24).toFixed(1)} Z" fill="#ef4444" stroke="#05070a" stroke-width="1.2">
              <title>${safeDate}: Top Climax (Redemption surge at trailing 21D peak)</title>
            </path>`;
          } else if (isWashout) {
            climaxMarkers += `<polygon points="${x.toFixed(1)},${(y - 7).toFixed(1)} ${(x + 6).toFixed(1)},${y.toFixed(1)} ${x.toFixed(1)},${(y + 7).toFixed(1)} ${(x - 6).toFixed(1)},${y.toFixed(1)}" fill="#22d3ee" stroke="#05070a" stroke-width="1.2">
              <title>${safeDate}: Washout Day (Z=${z?.toFixed(2)}σ into 5D drop)</title>
            </polygon>`;
          } else if (isEuphoria) {
            climaxMarkers += `<circle cx="${x.toFixed(1)}" cy="${(y - 12).toFixed(1)}" r="4.5" fill="#f59e0b" stroke="#05070a" stroke-width="1.2">
              <title>${safeDate}: Euphoria Peak (Z=${z?.toFixed(2)}σ into 5D surge)</title>
            </circle>`;
          }
        });

        // Price Axis Ticks (left)
        const leftTicks = [highPrice, (highPrice + lowPrice) / 2, lowPrice].map(value => {
          const y = yPrice(value);
          return `<text x="${padLeft - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${COLORS.cyan}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(formatPrice(value))}</text>`;
        }).join('');

        // Divider
        const dividerLine = `<line x1="${padLeft}" y1="${dividerY}" x2="${width - padRight}" y2="${dividerY}" stroke="rgba(255,255,255,0.12)" stroke-width="1" stroke-dasharray="2 2"/>
        <text x="${padLeft}" y="${dividerY - 3}" fill="${COLORS.cyan}" font-family="ui-monospace, monospace" font-size="9" letter-spacing="0.05em">SPLIT-ADJUSTED PRICE NAV</text>
        <text x="${width - padRight}" y="${dividerY - 3}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="9" letter-spacing="0.05em">DAILY FLOW ($M) &amp; 5D ROLLING Z-SCORE</text>`;

        // Lower Pane: Daily flow bars
        const barWidth = Math.max(0.8, Math.min(7, slot * 0.45));
        let bars = '';
        rows.forEach((row, index) => {
          const value = finiteNumber(row.flow);
          if (value === null) return;
          const center = frame.xScale(index);
          const y = yFlow(value);
          const top = value >= 0 ? y : zeroFlowY;
          const barHeight = Math.max(1.2, Math.abs(y - zeroFlowY));
          const fill = value === 0 ? COLORS.neutral : value > 0 ? COLORS.positive : COLORS.negative;
          bars += `<rect x="${(center - barWidth / 2).toFixed(1)}" y="${top.toFixed(1)}" width="${barWidth.toFixed(1)}" height="${barHeight.toFixed(1)}" fill="${fill}" opacity="0.75"/>`;
        });

        // Lower Pane: Z-Score Waveform Line
        const zPoints = rows.map((row, index) => {
          const z = finiteNumber(this.flowActiveZScore(row));
          return { x: frame.xScale(index), y: z !== null ? yZ(z) : null };
        });
        const zLine = `<path d="${linePath(zPoints)}" fill="none" stroke="#38bdf8" stroke-width="1.5" stroke-dasharray="3 1" opacity="0.85"/>`;

        // Z-score threshold dotted lines
        const zUpperY = yZ(1.8);
        const zLowerY = yZ(-1.8);
        const zThresholds = `
          <line x1="${padLeft}" y1="${zUpperY.toFixed(1)}" x2="${width - padRight}" y2="${zUpperY.toFixed(1)}" stroke="#fbbf24" stroke-width="0.8" stroke-dasharray="2 3" opacity="0.6"/>
          <text x="${width - padRight - 4}" y="${(zUpperY - 3).toFixed(1)}" text-anchor="end" fill="#fbbf24" font-family="ui-monospace, monospace" font-size="8.5" opacity="0.8">+1.8σ EUPHORIA</text>
          <line x1="${padLeft}" y1="${zLowerY.toFixed(1)}" x2="${width - padRight}" y2="${zLowerY.toFixed(1)}" stroke="#22d3ee" stroke-width="0.8" stroke-dasharray="2 3" opacity="0.6"/>
          <text x="${width - padRight - 4}" y="${(zLowerY + 9).toFixed(1)}" text-anchor="end" fill="#22d3ee" font-family="ui-monospace, monospace" font-size="8.5" opacity="0.8">−1.8σ WASHOUT</text>
          <line x1="${padLeft}" y1="${zeroFlowY.toFixed(1)}" x2="${width - padRight}" y2="${zeroFlowY.toFixed(1)}" stroke="${COLORS.axis}" stroke-width="1"/>
        `;

        // Flow Ticks (right)
        const rightTicks = [maximumFlow, 0, -maximumFlow].map(value => {
          const y = yFlow(value);
          return `<text x="${width - padRight + 7}" y="${(y + 4).toFixed(1)}" text-anchor="start" fill="${COLORS.muted}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="11">${escapeHtml(axisNumber(value))}</text>`;
        }).join('');

        const description = 'Source-reported NAV or share price on the upper canvas and daily net flow plus 5D rolling z-score on the lower canvas.';

        // Hover guide overlay spanning full dual canvas
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'price' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const x = frame.xScale(this.flowHoverIndex);
          const hPrice = finiteNumber(hRow.nav);
          const hFlow = finiteNumber(hRow.flow);
          const pY = hPrice !== null ? yPrice(hPrice) : null;
          const fY = hFlow !== null ? yFlow(hFlow) : null;

          overlay = `<g class="flow-hover-guide" pointer-events="none">
            ${pY !== null ? `<circle cx="${x.toFixed(1)}" cy="${pY.toFixed(1)}" r="5" fill="#22d3ee" stroke="#ffffff" stroke-width="2"/>` : ''}
            ${fY !== null ? `<circle cx="${x.toFixed(1)}" cy="${fY.toFixed(1)}" r="4" fill="${(hFlow || 0) >= 0 ? '#34d399' : '#fb7185'}" stroke="#ffffff" stroke-width="1.8"/>` : ''}
          </g>`;
        }

        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${padLeft}" data-pad-right="${padRight}" data-chart-width="${width}" role="img" aria-labelledby="flow-price-title flow-price-desc">
          <title id="flow-price-title">Dual-Engine Workbench: Price and Daily ETF Net Flow</title>
          <desc id="flow-price-desc">${escapeHtml(description)}</desc>
          ${regimeBands}
          ${dividerLine}
          ${leftTicks}
          ${rightTicks}
          ${zThresholds}
          ${bars}
          ${zLine}
          <path d="${linePath(pricePoints)}" fill="none" stroke="${COLORS.cyan}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>
          ${climaxMarkers}
          ${overlay}
          ${frame.dateTicks}
        </svg>`;
      },

      flowChartMeasureStart(event) {
        if (!this.flowMeasureActive) return;
        const svg = event.currentTarget.closest('svg') || event.currentTarget.querySelector?.('svg') || event.currentTarget;
        const rect = svg?.getBoundingClientRect?.();
        const rows = this.flowSelectedRows;
        if (!rows.length || !rect?.width) return;
        const svgW = finiteNumber(svg.dataset?.chartWidth) || rect.width || 1;
        const padLeft = finiteNumber(svg.dataset?.padLeft) ?? 68;
        const padRight = finiteNumber(svg.dataset?.padRight) ?? 68;
        const screenPadL = (padLeft / svgW) * rect.width;
        const screenPadR = (padRight / svgW) * rect.width;
        const screenChartW = rect.width - screenPadL - screenPadR;
        if (screenChartW <= 0) return;
        const relX = event.clientX - rect.left - screenPadL;
        const fraction = Math.max(0, Math.min(1, relX / screenChartW));
        const idx = Math.round(fraction * (rows.length - 1));
        this.flowMeasureDragging = true;
        this.flowMeasureStartIdx = idx;
        this.flowMeasureCurrentIdx = idx;
        this._flowComputeMeasurement();
      },

      flowChartMeasureMove(event) {
        if (this.flowMeasureActive && this.flowMeasureDragging) {
          const svg = event.currentTarget.closest('svg') || event.currentTarget.querySelector?.('svg') || event.currentTarget;
          const rect = svg?.getBoundingClientRect?.();
          const rows = this.flowSelectedRows;
          if (!rows.length || !rect?.width) return;
          const svgW = finiteNumber(svg.dataset?.chartWidth) || rect.width || 1;
          const padLeft = finiteNumber(svg.dataset?.padLeft) ?? 68;
          const padRight = finiteNumber(svg.dataset?.padRight) ?? 68;
          const screenPadL = (padLeft / svgW) * rect.width;
          const screenPadR = (padRight / svgW) * rect.width;
          const screenChartW = rect.width - screenPadL - screenPadR;
          if (screenChartW <= 0) return;
          const relX = event.clientX - rect.left - screenPadL;
          const fraction = Math.max(0, Math.min(1, relX / screenChartW));
          const idx = Math.round(fraction * (rows.length - 1));
          if (idx !== this.flowMeasureCurrentIdx) {
            this.flowMeasureCurrentIdx = idx;
            this._flowComputeMeasurement();
          }
        } else {
          this.flowChartPointerMove(event, 'workbench');
        }
      },

      flowChartMeasureEnd() {
        if (this.flowMeasureDragging) {
          this.flowMeasureDragging = false;
          if (this.flowMeasureStartIdx === this.flowMeasureCurrentIdx) {
            this.flowResetMeasurement();
          }
        }
      },

      flowResetMeasurement() {
        this.flowMeasureActive = false;
        this.flowMeasureDragging = false;
        this.flowMeasureStartIdx = null;
        this.flowMeasureCurrentIdx = null;
        this.flowMeasureResult = null;
      },

      _flowComputeMeasurement() {
        const rows = this.flowSelectedRows;
        if (this.flowMeasureStartIdx === null || this.flowMeasureCurrentIdx === null || !rows.length) return;
        const i1 = Math.min(this.flowMeasureStartIdx, this.flowMeasureCurrentIdx);
        const i2 = Math.max(this.flowMeasureStartIdx, this.flowMeasureCurrentIdx);
        const r1 = rows[i1];
        const r2 = rows[i2];
        if (!r1 || !r2) return;
        const sessions = i2 - i1 + 1;
        const slice = rows.slice(i1, i2 + 1);
        const firstNavRow = slice.find(r => finiteNumber(r.nav) !== null);
        const lastNavRow = [...slice].reverse().find(r => finiteNumber(r.nav) !== null);
        const p1 = firstNavRow ? finiteNumber(firstNavRow.nav) : null;
        const p2 = lastNavRow ? finiteNumber(lastNavRow.nav) : null;
        const pDiff = (p1 !== null && p2 !== null) ? p2 - p1 : null;
        const pPct = (p1 && pDiff !== null) ? (pDiff / p1) * 100 : null;
        const netFlow = slice.reduce((sum, r) => sum + (finiteNumber(r.flow) || 0), 0);
        const aumVal = finiteNumber(this.flowSelectedInstrument?.aum_m) || 0;
        const flowPctAum = (aumVal > 0) ? (netFlow / (aumVal * 1e6)) * 100 : null;
        let totVol = 0;
        let totDollarVol = 0;
        let hasTrueVol = false;
        slice.forEach(r => {
          const v = finiteNumber(r.volume);
          if (v !== null && v > 0) {
            totVol += v;
            hasTrueVol = true;
            if (r.nav) totDollarVol += v * r.nav;
          }
        });
        const penetration = (hasTrueVol && totDollarVol > 0 && netFlow !== null) ? (Math.abs(netFlow) / totDollarVol) * 100 : null;
        this.flowMeasureResult = {
          i1,
          i2,
          sessions,
          count: sessions,
          startDate: r1.date,
          endDate: r2.date,
          p1,
          p2,
          priceDiff: pDiff,
          pricePct: pPct,
          priceReturnPct: pPct,
          netFlow,
          cumFlow: netFlow,
          flowPctAum,
          totVolume: totVol,
          totalVolume: totVol,
          totDollarVol,
          totalDollarVol: totDollarVol,
          convictionPenetration: penetration,
          convictionRatio: penetration
        };
      },

      get flowWorkbenchSummary() {
        const rows = this.flowSelectedRows;
        if (!rows.length) return null;
        const first = rows[0];
        const last = rows[rows.length - 1];
        const firstNavRow = rows.find(r => finiteNumber(r.nav) !== null);
        const lastNavRow = [...rows].reverse().find(r => finiteNumber(r.nav) !== null);
        const p1 = firstNavRow ? finiteNumber(firstNavRow.nav) : null;
        const p2 = lastNavRow ? finiteNumber(lastNavRow.nav) : null;
        const navRetPct = (p1 !== null && p2 !== null && p1 > 0) ? ((p2 - p1) / p1) * 100 : null;
        const netFlow = finiteNumber(last.selectedCumulative);
        const aum = (finiteNumber(this.flowSelectedInstrument?.aum_m) || 0) * 1e6;
        const flowPctAum = (aum > 0 && netFlow !== null) ? (netFlow / aum) * 100 : null;
        const mean20 = finiteNumber(last.rollingMean20);
        const s20 = finiteNumber(last.rollingSum20);
        const s60 = finiteNumber(last.rollingSum60);
        const b60 = s60 !== null ? s60 / 3 : null;
        const acceleration = (s20 !== null && b60 !== null) ? s20 - b60 : null;
        const latestZ = this.flowActiveZScore ? this.flowActiveZScore(last) : finiteNumber(last.priorOnlyZScore);
        const curFlow = finiteNumber(last.flow);
        const closeP = finiteNumber(last.close);
        const logArbPremiumBps = (closeP !== null && p2 !== null && closeP > 0 && p2 > 0)
          ? Math.round(Math.log(closeP / p2) * 10000 * 10) / 10
          : null;
        const flowShareTurnover = finiteNumber(last.flowShareOfTurnover);
        const relativeFlowRate = (aum > 0 && curFlow !== null) ? (curFlow / aum) * 100 : null;
        return {
          count: rows.length,
          startDate: first.date,
          endDate: last.date,
          navRetPct,
          netFlow,
          flowPctAum,
          mean20,
          velocity20: s20,
          baseline60: b60,
          acceleration,
          latestZ,
          curFlow,
          lastPrice: p2,
          logArbPremiumBps,
          flowShareTurnover,
          relativeFlowRate
        };
      },

      get flowWorkbenchSvg() {
        const rows = this.flowSelectedRows;
        const width = this.flowChartWidth;
        if (rows.length < 2) return emptyChart(width, 420, 'Select at least two source observations.');

        const padLeft = width < 500 ? 54 : 68;
        const padRight = width < 500 ? 54 : 68;
        const padTop = 24;
        const padBottom = 30;
        const chartW = width - padLeft - padRight;

        const showPrice = this.flowWorkbenchPriceEnabled && this.flowPriceAvailable;
        const showCum = this.flowWorkbenchCumEnabled;
        const showDaily = this.flowWorkbenchDailyEnabled;
        const showVol = this.flowWorkbenchVolumeEnabled;
        const showZ = this.flowWorkbenchZScoreEnabled;
        const showShocks = this.flowWorkbenchShocksEnabled;
        const showVelocity = this.flowWorkbenchVelocityEnabled;

        const hasTier1 = showPrice || showCum;
        const hasTier2 = showDaily || showVol;
        const hasTier3 = showVelocity;
        const hasTier4 = showZ;

        if (!hasTier1 && !hasTier2 && !hasTier3 && !hasTier4) {
          return emptyChart(width, 220, 'All tiers are hidden. Enable one or more indicators from the workbench toolbar.');
        }

        const tier1H = hasTier1 ? (width < 500 ? 210 : 250) : 0;
        const tier2H = hasTier2 ? (width < 500 ? 110 : 130) : 0;
        const tier3H = hasTier3 ? (width < 500 ? 95 : 115) : 0;
        const tier4H = hasTier4 ? (width < 500 ? 78 : 96) : 0;

        const gap = 16;
        let runningY = padTop;
        const t1Top = runningY;
        const t1Bottom = runningY + tier1H;
        if (hasTier1) runningY = t1Bottom + gap;

        const t2Top = runningY;
        const t2Bottom = runningY + tier2H;
        if (hasTier2) runningY = t2Bottom + gap;

        const t3Top = runningY;
        const t3Bottom = runningY + tier3H;
        if (hasTier3) runningY = t3Bottom + (hasTier4 ? gap : 0);

        const t4Top = runningY;
        const t4Bottom = runningY + tier4H;
        if (hasTier4) runningY = t4Bottom;

        const totalH = runningY + padBottom;

        const xScale = index => padLeft + (rows.length < 2 ? chartW / 2 : index * chartW / (rows.length - 1));
        const slot = chartW / Math.max(1, rows.length);

        const aumTotal = (finiteNumber(this.flowSelectedInstrument?.aum_m) || 0) * 1e6;
        const isPctAum = this.flowScaleMode === 'pct_aum' && aumTotal > 0;
        const volMap = this.flowVolumeCache?.series?.[this.flowTicker] || null;

        const baseKey = `${this.flowTicker}:${this.flowData?.revision || 'none'}:${this.flowStartIndex}:${this.flowEndIndex}:${this.flowScaleMode}:${showPrice}:${showCum}:${showDaily}:${showVol}:${showZ}:${showShocks}:${showVelocity}:${this.flowZModel}:${width}:${mapSignature(volMap)}:${rows.length}:${aumTotal}:${this.flowPriceAvailable}`;

        let yPrice = null, yCum = null, yDaily = null, yVel = null, yZ = null, smoothZ = null;
        let pricesCount = 0, cumCount = 0;

        if (this._flowWorkbenchBaseKey !== baseKey || !this._flowWorkbenchBaseSvg) {
          // --- TIER 1: Cumulative Flow Area + Price NAV Overlay ---
          let tier1Svg = '';
          if (hasTier1) {
            const cumValues = rows.map(r => {
              const c = finiteNumber(r.selectedCumulative);
              if (c === null) return null;
              return isPctAum ? (c / aumTotal) * 100 : c;
            }).filter(v => v !== null);
            cumCount = cumValues.length;

            const minCum = cumValues.length ? Math.min(0, ...cumValues) : 0;
            const maxCum = cumValues.length ? Math.max(0, ...cumValues) : 0;
            const cumPad = Math.max(isPctAum ? 0.5 : 1e6, (maxCum - minCum) * 0.08);
            const cumLow = minCum - cumPad;
            const cumHigh = maxCum + cumPad;
            yCum = val => t1Top + (cumHigh - val) / (cumHigh - cumLow || 1) * tier1H;
            const zeroCumY = yCum(0);

            const prices = rows.map(r => finiteNumber(r.nav)).filter(v => v !== null);
            pricesCount = prices.length;
            const minP = prices.length ? Math.min(...prices) : 0;
            const maxP = prices.length ? Math.max(...prices) : 100;
            const pPad = Math.max((maxP - minP) * 0.08, maxP * 0.01);
            const pLow = Math.max(0, minP - pPad);
            const pHigh = maxP + pPad;
            yPrice = val => t1Top + (pHigh - val) / (pHigh - pLow || 1) * tier1H;

            let t1Grid = '';
            if (showCum) {
              const candidateTicks = [cumHigh, 0];
              if (cumLow < 0 && Math.abs(yCum(0) - yCum(cumLow)) >= 22) {
                candidateTicks.push(cumLow);
              }
              candidateTicks.sort((a, b) => b - a);
              const renderedY = [];
              candidateTicks.forEach(v => {
                const y = yCum(v);
                if (renderedY.some(ry => Math.abs(ry - y) < 20)) return;
                renderedY.push(y);
                const isZero = Math.abs(v) < 1e-6;
                const lbl = isPctAum ? `${v >= 0 ? '+' : ''}${v.toFixed(1)}%` : (isZero ? '$0' : axisNumber(v));
                t1Grid += `<line x1="${padLeft}" y1="${y.toFixed(1)}" x2="${width - padRight}" y2="${y.toFixed(1)}" stroke="${isZero ? 'rgba(34,211,238,0.28)' : COLORS.grid}" stroke-width="${isZero ? 1.2 : 1}"${isZero ? '' : ' stroke-dasharray="3 3"'} /><text x="${padLeft - 8}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="${isZero ? COLORS.text : COLORS.cyan}" font-family="ui-monospace, monospace" font-size="10">${escapeHtml(lbl)}</text>`;
              });
              if (showPrice && prices.length) {
                const pMid = (maxP + minP) / 2;
                [maxP, pMid, minP].forEach(v => {
                  const y = yPrice(v);
                  const pStr = v >= 50 ? `$${Math.round(v)}` : `$${v.toFixed(2)}`;
                  t1Grid += `<text x="${width - padRight + 8}" y="${(y + 4).toFixed(1)}" text-anchor="start" fill="#c084fc" font-family="ui-monospace, monospace" font-size="10">${escapeHtml(pStr)}</text>`;
                });
              }
            } else if (showPrice) {
              const pMid = (maxP + minP) / 2;
              [maxP, pMid, minP].forEach(v => {
                const y = yPrice(v);
                const pStr = v >= 50 ? `$${Math.round(v)}` : `$${v.toFixed(2)}`;
                t1Grid += `<line x1="${padLeft}" y1="${y.toFixed(1)}" x2="${width - padRight}" y2="${y.toFixed(1)}" stroke="${COLORS.grid}" stroke-width="1" stroke-dasharray="3 3"/><text x="${padLeft - 8}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="#c084fc" font-family="ui-monospace, monospace" font-size="10">${escapeHtml(pStr)}</text><text x="${width - padRight + 8}" y="${(y + 4).toFixed(1)}" text-anchor="start" fill="#c084fc" font-family="ui-monospace, monospace" font-size="10">${escapeHtml(pStr)}</text>`;
              });
            }

            let cumPaths = '';
            if (showCum && cumValues.length) {
              const cumPoints = rows.map((r, i) => {
                const c = finiteNumber(r.selectedCumulative);
                const val = c === null ? null : (isPctAum ? (c / aumTotal) * 100 : c);
                return { x: xScale(i), y: finiteScale(yCum, val) };
              });

              const posPoints = cumPoints.map(p => ({ x: p.x, y: p.y !== null ? Math.min(p.y, zeroCumY) : zeroCumY }));
              const negPoints = cumPoints.map(p => ({ x: p.x, y: p.y !== null ? Math.max(p.y, zeroCumY) : zeroCumY }));

              const posArea = areaPath(posPoints, zeroCumY);
              const negArea = areaPath(negPoints, zeroCumY);

              cumPaths += `<defs>
                <linearGradient id="wb-cum-pos" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#34d399" stop-opacity="0.22"/><stop offset="100%" stop-color="#34d399" stop-opacity="0.0"/></linearGradient>
                <linearGradient id="wb-cum-neg" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#fb7185" stop-opacity="0.0"/><stop offset="100%" stop-color="#fb7185" stop-opacity="0.22"/></linearGradient>
              </defs>`;
              if (posArea) cumPaths += `<path d="${posArea}" fill="url(#wb-cum-pos)"/>`;
              if (negArea) cumPaths += `<path d="${negArea}" fill="url(#wb-cum-neg)"/>`;
              cumPaths += `<path d="${linePath(cumPoints)}" fill="none" stroke="${COLORS.cyan}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>`;
            }

            let pricePathSvg = '';
            if (showPrice && prices.length) {
              const pricePoints = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yPrice, r.nav) }));
              pricePathSvg += `<path d="${linePath(pricePoints)}" fill="none" stroke="#c084fc" stroke-width="2.0" stroke-linejoin="round" stroke-linecap="round"/>`;

              let maxPIdx = 0, minPIdx = 0;
              rows.forEach((r, i) => {
                if (r.nav !== null) {
                  if (r.nav > (rows[maxPIdx]?.nav ?? -Infinity)) maxPIdx = i;
                  if (r.nav < (rows[minPIdx]?.nav ?? Infinity)) minPIdx = i;
                }
              });
              if (rows[maxPIdx]?.nav !== null) {
                const xHigh = xScale(maxPIdx);
                const yHigh = yPrice(rows[maxPIdx].nav);
                const anchor = (xHigh > padLeft + chartW - 75) ? 'end' : (xHigh < padLeft + 75 ? 'start' : 'middle');
                const tx = anchor === 'end' ? xHigh - 8 : (anchor === 'start' ? xHigh + 8 : xHigh);
                const ty = (yHigh < t1Top + 28) ? yHigh + 18 : yHigh - 14;
                pricePathSvg += `<circle cx="${xHigh.toFixed(1)}" cy="${yHigh.toFixed(1)}" r="3.5" fill="#c084fc" stroke="#090d16" stroke-width="1.5"/><rect x="${(anchor === 'end' ? tx - 72 : (anchor === 'start' ? tx - 4 : tx - 36)).toFixed(1)}" y="${(ty - 10).toFixed(1)}" width="76" height="15" rx="3" fill="rgba(8,12,18,0.92)" stroke="#c084fc" stroke-width="1"/><text x="${tx.toFixed(1)}" y="${(ty + 1).toFixed(1)}" text-anchor="${anchor}" fill="#c084fc" font-family="ui-monospace, monospace" font-size="9" font-weight="700">HIGH $${rows[maxPIdx].nav.toFixed(2)}</text>`;
              }
              if (rows[minPIdx]?.nav !== null && minPIdx !== maxPIdx) {
                const xLow = xScale(minPIdx);
                const yLow = yPrice(rows[minPIdx].nav);
                const anchor = (xLow > padLeft + chartW - 75) ? 'end' : (xLow < padLeft + 75 ? 'start' : 'middle');
                const tx = anchor === 'end' ? xLow - 8 : (anchor === 'start' ? xLow + 8 : xLow);
                const ty = (yLow > t1Bottom - 26) ? yLow - 14 : yLow + 18;
                pricePathSvg += `<circle cx="${xLow.toFixed(1)}" cy="${yLow.toFixed(1)}" r="3.5" fill="#c084fc" stroke="#090d16" stroke-width="1.5"/><rect x="${(anchor === 'end' ? tx - 70 : (anchor === 'start' ? tx - 4 : tx - 35)).toFixed(1)}" y="${(ty - 10).toFixed(1)}" width="74" height="15" rx="3" fill="rgba(8,12,18,0.92)" stroke="#c084fc" stroke-width="1"/><text x="${tx.toFixed(1)}" y="${(ty + 1).toFixed(1)}" text-anchor="${anchor}" fill="#c084fc" font-family="ui-monospace, monospace" font-size="9" font-weight="700">LOW $${rows[minPIdx].nav.toFixed(2)}</text>`;
              }

              if (showShocks) {
                const shockCandidates = rows.map((r, i) => ({
                  row: r,
                  idx: i,
                  z: finiteNumber(this.flowActiveZScore(r)) || 0,
                  p: finiteNumber(r.nav)
                })).filter(c => c.p !== null && Math.abs(c.z) >= 2.5);
                shockCandidates.sort((a, b) => Math.abs(b.z) - Math.abs(a.z));
                const topShocks = shockCandidates.slice(0, 8);
                topShocks.forEach(c => {
                  const x = xScale(c.idx);
                  const y = yPrice(c.p);
                  const isBuy = c.z >= 2.5;
                  const dotColor = isBuy ? '#34d399' : '#fb7185';
                  pricePathSvg += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="4.2" fill="${dotColor}" stroke="#090d16" stroke-width="1.5"><title>${isBuy ? 'Climax Inflow Surge' : 'Climax Redemption Washout'} (${escapeHtml(c.row.date)}): Z=${c.z.toFixed(2)}σ · NAV $${c.p.toFixed(2)}</title></circle>`;
                });
              }
            }

            tier1Svg = `<g class="flow-tier-1">${t1Grid}${cumPaths}${pricePathSvg}</g>`;
          }

          // --- TIER 2: Daily Net Flow Bars + Volume Overlay ---
          let tier2Svg = '';
          if (hasTier2) {
            const dailyFlows = rows.map(r => {
              const f = finiteNumber(r.flow);
              if (f === null) return null;
              return isPctAum ? (f / aumTotal) * 100 : f;
            }).filter(v => v !== null);

            const maxDaily = Math.max(isPctAum ? 0.2 : 1e5, ...dailyFlows.map(v => Math.abs(v))) * 1.08;
            yDaily = val => t2Top + tier2H / 2 - (val / (maxDaily || 1)) * (tier2H / 2);
            const zeroDailyY = yDaily(0);

            const volumes = rows.map(r => {
              const v = finiteNumber(r.volume);
              return (v !== null && v > 0) ? v : 0;
            });
            const hasTrueVol = volumes.some(v => v > 0);
            const maxVol = hasTrueVol ? Math.max(100, ...volumes) * 1.15 : 0;

            let t2Grid = `<line x1="${padLeft}" y1="${(t2Top - 8).toFixed(1)}" x2="${width - padRight}" y2="${(t2Top - 8).toFixed(1)}" stroke="rgba(255,255,255,0.08)" stroke-width="1"/>`;
            t2Grid += `<line x1="${padLeft}" y1="${zeroDailyY.toFixed(1)}" x2="${width - padRight}" y2="${zeroDailyY.toFixed(1)}" stroke="rgba(255,255,255,0.18)" stroke-width="1"/>`;

            t2Grid += `<text x="${padLeft - 8}" y="${(zeroDailyY + 3).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="10">${isPctAum ? '0.0%' : '$0'}</text>`;
            t2Grid += `<text x="${padLeft - 8}" y="${(t2Top + 10).toFixed(1)}" text-anchor="end" fill="#34d399" font-family="ui-monospace, monospace" font-size="9">${isPctAum ? `+${maxDaily.toFixed(1)}%` : escapeHtml(axisNumber(maxDaily))}</text>`;
            t2Grid += `<text x="${padLeft - 8}" y="${(t2Bottom - 3).toFixed(1)}" text-anchor="end" fill="#fb7185" font-family="ui-monospace, monospace" font-size="9">${isPctAum ? `−${maxDaily.toFixed(1)}%` : escapeHtml(axisNumber(-maxDaily))}</text>`;

            let volBarsSvg = '';
            const barW = Math.max(0.8, Math.min(10, slot * 0.72));
            if (showVol) {
              const volH = showDaily ? (tier2H * 0.38) : (tier2H - 10);
              if (hasTrueVol && maxVol > 0) {
                const yVol = val => t2Bottom - (val / maxVol) * volH;
                t2Grid += `<text x="${width - padRight + 8}" y="${(t2Bottom - volH + 6).toFixed(1)}" text-anchor="start" fill="#94a3b8" font-family="ui-monospace, monospace" font-size="9">${escapeHtml(formatShareVolume(maxVol))}</text>`;
                let volPathD = '';
                rows.forEach((r, i) => {
                  const v = volumes[i];
                  if (v > 0) {
                    const x = xScale(i);
                    const h = Math.max(1, (v / maxVol) * volH);
                    const yTop = t2Bottom - h;
                    volPathD += `M${x.toFixed(1)} ${t2Bottom.toFixed(1)}V${yTop.toFixed(1)}`;
                  }
                });
                if (volPathD) {
                  volBarsSvg += `<path d="${volPathD}" stroke="rgba(148,163,184,0.14)" stroke-width="${barW.toFixed(1)}" stroke-linecap="butt"/>`;
                }
                const volMaPoints = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yVol, r.rollingVolume20) }));
                volBarsSvg += `<path d="${linePath(volMaPoints)}" fill="none" stroke="#64748b" stroke-width="1.2" stroke-dasharray="2 2" opacity="0.6"/>`;
              } else {
                t2Grid += `<text x="${width < 450 ? width - 2 : width - padRight + 8}" y="${(t2Bottom - 6).toFixed(1)}" text-anchor="${width < 450 ? 'end' : 'start'}" fill="#64748b" font-family="ui-monospace, monospace" font-size="8.5">${width < 450 ? 'No vol' : 'Vol unavailable'}</text>`;
              }
            }

            let dailyBarsSvg = '';
            if (showDaily) {
              let posD = '', negD = '', neuD = '';
              rows.forEach((r, i) => {
                const f = finiteNumber(r.flow);
                if (f === null) return;
                const val = isPctAum ? (f / aumTotal) * 100 : f;
                const x = xScale(i);
                const y = yDaily(val);
                const yTop = val >= 0 ? y : zeroDailyY;
                const yBot = val >= 0 ? zeroDailyY : y;
                const segment = `M${x.toFixed(1)} ${yBot.toFixed(1)}V${yTop.toFixed(1)}`;
                if (val > 0) posD += segment;
                else if (val < 0) negD += segment;
                else neuD += segment;
              });
              if (posD) dailyBarsSvg += `<path d="${posD}" stroke="${COLORS.positive}" stroke-width="${barW.toFixed(1)}" stroke-linecap="butt" opacity="0.9"/>`;
              if (negD) dailyBarsSvg += `<path d="${negD}" stroke="${COLORS.negative}" stroke-width="${barW.toFixed(1)}" stroke-linecap="butt" opacity="0.9"/>`;
              if (neuD) dailyBarsSvg += `<path d="${neuD}" stroke="${COLORS.neutral}" stroke-width="${barW.toFixed(1)}" stroke-linecap="butt" opacity="0.9"/>`;
            }

            tier2Svg = `<g class="flow-tier-2">${t2Grid}${volBarsSvg}${dailyBarsSvg}</g>`;
          }

          // --- TIER 3: Flow Velocity (20D vs 60D Baseline) & Acceleration Engine ---
          let tier3Svg = '';
          let vel20List = null, base60List = null, accelList = null;
          if (hasTier3) {
            vel20List = rows.map(r => {
              const v = finiteNumber(r.rollingSum20);
              return (v !== null && isPctAum) ? (v / aumTotal) * 100 : v;
            });
            base60List = rows.map(r => {
              const s60 = finiteNumber(r.rollingSum60);
              if (s60 === null) return null;
              const b = s60 / 3;
              return isPctAum ? (b / aumTotal) * 100 : b;
            });
            accelList = rows.map((r, i) => {
              const v = vel20List[i];
              const b = base60List[i];
              return (v !== null && b !== null) ? v - b : null;
            });

            const allVelVals = [...vel20List, ...base60List, ...accelList].filter(v => v !== null);
            const maxVelAbs = allVelVals.length ? Math.max(isPctAum ? 0.5 : 1e6, ...allVelVals.map(Math.abs)) * 1.12 : 1;

            yVel = val => t3Top + tier3H / 2 - (val / (maxVelAbs || 1)) * (tier3H / 2);
            const zeroVelY = yVel(0);

            let t3Grid = `<line x1="${padLeft}" y1="${(t3Top - 8).toFixed(1)}" x2="${width - padRight}" y2="${(t3Top - 8).toFixed(1)}" stroke="rgba(255,255,255,0.08)" stroke-width="1"/>`;
            t3Grid += `<line x1="${padLeft}" y1="${zeroVelY.toFixed(1)}" x2="${width - padRight}" y2="${zeroVelY.toFixed(1)}" stroke="rgba(255,255,255,0.22)" stroke-width="1.1"/>`;

            // Subtitle & Axis Labels
            t3Grid += `<text x="${padLeft}" y="${(t3Top - 2).toFixed(1)}" text-anchor="start" fill="rgba(255,255,255,0.4)" font-family="ui-monospace, monospace" font-size="8.5" font-weight="700" letter-spacing="0.04em">${width < 450 ? '' : width < 550 ? 'VELOCITY &amp; ACCEL' : 'FLOW VELOCITY (20D vs 60D BASELINE) &amp; ACCELERATION'}</text>`;
            t3Grid += `<text x="${padLeft - 8}" y="${(zeroVelY + 3).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="9">${isPctAum ? '0.0%' : '$0'}</text>`;
            t3Grid += `<text x="${padLeft - 8}" y="${(t3Top + 10).toFixed(1)}" text-anchor="end" fill="#34d399" font-family="ui-monospace, monospace" font-size="8.5">${isPctAum ? `+${maxVelAbs.toFixed(1)}%` : axisNumber(maxVelAbs)}</text>`;
            t3Grid += `<text x="${padLeft - 8}" y="${(t3Bottom - 3).toFixed(1)}" text-anchor="end" fill="#fb7185" font-family="ui-monospace, monospace" font-size="8.5">${isPctAum ? `−${maxVelAbs.toFixed(1)}%` : axisNumber(-maxVelAbs)}</text>`;

            // Legend in top-right of Tier 3
            t3Grid += `<g transform="translate(${(width < 450 ? padLeft : width - padRight - 210).toFixed(1)}, ${(t3Top - 2).toFixed(1)})" font-family="ui-monospace, monospace" font-size="8.5" pointer-events="none">
              <line x1="0" y1="-3" x2="7" y2="-3" stroke="#34d399" stroke-width="2"/>
              <line x1="7" y1="-3" x2="14" y2="-3" stroke="#fb7185" stroke-width="2"/>
              <text x="18" y="0" fill="#cbd5e1">20D Pace</text>
              <line x1="70" y1="-3" x2="84" y2="-3" stroke="#fbbf24" stroke-width="1.5" stroke-dasharray="3 2"/>
              <text x="88" y="0" fill="#fbbf24">60D Base</text>
              <rect x="142" y="-7" width="8" height="8" fill="#34d399" opacity="0.6"/>
              <text x="154" y="0" fill="#94a3b8">Accel</text>
            </g>`;

            // Acceleration Histogram Bars (MACD-style color coding: expanding vs moderating)
            const accBarW = Math.max(1.0, Math.min(6.0, slot * 0.55));
            let dPosExp = '', dPosMod = '', dNegExp = '', dNegMod = '';
            rows.forEach((r, i) => {
              const acc = accelList[i];
              if (acc === null) return;
              const prevAcc = i > 0 ? accelList[i - 1] : acc;
              const x = xScale(i);
              const y = yVel(acc);
              const yTop = acc >= 0 ? y : zeroVelY;
              const yBot = acc >= 0 ? zeroVelY : y;
              const seg = `M${x.toFixed(1)} ${yBot.toFixed(1)}V${yTop.toFixed(1)}`;

              if (acc >= 0) {
                if (prevAcc !== null && acc >= prevAcc) dPosExp += seg;
                else dPosMod += seg;
              } else {
                if (prevAcc !== null && acc <= prevAcc) dNegExp += seg;
                else dNegMod += seg;
              }
            });
            let accelBarsSvg = '';
            if (dPosExp) accelBarsSvg += `<path d="${dPosExp}" stroke="rgba(52,211,153,0.75)" stroke-width="${accBarW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dPosMod) accelBarsSvg += `<path d="${dPosMod}" stroke="rgba(52,211,153,0.32)" stroke-width="${accBarW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dNegExp) accelBarsSvg += `<path d="${dNegExp}" stroke="rgba(251,113,133,0.75)" stroke-width="${accBarW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dNegMod) accelBarsSvg += `<path d="${dNegMod}" stroke="rgba(251,113,133,0.32)" stroke-width="${accBarW.toFixed(1)}" stroke-linecap="butt"/>`;

            // 60D Baseline Path (amber dashed)
            const base60Points = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yVel, base60List[i]) }));
            const base60Path = `<path d="${linePath(base60Points)}" fill="none" stroke="#fbbf24" stroke-width="1.6" stroke-dasharray="3 3" opacity="0.85"/>`;

            // 20D Pace Path (territory-responsive gradient: emerald > $0, rose < $0)
            const zeroVelPct = Math.max(0, Math.min(100, ((zeroVelY - t3Top) / (t3Bottom - t3Top)) * 100));
            const zPctUpper = Math.max(0, zeroVelPct - 0.5).toFixed(1);
            const zPctLower = Math.min(100, zeroVelPct + 0.5).toFixed(1);
            const tier3Defs = `<defs>
              <linearGradient id="wb-vel20-stroke" x1="0" y1="${t3Top.toFixed(1)}" x2="0" y2="${t3Bottom.toFixed(1)}" gradientUnits="userSpaceOnUse">
                <stop offset="0%" stop-color="#34d399"/>
                <stop offset="${zPctUpper}%" stop-color="#34d399"/>
                <stop offset="${zPctLower}%" stop-color="#fb7185"/>
                <stop offset="100%" stop-color="#fb7185"/>
              </linearGradient>
            </defs>`;

            const vel20Points = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yVel, vel20List[i]) }));
            const vel20Path = `<path d="${linePath(vel20Points)}" fill="none" stroke="url(#wb-vel20-stroke)" stroke-width="2.0" stroke-linejoin="round" stroke-linecap="round"/>`;

            // Crossover Inflection Points (filtered with minimum visual spacing to avoid clutter in multi-year views)
            let crossoverSvg = '';
            let lastCrossX = -999;
            const minSpacing = Math.max(14, slot * 2);
            for (let i = 1; i < rows.length; i++) {
              const prevA = accelList[i - 1];
              const currA = accelList[i];
              if (prevA !== null && currA !== null) {
                const x = xScale(i);
                if (prevA <= 0 && currA > 0) {
                  if (x - lastCrossX >= minSpacing || slot >= 8) {
                    const y = yVel(vel20List[i]);
                    if (y !== null) {
                      crossoverSvg += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="3" fill="#34d399" stroke="#ffffff" stroke-width="1.2"><title>Flow Acceleration Inflection (${escapeHtml(rows[i].date)}): 20D pace crossed above 60D baseline</title></circle>`;
                      lastCrossX = x;
                    }
                  }
                } else if (prevA >= 0 && currA < 0) {
                  if (x - lastCrossX >= minSpacing || slot >= 8) {
                    const y = yVel(vel20List[i]);
                    if (y !== null) {
                      crossoverSvg += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="3" fill="#fb7185" stroke="#ffffff" stroke-width="1.2"><title>Flow Deceleration Inflection (${escapeHtml(rows[i].date)}): 20D pace crossed below 60D baseline</title></circle>`;
                      lastCrossX = x;
                    }
                  }
                }
              }
            }

            tier3Svg = `<g class="flow-tier-3">${tier3Defs}${t3Grid}${accelBarsSvg}${base60Path}${vel20Path}${crossoverSvg}</g>`;
          }

          // --- TIER 4: Normalized Flow Z-Score Oscillator ---
          let tier4Svg = '';
          let rawZ = null;
          if (hasTier4) {
            rawZ = rows.map(r => this.flowActiveZScore(r));
            const zValues = rawZ.filter(v => v !== null);
            const absZList = zValues.map(v => Math.abs(v)).sort((a, b) => a - b);
            const p95Idx = absZList.length ? Math.floor(absZList.length * 0.95) : 0;
            const p95 = absZList.length ? absZList[p95Idx] : 2.0;
            // Baseline dynamic scale: 3.0σ baseline, expanded up to max 4.0σ if high percentiles warrant.
            // Capping scale bounds prevents a single 10σ outlier from compressing the entire oscillator into a flat line.
            const zBound = Math.max(3.0, Math.min(4.0, Math.ceil(Math.max(p95 * 1.25, 2.5) * 2) / 2));

            const zeroZY = t4Top + tier4H / 2;
            yZ = z => zeroZY - (Math.max(-zBound, Math.min(zBound, z)) / zBound) * (tier4H / 2);
            const yPos20 = yZ(2.0);
            const yPos10 = yZ(1.0);
            const yNeg10 = yZ(-1.0);
            const yNeg20 = yZ(-2.0);

            let t4Grid = `<line x1="${padLeft}" y1="${(t4Top - 8).toFixed(1)}" x2="${width - padRight}" y2="${(t4Top - 8).toFixed(1)}" stroke="rgba(255,255,255,0.08)" stroke-width="1"/>`;
            // Zone shading: Extreme Accumulation (> +2.0σ), Inflow (+1.0σ to +2.0σ), Outflow (-1.0σ to -2.0σ), Extreme Distribution (< -2.0σ)
            t4Grid += `<rect x="${padLeft}" y="${t4Top.toFixed(1)}" width="${chartW}" height="${Math.max(0, yPos20 - t4Top).toFixed(1)}" fill="rgba(34,211,238,0.10)"/>`;
            t4Grid += `<rect x="${padLeft}" y="${yPos20.toFixed(1)}" width="${chartW}" height="${Math.max(0, yPos10 - yPos20).toFixed(1)}" fill="rgba(34,211,238,0.035)"/>`;
            t4Grid += `<rect x="${padLeft}" y="${yNeg10.toFixed(1)}" width="${chartW}" height="${Math.max(0, yNeg20 - yNeg10).toFixed(1)}" fill="rgba(251,113,133,0.035)"/>`;
            t4Grid += `<rect x="${padLeft}" y="${yNeg20.toFixed(1)}" width="${chartW}" height="${Math.max(0, t4Bottom - yNeg20).toFixed(1)}" fill="rgba(251,113,133,0.10)"/>`;

            // Center baseline (0σ)
            t4Grid += `<line x1="${padLeft}" y1="${zeroZY.toFixed(1)}" x2="${width - padRight}" y2="${zeroZY.toFixed(1)}" stroke="rgba(255,255,255,0.30)" stroke-width="1.2"/>`;

            // Mild guidance lines (±1.0σ)
            t4Grid += `<line x1="${padLeft}" y1="${yPos10.toFixed(1)}" x2="${width - padRight}" y2="${yPos10.toFixed(1)}" stroke="rgba(255,255,255,0.12)" stroke-width="0.8" stroke-dasharray="2 3"/>`;
            t4Grid += `<line x1="${padLeft}" y1="${yNeg10.toFixed(1)}" x2="${width - padRight}" y2="${yNeg10.toFixed(1)}" stroke="rgba(255,255,255,0.12)" stroke-width="0.8" stroke-dasharray="2 3"/>`;

            // Extreme threshold lines (±2.0σ)
            t4Grid += `<line x1="${padLeft}" y1="${yPos20.toFixed(1)}" x2="${width - padRight}" y2="${yPos20.toFixed(1)}" stroke="rgba(34,211,238,0.55)" stroke-width="1.2" stroke-dasharray="4 2"/>`;
            t4Grid += `<line x1="${padLeft}" y1="${yNeg20.toFixed(1)}" x2="${width - padRight}" y2="${yNeg20.toFixed(1)}" stroke="rgba(251,113,133,0.55)" stroke-width="1.2" stroke-dasharray="4 2"/>`;

            // Tier 4 Subtitle & Y-Axis Labels
            t4Grid += `<text x="${padLeft}" y="${(t4Top - 2).toFixed(1)}" text-anchor="start" fill="rgba(255,255,255,0.4)" font-family="ui-monospace, monospace" font-size="8.5" font-weight="700" letter-spacing="0.04em">FLOW Z-SCORE OSCILLATOR · [${escapeHtml(this.flowZModelLabel.toUpperCase())}]</text>`;
            t4Grid += `<text x="${padLeft - 8}" y="${(zeroZY + 3).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="9">0σ</text>`;
            t4Grid += `<text x="${padLeft - 8}" y="${(yPos10 + 3).toFixed(1)}" text-anchor="end" fill="rgba(255,255,255,0.45)" font-family="ui-monospace, monospace" font-size="8.5">+1.0σ</text>`;
            t4Grid += `<text x="${padLeft - 8}" y="${(yPos20 + 3).toFixed(1)}" text-anchor="end" fill="#22d3ee" font-family="ui-monospace, monospace" font-size="9" font-weight="700">+2.0σ</text>`;
            t4Grid += `<text x="${padLeft - 8}" y="${(yNeg10 + 3).toFixed(1)}" text-anchor="end" fill="rgba(255,255,255,0.45)" font-family="ui-monospace, monospace" font-size="8.5">−1.0σ</text>`;
            t4Grid += `<text x="${padLeft - 8}" y="${(yNeg20 + 3).toFixed(1)}" text-anchor="end" fill="#fb7185" font-family="ui-monospace, monospace" font-size="9" font-weight="700">−2.0σ</text>`;

            t4Grid += `<text x="${(width - padRight - 8).toFixed(1)}" y="${(yPos20 - 4).toFixed(1)}" text-anchor="end" fill="#22d3ee" font-family="ui-monospace, monospace" font-size="8.5" font-weight="700" letter-spacing="0.04em">${width < 450 ? '+2σ SHOCK' : '+2.0σ SHOCK ACCUMULATION'}</text>`;
            t4Grid += `<text x="${(width - padRight - 8).toFixed(1)}" y="${(yNeg20 + 10).toFixed(1)}" text-anchor="end" fill="#fb7185" font-family="ui-monospace, monospace" font-size="8.5" font-weight="700" letter-spacing="0.04em">${width < 450 ? '−2σ DRAIN' : '−2.0σ DRAIN DISTRIBUTION'}</text>`;

            // Daily shock impulse stems / micro-bars with distinct regime color-coding
            const stemW = Math.max(1.2, Math.min(5.0, slot * 0.45));
            let dExtAcc = '', dExtDist = '', dElevAcc = '', dElevDist = '', dNorm = '';
            let shockCircles = '';
            let lastCircleX = -999;
            rows.forEach((r, i) => {
              const z = rawZ[i];
              if (z === null) return;
              const x = xScale(i);
              const y = yZ(z);
              const yTop = z >= 0 ? y : zeroZY;
              const yBot = z >= 0 ? zeroZY : y;
              const seg = `M${x.toFixed(1)} ${yBot.toFixed(1)}V${yTop.toFixed(1)}`;
              if (z >= 2.0) {
                dExtAcc += seg;
                if (x - lastCircleX >= 10 || slot >= 8) {
                  shockCircles += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${slot > 8 ? 2.6 : 1.8}" fill="#ffffff" stroke="#22d3ee" stroke-width="1.2"/>`;
                  lastCircleX = x;
                }
              } else if (z <= -2.0) {
                dExtDist += seg;
                if (x - lastCircleX >= 10 || slot >= 8) {
                  shockCircles += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${slot > 8 ? 2.6 : 1.8}" fill="#ffffff" stroke="#fb7185" stroke-width="1.2"/>`;
                  lastCircleX = x;
                }
              } else if (z >= 1.0) {
                dElevAcc += seg;
              } else if (z <= -1.0) {
                dElevDist += seg;
              } else {
                dNorm += seg;
              }
            });
            let shockStemsSvg = '';
            if (dNorm) shockStemsSvg += `<path d="${dNorm}" stroke="rgba(148,163,184,0.30)" stroke-width="${stemW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dElevAcc) shockStemsSvg += `<path d="${dElevAcc}" stroke="rgba(34,211,238,0.65)" stroke-width="${stemW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dElevDist) shockStemsSvg += `<path d="${dElevDist}" stroke="rgba(251,113,133,0.65)" stroke-width="${stemW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dExtAcc) shockStemsSvg += `<path d="${dExtAcc}" stroke="#22d3ee" stroke-width="${stemW.toFixed(1)}" stroke-linecap="butt"/>`;
            if (dExtDist) shockStemsSvg += `<path d="${dExtDist}" stroke="#fb7185" stroke-width="${stemW.toFixed(1)}" stroke-linecap="butt"/>`;
            shockStemsSvg += shockCircles;

            // 5-session smoothed trend baseline
            smoothZ = [];
            for (let i = 0; i < rows.length; i++) {
              let sum = 0, cnt = 0;
              for (let j = Math.max(0, i - 4); j <= i; j++) {
                const val = rawZ[j];
                if (val !== null) { sum += val; cnt++; }
              }
              smoothZ.push(cnt ? sum / cnt : null);
            }
            const smoothPoints = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yZ, smoothZ[i]) }));

            // Raw daily Z-Score waveform points and area paths
            const rawPoints = rows.map((r, i) => ({ x: xScale(i), y: finiteScale(yZ, rawZ[i]) }));
            const posZArea = areaPath(rawPoints.map(p => ({ x: p.x, y: p.y !== null ? Math.min(p.y, zeroZY) : zeroZY })), zeroZY);
            const negZArea = areaPath(rawPoints.map(p => ({ x: p.x, y: p.y !== null ? Math.max(p.y, zeroZY) : zeroZY })), zeroZY);

            let zPaths = `<defs>
              <linearGradient id="wb-z-pos" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#22d3ee" stop-opacity="0.30"/><stop offset="100%" stop-color="#22d3ee" stop-opacity="0.0"/></linearGradient>
              <linearGradient id="wb-z-neg" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#fb7185" stop-opacity="0.0"/><stop offset="100%" stop-color="#fb7185" stop-opacity="0.30"/></linearGradient>
              <linearGradient id="wb-z-stroke" x1="0" y1="${t4Top.toFixed(1)}" x2="0" y2="${t4Bottom.toFixed(1)}" gradientUnits="userSpaceOnUse">
                <stop offset="0%" stop-color="#22d3ee"/>
                <stop offset="28%" stop-color="#38bdf8"/>
                <stop offset="50%" stop-color="#cbd5e1"/>
                <stop offset="72%" stop-color="#fb923c"/>
                <stop offset="100%" stop-color="#fb7185"/>
              </linearGradient>
            </defs>`;
            if (posZArea) zPaths += `<path d="${posZArea}" fill="url(#wb-z-pos)"/>`;
            if (negZArea) zPaths += `<path d="${negZArea}" fill="url(#wb-z-neg)"/>`;

            // Daily shock trajectory line (height-responsive multi-regime gradient)
            zPaths += `<path d="${linePath(rawPoints)}" fill="none" stroke="url(#wb-z-stroke)" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"/>`;

            // Subtle 5-day smoothed trend line
            zPaths += `<path d="${linePath(smoothPoints)}" fill="none" stroke="rgba(255,255,255,0.45)" stroke-width="1.2" stroke-dasharray="3 3"/>`;

            tier4Svg = `<g class="flow-tier-4">${t4Grid}${shockStemsSvg}${zPaths}</g>`;
          }

          // --- Date Ticks at Bottom ---
          const tickIndices = dateTickIndices(rows.length, width);
          const dateTicksSvg = tickIndices.map(idx => {
            const x = xScale(idx);
            const anchor = idx === 0 ? 'start' : (idx === rows.length - 1 ? 'end' : 'middle');
            return `<text x="${x.toFixed(1)}" y="${(totalH - 8).toFixed(1)}" text-anchor="${anchor}" fill="${COLORS.subtle}" font-family="ui-monospace, monospace" font-size="10">${escapeHtml(axisDate(rows[idx].date))}</text>`;
          }).join('');

          this._flowWorkbenchScales = {
            xScale,
            yPrice: (showPrice && pricesCount) ? yPrice : null,
            yCum: (showCum && cumCount) ? yCum : null,
            yDaily: showDaily ? yDaily : null,
            yVel: hasTier3 ? yVel : null,
            vel20List: hasTier3 ? vel20List : null,
            base60List: hasTier3 ? base60List : null,
            accelList: hasTier3 ? accelList : null,
            yZ: hasTier4 ? yZ : null,
            smoothZ: hasTier4 ? smoothZ : null,
            rawZ: hasTier4 ? rawZ : null,
            padTop,
            runningY,
            totalH,
            hasTier1,
            hasTier2,
            hasTier3,
            hasTier4,
            showPrice,
            showCum,
            showDaily,
            showZ,
            showVelocity,
            isPctAum,
            aumTotal
          };

          this._flowWorkbenchBaseKey = baseKey;
          this._flowWorkbenchBaseSvg = `<svg viewBox="0 0 ${width} ${totalH}" data-pad-left="${padLeft}" data-pad-right="${padRight}" data-chart-width="${width}" role="img" aria-label="Synchronized Flow Studio" style="width:100%;height:auto;display:block">
            <title>Synchronized Flow Studio</title>
            ${tier1Svg}
            ${tier2Svg}
            ${tier3Svg}
            ${tier4Svg}
            ${dateTicksSvg}
            <!-- HOVER_OVERLAY -->
            <!-- MEASURE_BAND -->
          </svg>`;
        }

        let svgResult = this._flowWorkbenchBaseSvg;

        if (this.flowMeasureActive && this.flowMeasureStartIdx !== null && this.flowMeasureCurrentIdx !== null) {
          const m1 = Math.min(this.flowMeasureStartIdx, this.flowMeasureCurrentIdx);
          const m2 = Math.max(this.flowMeasureStartIdx, this.flowMeasureCurrentIdx);
          const x1 = xScale(m1);
          const x2 = xScale(m2);
          const bandW = Math.max(2, Math.abs(x2 - x1));
          const bandX = Math.min(x1, x2);
          const measureSvg = `<g class="flow-measure-band" pointer-events="none">
            <rect x="${bandX.toFixed(1)}" y="${padTop}" width="${bandW.toFixed(1)}" height="${(runningY - padTop).toFixed(1)}" fill="rgba(34,211,238,0.14)" stroke="#22d3ee" stroke-width="1.5" stroke-dasharray="3 3"/>
            <line x1="${bandX.toFixed(1)}" y1="${padTop}" x2="${bandX.toFixed(1)}" y2="${runningY}" stroke="#22d3ee" stroke-width="1.5"/>
            <line x1="${(bandX + bandW).toFixed(1)}" y1="${padTop}" x2="${(bandX + bandW).toFixed(1)}" y2="${runningY}" stroke="#22d3ee" stroke-width="1.5"/>
          </g>`;
          svgResult = svgResult.replace('<!-- MEASURE_BAND -->', measureSvg);
        } else {
          svgResult = svgResult.replace('<!-- MEASURE_BAND -->', '');
        }

        let hoverOverlay = '';
        if (this.flowHoverIndex !== null && !this.flowMeasureActive && this._flowWorkbenchScales && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const sc = this._flowWorkbenchScales;
          const hIdx = this.flowHoverIndex;
          const hRow = rows[hIdx];
          const hX = sc.xScale(hIdx);
          let hDots = '';

          if (sc.hasTier1) {
            if (sc.showPrice && hRow?.nav !== null && sc.yPrice) {
              const yp = sc.yPrice(hRow.nav);
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yp.toFixed(1)}" r="7" fill="none" stroke="rgba(192,132,252,0.35)" stroke-width="1.5" pointer-events="none"/>`;
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yp.toFixed(1)}" r="4.2" fill="#c084fc" stroke="#ffffff" stroke-width="1.8" pointer-events="none"/>`;
            }
            if (sc.showCum && hRow?.selectedCumulative !== null && sc.yCum) {
              const cVal = sc.isPctAum ? (hRow.selectedCumulative / sc.aumTotal) * 100 : hRow.selectedCumulative;
              const yc = sc.yCum(cVal);
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yc.toFixed(1)}" r="7" fill="none" stroke="rgba(52,211,153,0.35)" stroke-width="1.5" pointer-events="none"/>`;
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yc.toFixed(1)}" r="4.2" fill="#34d399" stroke="#ffffff" stroke-width="1.8" pointer-events="none"/>`;
            }
          }

          if (sc.hasTier2 && sc.showDaily && hRow?.flow !== null && sc.yDaily) {
            const fVal = sc.isPctAum ? (hRow.flow / sc.aumTotal) * 100 : hRow.flow;
            const yf = sc.yDaily(fVal);
            hDots += `<circle cx="${hX.toFixed(1)}" cy="${yf.toFixed(1)}" r="4" fill="${fVal >= 0 ? '#34d399' : '#fb7185'}" stroke="#ffffff" stroke-width="1.6" pointer-events="none"/>`;
          }

          if (sc.hasTier3 && sc.showVelocity && sc.yVel) {
            const v20 = sc.vel20List?.[hIdx];
            const b60 = sc.base60List?.[hIdx];
            const acc = sc.accelList?.[hIdx];
            if (v20 !== null && v20 !== undefined) {
              const yv = sc.yVel(v20);
              const v20Color = v20 >= 0 ? '#34d399' : '#fb7185';
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yv.toFixed(1)}" r="4.2" fill="${v20Color}" stroke="#ffffff" stroke-width="1.8" pointer-events="none"/>`;
            }
            if (b60 !== null && b60 !== undefined) {
              const yb = sc.yVel(b60);
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${yb.toFixed(1)}" r="3.6" fill="#fbbf24" stroke="#ffffff" stroke-width="1.5" pointer-events="none"/>`;
            }
            if (acc !== null && acc !== undefined) {
              const ya = sc.yVel(acc);
              const accColor = acc >= 0 ? '#34d399' : '#fb7185';
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${ya.toFixed(1)}" r="2.8" fill="${accColor}" pointer-events="none"/>`;
              const accStr = sc.isPctAum ? `${acc >= 0 ? '+' : ''}${acc.toFixed(1)}%` : formatMoney(acc);
              const accLabel = `Accel ${accStr}`;
              const pillW = accLabel.length * 6.2 + 8;
              const pillX = hX > width / 2 ? hX - pillW - 8 : hX + 8;
              hDots += `<g pointer-events="none">
                <rect x="${pillX.toFixed(1)}" y="${(ya - 8).toFixed(1)}" width="${pillW}" height="16" rx="3" fill="#090d16" stroke="${accColor}" stroke-width="1"/>
                <text x="${(pillX + pillW / 2).toFixed(1)}" y="${(ya + 3.5).toFixed(1)}" text-anchor="middle" fill="#ffffff" font-family="ui-monospace, monospace" font-size="9" font-weight="700">${escapeHtml(accLabel)}</text>
              </g>`;
            }
          }

          if (sc.hasTier4 && sc.showZ && sc.rawZ && sc.rawZ[hIdx] !== null && sc.yZ) {
            const rawVal = sc.rawZ[hIdx];
            const yz = sc.yZ(rawVal);
            const zColor = rawVal >= 2.0 ? '#22d3ee' : rawVal >= 1.0 ? '#38bdf8' : rawVal <= -2.0 ? '#fb7185' : rawVal <= -1.0 ? '#fb923c' : '#94a3b8';
            hDots += `<circle cx="${hX.toFixed(1)}" cy="${yz.toFixed(1)}" r="7" fill="none" stroke="${zColor}" stroke-width="1.5" opacity="0.45" pointer-events="none"/>`;
            hDots += `<circle cx="${hX.toFixed(1)}" cy="${yz.toFixed(1)}" r="4.2" fill="${zColor}" stroke="#ffffff" stroke-width="1.8" pointer-events="none"/>`;
            if (sc.smoothZ && sc.smoothZ[hIdx] !== null) {
              const ySm = sc.yZ(sc.smoothZ[hIdx]);
              hDots += `<circle cx="${hX.toFixed(1)}" cy="${ySm.toFixed(1)}" r="2.2" fill="rgba(255,255,255,0.85)" pointer-events="none"/>`;
            }
            const zLabel = `${rawVal >= 0 ? '+' : ''}${rawVal.toFixed(2)}σ`;
            const pillW = zLabel.length * 6.5 + 8;
            const pillX = hX > width / 2 ? hX - pillW - 8 : hX + 8;
            hDots += `<g pointer-events="none">
              <rect x="${pillX.toFixed(1)}" y="${(yz - 8).toFixed(1)}" width="${pillW}" height="16" rx="3" fill="#090d16" stroke="${zColor}" stroke-width="1"/>
              <text x="${(pillX + pillW / 2).toFixed(1)}" y="${(yz + 3.5).toFixed(1)}" text-anchor="middle" fill="#ffffff" font-family="ui-monospace, monospace" font-size="9" font-weight="700">${escapeHtml(zLabel)}</text>
            </g>`;
          }

          // Date tag pill at bottom
          hDots += `<rect x="${(hX - 34).toFixed(1)}" y="${(sc.totalH - 22).toFixed(1)}" width="68" height="15" rx="3" fill="#090d16" stroke="rgba(255,255,255,0.35)" stroke-width="1" pointer-events="none"/>`;
          hDots += `<text x="${hX.toFixed(1)}" y="${(sc.totalH - 11).toFixed(1)}" text-anchor="middle" fill="#ffffff" font-family="ui-monospace, monospace" font-size="9" font-weight="600" pointer-events="none">${escapeHtml(axisDate(hRow.date))}</text>`;

          hoverOverlay = `<g class="flow-hover-points" pointer-events="none">${hDots}</g>`;
        }

        return svgResult.replace('<!-- HOVER_OVERLAY -->', hoverOverlay);
      },

      get flowImpulseStats() {
        const rows = this.flowSelectedRows;
        if (!rows.length) return { sum20: null, sum60: null, baseline60: null, spread: null };
        const last = rows[rows.length - 1];
        const s20 = finiteNumber(last?.rollingSum20);
        const s60 = finiteNumber(last?.rollingSum60);
        const baseline60 = s60 !== null ? s60 / 3 : null;
        const spread = (s20 !== null && baseline60 !== null) ? s20 - baseline60 : null;
        return { sum20: s20, sum60: s60, baseline60, spread };
      },

      get flowImpulseRegimeBadge() {
        const { sum20, baseline60 } = this.flowImpulseStats;
        if (sum20 === null) return { state: 'BALANCED', label: 'NEUTRAL' };
        if (baseline60 === null) {
          if (sum20 > 0) return { state: 'ACCUMULATION', label: '20D INFLOW MOMENTUM' };
          if (sum20 < 0) return { state: 'DISTRIBUTION', label: '20D OUTFLOW PRESSURE' };
          return { state: 'BALANCED', label: '20D BALANCED' };
        }
        if (sum20 > 0 && baseline60 > 0) {
          if (sum20 >= baseline60) return { state: 'ACCUMULATION', label: 'INFLOW EXPANDING' };
          return { state: 'ACCUMULATION', label: 'INFLOW MODERATING' };
        }
        if (sum20 < 0 && baseline60 < 0) {
          if (sum20 <= baseline60) return { state: 'DISTRIBUTION', label: 'OUTFLOW EXPANDING' };
          return { state: 'DISTRIBUTION', label: 'OUTFLOW MODERATING' };
        }
        if (sum20 > 0 && baseline60 <= 0) {
          return { state: 'ACCUMULATION', label: 'ROTATION TO INFLOW' };
        }
        if (sum20 < 0 && baseline60 >= 0) {
          return { state: 'DISTRIBUTION', label: 'ROTATION TO OUTFLOW' };
        }
        return { state: 'BALANCED', label: 'FLOW BALANCED' };
      },

      get flowMultiHorizonImpulseChartSvg() {
        const rows = this.flowSelectedRows;
        const width = Math.max(280, Math.min(680, Math.round(this.flowChartWidth * 0.58)));
        const height = 215;
        if (rows.length < 5) return emptyChart(width, height, 'Rolling multi-horizon flow sums unavailable for this window.');
        const has20 = rows.some(r => r.rollingSum20 !== null);
        if (!has20) return emptyChart(width, height, 'Rolling multi-horizon flow sums unavailable for this window.');
        const frame = chartFrame({ records: rows, width, height, padding: { left: 60, right: 24, top: 20, bottom: 28 } });

        const has60 = rows.some(r => r.rollingSum60 !== null);
        const values = rows.flatMap(r => {
          const vals = [finiteNumber(r.rollingSum20)];
          if (has60 && r.rollingSum60 !== null) {
            vals.push(r.rollingSum60 / 3);
          }
          return vals;
        }).filter(v => v !== null);
        if (!values.length) return emptyChart(width, height, 'Rolling flow momentum unavailable.');

        const minVal = Math.min(...values);
        const maxVal = Math.max(...values);
        let yMin = Math.min(0, minVal);
        let yMax = Math.max(0, maxVal);
        if (yMax === 0 && yMin === 0) {
          yMax = 1; yMin = -1;
        } else if (yMin === 0) {
          yMin = -Math.max(1e5, yMax * 0.08);
          yMax = yMax * 1.06;
        } else if (yMax === 0) {
          yMax = Math.max(1e5, Math.abs(yMin) * 0.08);
          yMin = yMin * 1.06;
        } else {
          const rng = yMax - yMin;
          yMax += rng * 0.06;
          yMin -= rng * 0.06;
        }

        const yScale = value => frame.padding.top + frame.chartHeight - ((value - yMin) / (yMax - yMin)) * frame.chartHeight;
        const pts20 = rows.map((r, idx) => ({ x: frame.xScale(idx), y: finiteScale(yScale, r.rollingSum20) }));
        const pts60 = has60 ? rows.map((r, idx) => ({ x: frame.xScale(idx), y: r.rollingSum60 !== null ? finiteScale(yScale, r.rollingSum60 / 3) : null })) : [];

        // Grid lines: zero baseline, top, bottom
        const yZero = yScale(0);
        let grid = `<line x1="${frame.padding.left}" y1="${yZero.toFixed(1)}" x2="${width - frame.padding.right}" y2="${yZero.toFixed(1)}" stroke="rgba(255,255,255,0.24)" stroke-width="1.2"/>`;
        grid += `<text x="${frame.padding.left - 6}" y="${(yZero + 3.5).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="10">$0</text>`;

        const yTop = yScale(yMax);
        grid += `<line x1="${frame.padding.left}" y1="${yTop.toFixed(1)}" x2="${width - frame.padding.right}" y2="${yTop.toFixed(1)}" stroke="${COLORS.grid}" stroke-width="0.8"/>`;
        grid += `<text x="${frame.padding.left - 6}" y="${(yTop + 3.5).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="10">${escapeHtml(axisNumber(yMax))}</text>`;

        if (minVal < 0) {
          const yBot = yScale(yMin);
          grid += `<line x1="${frame.padding.left}" y1="${yBot.toFixed(1)}" x2="${width - frame.padding.right}" y2="${yBot.toFixed(1)}" stroke="${COLORS.grid}" stroke-width="0.8"/>`;
          grid += `<text x="${frame.padding.left - 6}" y="${(yBot + 3.5).toFixed(1)}" text-anchor="end" fill="${COLORS.subtle}" font-family="ui-monospace, SFMono-Regular, monospace" font-size="10">${escapeHtml(axisNumber(yMin))}</text>`;
        }

        // Clean area fill for 20D pace relative to zero
        const pos20Area = areaPath(pts20.map(p => ({ x: p.x, y: p.y !== null ? Math.min(p.y, yZero) : yZero })), yZero);
        const neg20Area = areaPath(pts20.map(p => ({ x: p.x, y: p.y !== null ? Math.max(p.y, yZero) : yZero })), yZero);
        let areaSvg = `<defs>
          <linearGradient id="impulse-pos-area" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#34d399" stop-opacity="0.14"/><stop offset="100%" stop-color="#34d399" stop-opacity="0.0"/></linearGradient>
          <linearGradient id="impulse-neg-area" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#fb7185" stop-opacity="0.0"/><stop offset="100%" stop-color="#fb7185" stop-opacity="0.14"/></linearGradient>
        </defs>`;
        if (pos20Area) areaSvg += `<path d="${pos20Area}" fill="url(#impulse-pos-area)"/>`;
        if (neg20Area) areaSvg += `<path d="${neg20Area}" fill="url(#impulse-neg-area)"/>`;

        // Clean lines: 60D baseline dashed, 20D solid emerald
        let linesSvg = '';
        if (has60 && pts60.length) {
          linesSvg += `<path d="${linePath(pts60)}" fill="none" stroke="#fbbf24" stroke-width="1.6" stroke-dasharray="3 3" opacity="0.85"/>`;
        }
        linesSvg += `<path d="${linePath(pts20)}" fill="none" stroke="${COLORS.positive}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>`;

        // End markers
        let endBadges = '';
        let last20Idx = -1;
        for (let i = rows.length - 1; i >= 0; i--) {
          if (pts20[i]?.y !== null) { last20Idx = i; break; }
        }
        if (last20Idx >= 0) {
          const endX = frame.xScale(last20Idx);
          endBadges += `<circle cx="${endX.toFixed(1)}" cy="${pts20[last20Idx].y.toFixed(1)}" r="3.5" fill="#34d399" stroke="#090d16" stroke-width="1.2"/>`;
          if (has60 && pts60[last20Idx]?.y !== null) {
            endBadges += `<circle cx="${endX.toFixed(1)}" cy="${pts60[last20Idx].y.toFixed(1)}" r="3" fill="#fbbf24" stroke="#090d16" stroke-width="1.2"/>`;
          }
        }

        // Hover overlay: single clean dot on active series point, NO crosshair
        let overlay = '';
        if (this.flowHoverIndex !== null && this.flowHoverChart === 'impulse' && this.flowHoverIndex >= 0 && this.flowHoverIndex < rows.length) {
          const hRow = rows[this.flowHoverIndex];
          const x = frame.xScale(this.flowHoverIndex);
          const s20 = finiteNumber(hRow.rollingSum20);
          const s60 = finiteNumber(hRow.rollingSum60);

          let dots = '';
          if (s20 !== null) {
            const y20 = yScale(s20);
            dots += `<circle cx="${x.toFixed(1)}" cy="${y20.toFixed(1)}" r="4.5" fill="#34d399" stroke="#ffffff" stroke-width="1.8"/>`;
          }
          if (has60 && s60 !== null) {
            const y60 = yScale(s60 / 3);
            dots += `<circle cx="${x.toFixed(1)}" cy="${y60.toFixed(1)}" r="4" fill="#fbbf24" stroke="#ffffff" stroke-width="1.6"/>`;
          }

          if (dots) {
            overlay = `<g class="flow-hover-points" pointer-events="none">${dots}</g>`;
          }
        }

        return `<svg viewBox="0 0 ${width} ${height}" data-pad-left="${frame.padding.left}" data-pad-right="${frame.padding.right}" data-chart-width="${width}" role="img" aria-label="20D and 60D rolling net flow momentum">${areaSvg}${grid}${linesSvg}${endBadges}${overlay}${frame.dateTicks}</svg>`;
      },

      async init() {
        this.flowDestroyed = false;
        this._flowHostTimer = null;
        const remeasure = () => { clearTimeout(this._flowHostTimer); this._flowHostTimer = setTimeout(() => this._flowMeasureChartHost(), 60); };
        if (typeof ResizeObserver !== 'undefined' && this.$el) {
          this._flowHostObserver = new ResizeObserver(remeasure);
          this._flowHostObserver.observe(this.$el);
        }
        if (this.$watch) { this.$watch('flowViewMode', remeasure); this.$watch('flowInitialLoading', remeasure); }
        // Touch has no mouseleave: drop chart tooltips on scroll or a tap outside the chart.
        this._flowTipDismiss = () => { if (this.flowChartTooltip?.visible) this.flowChartPointerLeave(); };
        this._flowTipTouch = (e) => { if (!e.target.closest?.('.flow-workbench-chart, .flow-chart, svg')) this._flowTipDismiss(); };
        window.addEventListener('scroll', this._flowTipDismiss, { passive: true });
        document.addEventListener('touchstart', this._flowTipTouch, { passive: true });
        this._flowReadUrl();
        this.flowHistoryHandler = event => reconcileFlowHistory(this, event.detail?.search || window.location.search);
        this._vsYearsHandler = (e) => {
          this.vsAvailableYears = (e.detail && e.detail.years) || [];
        };
        this._vsRangeHandler = (e) => {
          if (e.detail && e.detail.range) {
            this.vsRange = e.detail.range;
          }
        };
        this._tpTickerHandler = (e) => {
          const tk = e.detail && e.detail.ticker;
          if (tk && tk !== this.flowTicker) {
            this.selectFlowTicker(tk, { writeUrl: true, push: true, switchToStudio: false });
          }
        };
        window.addEventListener('flow-historychange', this.flowHistoryHandler);
        window.addEventListener('volume-studies-years', this._vsYearsHandler);
        window.addEventListener('volume-studies-range', this._vsRangeHandler);
        window.addEventListener('trough-peak-ticker', this._tpTickerHandler);
        this._flowBootstrap();
      },

      destroy() {
        this._flowDestroy();
      },

      _flowDestroy() {
        this._flowHostObserver?.disconnect();
        if (this._flowTipDismiss) window.removeEventListener('scroll', this._flowTipDismiss);
        if (this._flowTipTouch) document.removeEventListener('touchstart', this._flowTipTouch);
        this.flowDestroyed = true;
        if (this.flowHistoryHandler) window.removeEventListener('flow-historychange', this.flowHistoryHandler);
        if (this._vsYearsHandler) window.removeEventListener('volume-studies-years', this._vsYearsHandler);
        if (this._vsRangeHandler) window.removeEventListener('volume-studies-range', this._vsRangeHandler);
        if (this._tpTickerHandler) window.removeEventListener('trough-peak-ticker', this._tpTickerHandler);
        this.flowHistoryHandler = null;
        this._vsYearsHandler = null;
        this._vsRangeHandler = null;
        this._tpTickerHandler = null;
        if (this._liveQuotesInterval) {
          clearInterval(this._liveQuotesInterval);
          this._liveQuotesInterval = null;
        }
        if (this._liveQuotesAbort) {
          this._liveQuotesAbort.abort();
          this._liveQuotesAbort = null;
        }
        if (this.flowAbortController) this.flowAbortController.abort();
        for (const controller of this.flowBootstrapControllers) controller.abort();
        this.flowBootstrapControllers = [];
        this.flowRequestId += 1;
        this.flowAbortController = null;
        this.flowData = null;
        this.flowDataState = 'pending';
        this.flowDataError = '';
        this.flowSearchOpen = false;
        this.flowSearchActiveIndex = -1;
        this._flowMetricCacheKey = '';
        this._flowMetricCache = null;
        this._flowWorkbenchBaseKey = '';
        this._flowWorkbenchBaseSvg = '';
        if (this._flowUrlTimer) {
          clearTimeout(this._flowUrlTimer);
          this._flowUrlTimer = null;
        }
        if (this._rangeRaf) {
          cancelAnimationFrame(this._rangeRaf);
          this._rangeRaf = null;
        }
      },

      async _flowBootstrap() {
        this.flowInitialLoading = true;
        this.flowCatalogError = '';
        this.flowManifestError = '';
        try {
          const catalogController = new AbortController();
          const manifestController = new AbortController();
          this.flowBootstrapControllers.push(catalogController, manifestController);
          const catalogPromise = fetch('data/flows/catalog.json', { signal: catalogController.signal })
            .then(async response => {
              if (!response.ok) throw new Error(`Catalog request returned ${response.status}.`);
              const payload = await response.json();
              const primary = Array.isArray(payload?.instruments) ? payload.instruments : [];
              const featured = primary.filter(item => item?.featured).length;
              const tickers = new Set(primary.map(item => String(item?.ticker || '').toUpperCase()));
              if (primary.length !== 175 || featured !== 24 || tickers.size !== 175) {
                throw new Error('Local catalog export failed its 175-instrument, 24-featured integrity checks.');
              }
              return payload;
            });
          const manifestPromise = fetch('data/flows/manifest.json', { signal: manifestController.signal })
            .then(async response => {
              if (!response.ok) throw new Error(`Local coverage manifest request returned ${response.status}.`);
              const payload = await response.json();
              const entries = payload?.etfs && typeof payload.etfs === 'object' ? payload.etfs : {};
              if (payload?.complete !== true || payload?.status !== 'complete' || payload?.counts?.instruments !== 175 || Object.keys(entries).length !== 175 || payload?.source?.network_fetch !== false) {
                throw new Error('Local coverage manifest failed its 175-instrument completeness checks.');
              }
              return payload;
            });
          const volumePromise = fetch('data/flows/volume.json')
            .then(async response => response.ok ? response.json() : null)
            .catch(() => null);
          const [catalogResult, manifestResult, volumeResult] = await Promise.allSettled([catalogPromise, manifestPromise, volumePromise]);
          this.flowBootstrapControllers = [];
          if (this.flowDestroyed) return;
          if (volumeResult.status === 'fulfilled' && volumeResult.value) {
            this.flowVolumeCache = volumeResult.value;
          }
          if (catalogResult.status === 'fulfilled' && catalogResult.value && Array.isArray(catalogResult.value.instruments)) {
            this.flowCatalog = catalogResult.value;
            this._flowEntryMap = Object.fromEntries(this.flowAllEntries.map(item => [item.ticker, item]));
          } else {
            this.flowCatalogError = catalogResult.status === 'rejected' ? String(catalogResult.reason?.message || catalogResult.reason) : 'The curated catalog is empty.';
          }
          if (manifestResult.status === 'fulfilled' && manifestResult.value && typeof manifestResult.value === 'object') {
            this.flowManifest = manifestResult.value;
          } else {
            this.flowManifestError = manifestResult.status === 'rejected' ? String(manifestResult.reason?.message || manifestResult.reason) : 'The coverage manifest is empty.';
          }
        } catch (error) {
          this.flowCatalogError = String(error?.message || error || 'Catalog bootstrap failed.');
        } finally {
          this.flowInitialLoading = false;
        }
        if (this.flowCatalogError) return;
        this.refreshLiveQuotes();
        if (
          !this._liveQuotesInterval &&
          typeof window !== 'undefined' &&
          /^https?:$/i.test(String(window.location?.protocol || '')) &&
          typeof document !== 'undefined' &&
          typeof document.visibilityState === 'string' &&
          typeof setInterval === 'function'
        ) {
          this._liveQuotesInterval = setInterval(() => {
            if (this.flowDestroyed) return;
            if (document.visibilityState === 'visible') {
              this.refreshLiveQuotes();
            }
          }, LIVE_QUOTES_POLL_MS);
        }
        const requested = this.flowTicker;
        const initialTicker = this._flowEntryMap[requested] ? requested : (this.flowFeaturedInstruments[0]?.ticker || this.flowPrimaryInstruments[0]?.ticker || '');
        await this.selectFlowTicker(initialTicker, { writeUrl: false, push: false });
        if (this.flowViewMode === 'volume_studies' && typeof VolumeStudies !== 'undefined') {
          const opts = { catalogInstruments: this.flowCatalog?.instruments, liveQuotes: this.flowLiveQuotesPayload };
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => VolumeStudies.loadTicker(initialTicker, opts));
          } else {
            VolumeStudies.loadTicker(initialTicker, opts);
          }
        }
        if (this.flowViewMode === 'macd_strategy' && typeof MACDStrategy !== 'undefined') {
          if (this.flowLiveQuotesPayload && typeof MACDStrategy.setLiveQuotes === 'function') {
            MACDStrategy.setLiveQuotes(this.flowLiveQuotesPayload);
          }
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => MACDStrategy.mount(initialTicker));
          } else {
            MACDStrategy.mount(initialTicker);
          }
        }
        if (this.flowViewMode === 'trough_peak' && typeof TroughPeak !== 'undefined') {
          const opts = { catalogInstruments: this.flowCatalog?.instruments };
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => TroughPeak.mount(initialTicker, opts));
          } else {
            TroughPeak.mount(initialTicker, opts);
          }
        }
      },

      flowChartTabAvailable(key) {
        return CHART_TABS.some(tab => tab.key === key) && (key !== 'price' || this.flowPriceAvailable);
      },

      flowEnsureChartTab() {
        if (!this.flowData || this.flowChartTabAvailable(this.flowChartTab)) return false;
        const unavailable = this.flowChartTab;
        this.flowChartTab = 'daily';
        this.flowChartMessage = unavailable === 'price' ? 'Price and flow is unavailable for this selected window.' : '';
        return true;
      },

      flowSetChartTab(key, focusButton, writeUrl) {
        const known = CHART_TABS.some(tab => tab.key === key);
        if (!known) return false;
        if (!this.flowChartTabAvailable(key)) {
          this.flowChartMessage = key === 'price' ? 'Price and flow is unavailable for this selected window.' : 'This analysis view is unavailable for the selected window.';
          if (focusButton && typeof this.$nextTick === 'function') {
            this.$nextTick(() => document.getElementById(`flow-chart-tab-${key}`)?.focus());
          }
          return false;
        }
        this.flowChartTab = key;
        if (key === 'price' && this.flowPriceAvailable) {
          this.flowPriceEnabled = true;
        }
        this.flowChartMessage = '';
        this.flowChartTooltip = { visible: false, index: this.flowChartTooltip.index };
        if (focusButton && typeof this.$nextTick === 'function') {
          this.$nextTick(() => document.getElementById(`flow-chart-tab-${key}`)?.focus());
        }
        if (writeUrl !== false) this._flowWriteUrl(false);
        return true;
      },

      flowChartTabKeydown(event, index) {
        const tabs = CHART_TABS;
        let currentIndex = tabs.findIndex(tab => tab.key === this.flowChartTab);
        if (currentIndex < 0) currentIndex = Math.max(0, Math.min(index, tabs.length - 1));
        let nextIndex = currentIndex;
        if (event.key === 'ArrowRight' || event.key === 'ArrowDown') nextIndex = (currentIndex + 1) % tabs.length;
        else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') nextIndex = (currentIndex - 1 + tabs.length) % tabs.length;
        else if (event.key === 'Home') nextIndex = 0;
        else if (event.key === 'End') nextIndex = tabs.length - 1;
        else return;
        event.preventDefault();
        this.flowSetChartTab(tabs[nextIndex].key, true, true);
      },

      flowChartPointerMove(event) {
        const rows = this.flowSelectedRows;
        if (!rows.length) return;
        let index = rows.length - 1;
        const clientX = Number.isFinite(event?.clientX) ? event.clientX : null;
        const clientY = Number.isFinite(event?.clientY) ? event.clientY : null;
        const target = event?.currentTarget;
        const isImpulse = Boolean(target?.classList?.contains('flow-impulse-chart') || target?.closest?.('.flow-impulse-chart'));
        const isPrice = Boolean(target?.classList?.contains('flow-price-chart') || target?.closest?.('.flow-price-chart') || target?.getAttribute?.('data-chart') === 'price');
        this.flowHoverChart = isPrice ? 'price' : isImpulse ? 'impulse' : 'main';
        if (event?.type === 'mousemove' && clientX !== null) {
          const svg = target?.querySelector?.('svg') || target;
          const rect = svg?.getBoundingClientRect?.();
          if (rect?.width && rows.length > 1) {
            const rawPadLeft = svg?.getAttribute?.('data-pad-left');
            const rawPadRight = svg?.getAttribute?.('data-pad-right');
            const rawChartW = svg?.getAttribute?.('data-chart-width');
            if (rawPadLeft !== null && rawPadLeft !== undefined && rawChartW) {
              const svgW = Number(rawChartW) || 1;
              const padL = Number(rawPadLeft) || 0;
              const padR = Number(rawPadRight) || 0;
              const screenPadL = (padL / svgW) * rect.width;
              const screenPadR = (padR / svgW) * rect.width;
              const screenChartW = rect.width - screenPadL - screenPadR;
              const relX = clientX - rect.left;
              const frac = Math.max(0, Math.min(1, (relX - screenPadL) / (screenChartW || 1)));
              index = Math.round(frac * (rows.length - 1));
            } else {
              index = Math.round(((clientX - rect.left) / rect.width) * (rows.length - 1));
            }
          }
        }
        const clamped = Math.max(0, Math.min(rows.length - 1, index));
        this.flowHoverIndex = clamped;
        this.flowChartTooltip = {
          visible: true,
          index: clamped,
          x: clientX,
          y: clientY
        };
      },

      flowChartPointerLeave() {
        this.flowHoverIndex = null;
        this.flowHoverChart = null;
        this.flowChartTooltip = { ...this.flowChartTooltip, visible: false };
      },

      flowChartFocus(event) {
        if (!this.flowSelectedRows.length) return;
        const target = event?.currentTarget;
        const isImpulse = Boolean(target?.classList?.contains('flow-impulse-chart') || target?.closest?.('.flow-impulse-chart'));
        const isPrice = Boolean(target?.classList?.contains('flow-price-chart') || target?.closest?.('.flow-price-chart') || target?.getAttribute?.('data-chart') === 'price');
        this.flowHoverChart = isPrice ? 'price' : isImpulse ? 'impulse' : 'main';
        const clamped = this.flowSelectedRows.length - 1;
        this.flowHoverIndex = clamped;
        this.flowChartTooltip = {
          visible: true,
          index: clamped
        };
      },

      get flowChartTooltipStyle() {
        if (!this.flowChartTooltip || !this.flowChartTooltip.visible) {
          return 'display: none;';
        }
        const offsetX = 16;
        const offsetY = 16;
        const boxWidth = 320;
        const boxHeight = 85;
        const viewportWidth = typeof window !== 'undefined' ? window.innerWidth : 1024;
        const viewportHeight = typeof window !== 'undefined' ? window.innerHeight : 768;
        let left = (this.flowChartTooltip.x || 0) + offsetX;
        let top = (this.flowChartTooltip.y || 0) + offsetY;
        if (left + boxWidth > viewportWidth - 8) {
          left = Math.max(8, (this.flowChartTooltip.x || 0) - boxWidth - offsetX);
        }
        if (top + boxHeight > viewportHeight - 8) {
          top = Math.max(8, (this.flowChartTooltip.y || 0) - boxHeight - offsetY);
        }
        return `left: ${Math.round(left)}px; top: ${Math.round(top)}px;`;
      },

      get flowChartTooltipText() {
        if (!this.flowChartTooltip.visible) return '';
        const row = this.flowSelectedRows[this.flowChartTooltip.index];
        if (!row) return '';
        if (this.flowHoverChart === 'impulse') {
          const s20 = finiteNumber(row.rollingSum20);
          const s60 = finiteNumber(row.rollingSum60);
          const b60 = s60 !== null ? s60 / 3 : null;
          const spread = (s20 !== null && b60 !== null) ? s20 - b60 : null;
          const spreadStr = spread !== null ? `${spread >= 0 ? '+' : ''}${formatMoney(spread)}` : '—';
          const line1 = `${this.flowTicker || 'ETF'} · ${row.date || ''}`;
          if (b60 !== null) {
            const line2 = `20D Flow: ${formatMoney(s20)}  ·  60D Baseline: ${formatMoney(b60)}`;
            const line3 = `Velocity vs Baseline: ${spreadStr} (${spread >= 0 ? 'Expanding' : 'Moderating'})`;
            return `${line1}\n${line2}\n${line3}`;
          }
          const line2 = `20D Flow: ${formatMoney(s20)}`;
          const line3 = `Tactical 20-session net flow momentum`;
          return `${line1}\n${line2}\n${line3}`;
        }
        const line1 = row.date || '';
        const pricePart = (row.nav !== null && Number.isFinite(row.nav)) ? `Price $${row.nav.toFixed(2)}  ·  ` : '';
        const line2 = `${pricePart}Daily flow ${formatMoney(row.flow)}`;
        const zVal = this.flowActiveZScore ? this.flowActiveZScore(row) : finiteNumber(row.priorOnlyZScore);
        const zTag = zVal === null ? '' : zVal >= 1.5 ? ' (Acc)' : zVal <= -1.5 ? ' (Dist)' : '';
        const zModelTag = this.flowZModelLabel ? ` [${this.flowZModelLabel}]` : '';
        const zStr = zVal === null ? '—' : `${zVal >= 0 ? '+' : ''}${zVal.toFixed(2)}σ${zTag}${zModelTag}`;
        let line3 = `20D Mean ${formatMoney(row.rollingMean20)}  ·  10D %ile ${formatPercent(row.percentile10)}  ·  Z ${zStr}`;
        if (this.flowWorkbenchVelocityEnabled) {
          const s20 = finiteNumber(row.rollingSum20);
          const s60 = finiteNumber(row.rollingSum60);
          const b60 = s60 !== null ? s60 / 3 : null;
          const acc = (s20 !== null && b60 !== null) ? s20 - b60 : null;
          if (s20 !== null) {
            const paceTag = s20 >= 0 ? ' (Inflow)' : ' (Outflow)';
            const accStr = acc !== null ? `  ·  Accel ${formatMoney(acc)}` : '';
            line3 += `\n20D Pace ${formatMoney(s20)}${paceTag}${accStr}`;
          }
        }
        // Factual context, not a judgement: when a large print is followed by a large print the
        // other way, say what the next day reported. Values are always shown as the source reports.
        const nextRow = this.flowSelectedRows[this.flowChartTooltip.index + 1];
        const f0 = finiteNumber(row.flow), f1 = nextRow ? finiteNumber(nextRow.flow) : null;
        const typical = Math.abs(finiteNumber(row.rollingMean20) || 0);
        if (f0 !== null && f1 !== null && f0 * f1 < 0 && Math.abs(f1) >= 0.5 * Math.abs(f0) && Math.abs(f0) >= Math.max(3 * typical, 1e6)) {
          line3 += `\nNext day (${nextRow.date}): ${formatMoney(f1)}`;
        }
        return `${line1}\n${line2}\n${line3}`;
      },

      flowSearch() {
        this.flowSearchOpen = true;
        this.flowSearchActiveIndex = -1;
      },

      flowSearchDown() {
        this.flowSearchOpen = true;
        const count = this.flowSearchResults.length;
        if (!count) return;
        this.flowSearchActiveIndex = (this.flowSearchActiveIndex + 1) % count;
      },

      flowSearchUp() {
        this.flowSearchOpen = true;
        const count = this.flowSearchResults.length;
        if (!count) return;
        this.flowSearchActiveIndex = this.flowSearchActiveIndex <= 0 ? count - 1 : this.flowSearchActiveIndex - 1;
      },

      flowSearchEnter() {
        const result = this.flowSearchResults[Math.max(0, this.flowSearchActiveIndex)];
        if (!result) return;
        this.selectFlowTicker(result.item.ticker, { writeUrl: true, push: true });
      },

      chooseFlowResult(result) {
        if (!result?.item?.ticker) return;
        this.selectFlowTicker(result.item.ticker, { writeUrl: true, push: true });
      },

      clearFlowSearch() {
        this.flowSearchQuery = '';
        this.flowSearchActiveIndex = -1;
        this.flowSearchOpen = true;
        this.$nextTick(() => document.getElementById('flow-catalog-search')?.focus());
      },

      async selectFlowTicker(ticker, options) {
        const normalized = String(ticker || '').trim().toUpperCase();
        const settings = options || {};
        if (settings.switchToStudio) this.flowViewMode = 'studio';
        if (!normalized || !this._flowEntryMap[normalized]) {
          if (this.flowAbortController) this.flowAbortController.abort();
          this.flowRequestId += 1;
          this.flowAbortController = null;
          this.flowTicker = normalized;
          this.flowData = null;
          this.flowDataState = 'unavailable';
          this.flowDataError = 'This ticker is not in the curated local catalog.';
          this._flowMetricCacheKey = '';
          this._flowMetricCache = null;
          if (settings.writeUrl !== false) this._flowWriteUrl(Boolean(settings.push));
          return;
        }
        this.flowTicker = normalized;
        this.flowSearchOpen = false;
        this.flowSearchQuery = '';
        this.flowSearchActiveIndex = -1;
        this._syncSwitcherSelects();
        if (typeof VolumeStudies !== 'undefined' && (this.flowViewMode === 'volume_studies' || VolumeStudies.state.ticker)) {
          const opts = { catalogInstruments: this.flowCatalog?.instruments, liveQuotes: this.flowLiveQuotesPayload };
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => VolumeStudies.loadTicker(normalized, opts));
          } else {
            VolumeStudies.loadTicker(normalized, opts);
          }
        }
        if (typeof MACDStrategy !== 'undefined' && (this.flowViewMode === 'macd_strategy' || MACDStrategy.state.activeTicker)) {
          if (this.flowLiveQuotesPayload && typeof MACDStrategy.setLiveQuotes === 'function') {
            MACDStrategy.setLiveQuotes(this.flowLiveQuotesPayload);
          }
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => MACDStrategy.setTicker(normalized));
          } else {
            MACDStrategy.setTicker(normalized);
          }
        }
        if (typeof TroughPeak !== 'undefined' && (this.flowViewMode === 'trough_peak' || TroughPeak.state.activeTicker)) {
          const opts = { catalogInstruments: this.flowCatalog?.instruments };
          if (typeof this.$nextTick === 'function') {
            this.$nextTick(() => TroughPeak.mount(normalized, opts));
          } else {
            TroughPeak.mount(normalized, opts);
          }
        }
        await this._flowLoadTicker(normalized, settings.writeUrl !== false, Boolean(settings.push));
      },

      async _flowLoadTicker(ticker, writeUrl, push) {
        const item = this._flowEntryMap[ticker];
        if (!item) return;
        if (this.flowAbortController) this.flowAbortController.abort();
        const requestId = ++this.flowRequestId;
        const controller = new AbortController();
        let timedOut = false;
        let timeoutId = null;
        this.flowAbortController = controller;
        this.flowDataError = '';
        this.flowData = null;
        this.flowDataState = 'loading';
        this._flowMetricCacheKey = '';
        this._flowMetricCache = null;
        const manifestEntry = this.flowManifest?.etfs?.[ticker] || null;
        const revision = expectedRevision(manifestEntry, this.flowCatalog?.catalog_version);
        const cached = FLOW_CACHE.get(cacheKey(ticker, revision));
        if (cached) {
          this.flowData = cached;
          this.flowDataState = cached.state;
          this.flowAbortController = null;
          this.flowResolvedStates = { ...this.flowResolvedStates, [ticker]: cached.state };
          this._flowApplyUrlRange();
          this.flowPriceEnabled = this.flowPriceEnabled && this.flowPriceAvailable;
          const chartChanged = this.flowEnsureChartTab();
          if (writeUrl || chartChanged) this._flowWriteUrl(push);
          return;
        }
        timeoutId = setTimeout(() => {
          timedOut = true;
          controller.abort();
        }, 15000);
        try {
          const response = await fetch(`data/flows/${encodeURIComponent(ticker)}.json?revision=${encodeURIComponent(revision)}`, { signal: controller.signal });
          if (requestId !== this.flowRequestId) return;
          if (response.status === 404) {
            this.flowDataState = 'pending';
            this.flowDataError = 'No checked-in source history is available yet. Analytics remain unavailable.';
            this.flowResolvedStates = { ...this.flowResolvedStates, [ticker]: 'pending' };
            this._flowSetDefaultRange();
            if (writeUrl) this._flowWriteUrl(push);
            return;
          }
          if (response.status === 410) {
            this.flowDataState = 'unavailable';
            this.flowDataError = 'Source history is unavailable for this catalog row.';
            this.flowResolvedStates = { ...this.flowResolvedStates, [ticker]: 'unavailable' };
            if (writeUrl) this._flowWriteUrl(push);
            return;
          }
          if (!response.ok) throw new Error(`Source history request returned ${response.status}.`);
          const payload = await response.json();
          if (requestId !== this.flowRequestId) return;
          const normalized = normalizeFlowPayload(payload, item, manifestEntry);
          FLOW_CACHE.set(cacheKey(ticker, revision), normalized);
          FLOW_CACHE.set(cacheKey(ticker, normalized.revision), normalized);
          this.flowData = normalized;
          this.flowDataState = normalized.state;
          this.flowResolvedStates = { ...this.flowResolvedStates, [ticker]: normalized.state };
          this._flowApplyUrlRange();
          if (typeof window !== 'undefined') setTimeout(() => this._syncRangeInputs(), 0);
          this.flowPriceEnabled = this.flowPriceEnabled && this.flowPriceAvailable;
          const chartChanged = this.flowEnsureChartTab();
          if (writeUrl || chartChanged) this._flowWriteUrl(push);
        } catch (error) {
          if (requestId !== this.flowRequestId) return;
          if (error?.name === 'AbortError' && !timedOut) return;
          this.flowDataState = 'error';
          this.flowDataError = timedOut ? 'Static file request timed out.' : String(error?.message || error);
          this.flowResolvedStates = { ...this.flowResolvedStates, [ticker]: 'error' };
          if (writeUrl) this._flowWriteUrl(push);
        } finally {
          if (timeoutId !== null) clearTimeout(timeoutId);
          if (requestId === this.flowRequestId) this.flowAbortController = null;
        }
      },

      retryFlowData() {
        if (this.flowTicker) this._flowLoadTicker(this.flowTicker, true, false);
      },

      _flowSetDefaultRange() {
        const count = this.flowData?.records?.length || 0;
        this.flowEndIndex = Math.max(0, count - 1);
        this.flowStartIndex = 0;
        this.flowRangePreset = 'max';
        this._syncRangeInputs();
      },

      _flowApplyUrlRange() {
        const records = this.flowData?.records || [];
        if (!records.length) {
          this.flowStartIndex = 0;
          this.flowEndIndex = 0;
          this._syncRangeInputs();
          return;
        }
        const params = new URLSearchParams(window.location.search);
        const startDate = params.get('start');
        const endDate = params.get('end');
        if (startDate && endDate) {
          const startIndex = records.findIndex(record => record.date >= startDate);
          let endIndex = -1;
          for (let index = records.length - 1; index >= 0; index -= 1) {
            if (records[index].date <= endDate) {
              endIndex = index;
              break;
            }
          }
          if (startIndex >= 0 && endIndex >= startIndex) {
            this.flowStartIndex = startIndex;
            this.flowEndIndex = endIndex;
            this.flowRangePreset = 'custom';
            this._syncRangeInputs();
            return;
          }
        }
        const preset = params.get('range');
        this.flowSetRangePreset(RANGE_PRESETS.some(item => item.key === preset) ? preset : '1y', false);
      },

      flowSetRangePreset(preset, writeUrl) {
        const records = this.flowData?.records || [];
        const count = records.length;
        if (!count) return;
        const definition = RANGE_PRESETS.find(item => item.key === preset) || RANGE_PRESETS.find(item => item.key === 'max');
        const selectedCount = definition.count === null ? count : Math.min(count, definition.count);
        this.flowStartIndex = Math.max(0, count - selectedCount);
        this.flowEndIndex = count - 1;
        this.flowRangePreset = preset;
        this.flowEnsureChartTab();
        this._syncRangeInputs();
        if (writeUrl !== false) this._flowWriteUrl(false);
      },

      _scheduleRangeUpdate(nextStart, nextEnd) {
        if (nextStart !== undefined && nextStart !== null) this._pendingStart = nextStart;
        if (nextEnd !== undefined && nextEnd !== null) this._pendingEnd = nextEnd;
        if (!this._rangeRaf) {
          const rafFn = typeof requestAnimationFrame !== 'undefined' ? requestAnimationFrame : (cb) => setTimeout(cb, 16);
          this._rangeRaf = rafFn(() => {
            this._rangeRaf = null;
            const targetStart = (this._pendingStart !== undefined && this._pendingStart !== null) ? this._pendingStart : this.flowStartIndex;
            const targetEnd = (this._pendingEnd !== undefined && this._pendingEnd !== null) ? this._pendingEnd : this.flowEndIndex;
            this._pendingStart = null;
            this._pendingEnd = null;
            if (targetStart !== this.flowStartIndex || targetEnd !== this.flowEndIndex) {
              this.flowStartIndex = targetStart;
              this.flowEndIndex = targetEnd;
              this.flowRangePreset = 'custom';
              this.flowEnsureChartTab();
              this._syncRangeInputs();
              this._flowScheduleUrlWrite();
            }
          });
        }
      },

      flowSetStartIndex(value) {
        const count = this.flowData?.records?.length || 0;
        if (!count) return;
        const minimumWindow = count > 1 ? 2 : 1;
        const currentEnd = (this._pendingEnd !== undefined && this._pendingEnd !== null) ? this._pendingEnd : this.flowEndIndex;
        const next = Math.max(0, Math.min(Math.trunc(Number(value) || 0), currentEnd - minimumWindow + 1));
        if (this.flowActiveThumb) {
          this._scheduleRangeUpdate(next, null);
        } else {
          if (next === this.flowStartIndex) return;
          this.flowStartIndex = next;
          this.flowRangePreset = 'custom';
          this.flowEnsureChartTab();
          this._syncRangeInputs();
          this._flowScheduleUrlWrite();
        }
      },

      flowSetEndIndex(value) {
        const count = this.flowData?.records?.length || 0;
        if (!count) return;
        const minimumWindow = count > 1 ? 2 : 1;
        const currentStart = (this._pendingStart !== undefined && this._pendingStart !== null) ? this._pendingStart : this.flowStartIndex;
        const next = Math.min(count - 1, Math.max(Math.trunc(Number(value) || 0), currentStart + minimumWindow - 1));
        if (this.flowActiveThumb) {
          this._scheduleRangeUpdate(null, next);
        } else {
          if (next === this.flowEndIndex) return;
          this.flowEndIndex = next;
          this.flowRangePreset = 'custom';
          this.flowEnsureChartTab();
          this._syncRangeInputs();
          this._flowScheduleUrlWrite();
        }
      },

      _syncRangeInputs() {
        if (typeof document === 'undefined') return;
        const startInput = document.getElementById('flow-range-start');
        const endInput = document.getElementById('flow-range-end');
        const max = this.flowMaxRecordIndex;
        if (startInput) {
          startInput.max = String(max);
          if (this.flowActiveThumb !== 'start' && String(startInput.value) !== String(this.flowStartIndex)) {
            startInput.value = String(this.flowStartIndex);
          }
        }
        if (endInput) {
          endInput.max = String(max);
          if (this.flowActiveThumb !== 'end' && String(endInput.value) !== String(this.flowEndIndex)) {
            endInput.value = String(this.flowEndIndex);
          }
        }
      },

      _flowScheduleUrlWrite() {
        if (this._flowUrlTimer) clearTimeout(this._flowUrlTimer);
        this._flowUrlTimer = setTimeout(() => {
          this._flowUrlTimer = null;
          this._flowWriteUrl(false);
        }, 200);
      },

      flowBrushPointerDown(event) {
        if (!this.flowMaxRecordIndex || event.target?.tagName === 'INPUT') return;
        const rect = event.currentTarget.getBoundingClientRect();
        const usableW = Math.max(1, rect.width - 18);
        const frac = Math.max(0, Math.min(1, (event.clientX - rect.left - 9) / usableW));
        const targetIdx = Math.round(frac * this.flowMaxRecordIndex);
        const sDist = Math.abs(targetIdx - this.flowStartIndex);
        const eDist = Math.abs(targetIdx - this.flowEndIndex);
        if (sDist < eDist) {
          this.flowActiveThumb = 'start';
          this.flowSetStartIndex(targetIdx);
        } else {
          this.flowActiveThumb = 'end';
          this.flowSetEndIndex(targetIdx);
        }
        this._flowFinishRangeDrag();
      },

      flowHighlightPointerDown(event) {
        if (!this.flowMaxRecordIndex || event.button !== 0) return;
        const wrap = event.currentTarget.closest('.flow-brush-slider-wrap');
        const wrapRect = wrap ? wrap.getBoundingClientRect() : null;
        if (!wrapRect || !wrapRect.width) return;
        event.preventDefault();
        event.stopPropagation();
        const startClientX = event.clientX;
        const initialStart = this.flowStartIndex;
        const initialEnd = this.flowEndIndex;
        const span = initialEnd - initialStart;
        const maxIdx = this.flowMaxRecordIndex;
        const trackW = Math.max(1, wrapRect.width - 18);

        this.flowActiveThumb = 'highlight';
        const target = event.currentTarget;
        if (target.setPointerCapture) {
          try { target.setPointerCapture(event.pointerId); } catch (_) {}
        }

        const onPointerMove = (e) => {
          const deltaPx = e.clientX - startClientX;
          const deltaFrac = deltaPx / trackW;
          const deltaIdx = Math.round(deltaFrac * maxIdx);
          let newStart = initialStart + deltaIdx;
          let newEnd = initialEnd + deltaIdx;
          if (newStart < 0) {
            newStart = 0;
            newEnd = Math.min(maxIdx, span);
          } else if (newEnd > maxIdx) {
            newEnd = maxIdx;
            newStart = Math.max(0, maxIdx - span);
          }
          this._scheduleRangeUpdate(newStart, newEnd);
        };

        const onPointerUp = (e) => {
          this.flowActiveThumb = null;
          if (target.releasePointerCapture) {
            try { target.releasePointerCapture(e.pointerId); } catch (_) {}
          }
          window.removeEventListener('pointermove', onPointerMove);
          window.removeEventListener('pointerup', onPointerUp);
          window.removeEventListener('pointercancel', onPointerUp);
          this._flowFinishRangeDrag();
        };

        window.addEventListener('pointermove', onPointerMove);
        window.addEventListener('pointerup', onPointerUp);
        window.addEventListener('pointercancel', onPointerUp);
      },

      _flowFinishRangeDrag() {
        if (this._rangeRaf) {
          if (typeof cancelAnimationFrame !== 'undefined') cancelAnimationFrame(this._rangeRaf);
          else clearTimeout(this._rangeRaf);
          this._rangeRaf = null;
        }
        if (this._pendingStart !== undefined && this._pendingStart !== null && this._pendingStart !== this.flowStartIndex) {
          this.flowStartIndex = this._pendingStart;
        }
        if (this._pendingEnd !== undefined && this._pendingEnd !== null && this._pendingEnd !== this.flowEndIndex) {
          this.flowEndIndex = this._pendingEnd;
        }
        this._pendingStart = null;
        this._pendingEnd = null;
        this.flowActiveThumb = null;
        this.flowRangePreset = 'custom';
        this.flowEnsureChartTab();
        if (this._flowUrlTimer) {
          clearTimeout(this._flowUrlTimer);
          this._flowUrlTimer = null;
        }
        this._flowWriteUrl(false);
        this._syncRangeInputs();
      },

      flowSetPriceEnabled(value) {
        this.flowPriceEnabled = Boolean(value) && this.flowPriceAvailable;
        if (!this.flowPriceEnabled && this.flowChartTab === 'price') this.flowChartTab = 'daily';
        this.flowEnsureChartTab();
        this._flowWriteUrl(false);
      },

      _flowReadUrl() {
        const state = flowHistoryState(window.location.search);
        if (state.view) this.flowViewMode = state.view;
        this.flowTicker = state.ticker;
        this.flowRangePreset = state.range;
        this.flowPriceEnabled = state.priceEnabled;
        this.flowChartTab = state.chart;
        const studyParam = new URLSearchParams(window.location.search || '').get('study');
        if (studyParam && this.vsStudiesList.some(s => s.key === studyParam)) {
          this.vsActiveStudy = studyParam;
          if (typeof VolumeStudies !== 'undefined') VolumeStudies.state.study = studyParam;
        }
      },

      setFlowViewMode(mode) {
        this.flowViewMode = mode;
        this._flowWriteUrl(false);
        const fallbackTicker = this.flowTicker || this.flowFeaturedInstruments[0]?.ticker || this.flowPrimaryInstruments[0]?.ticker || '';
        if (mode === 'volume_studies' && typeof VolumeStudies !== 'undefined') {
          const opts = { catalogInstruments: this.flowCatalog?.instruments, liveQuotes: this.flowLiveQuotesPayload };
          if (fallbackTicker) {
            this.$nextTick(() => {
              VolumeStudies.loadTicker(fallbackTicker, opts);
            });
          }
        }
        if (mode === 'macd_strategy' && typeof MACDStrategy !== 'undefined') {
          if (this.flowLiveQuotesPayload && typeof MACDStrategy.setLiveQuotes === 'function') {
            MACDStrategy.setLiveQuotes(this.flowLiveQuotesPayload);
          }
          this.$nextTick(() => {
            MACDStrategy.mount(fallbackTicker);
          });
        }
        if (mode === 'trough_peak' && typeof TroughPeak !== 'undefined') {
          const opts = { catalogInstruments: this.flowCatalog?.instruments };
          this.$nextTick(() => {
            TroughPeak.mount(fallbackTicker, opts);
          });
        }
      },

      vsSetStudy(studyKey) {
        this.vsActiveStudy = studyKey;
        if (typeof VolumeStudies !== 'undefined') VolumeStudies.setStudy(studyKey);
        this._flowWriteUrl(false);
      },

      vsSetRange(rangeKey) {
        this.vsRange = rangeKey;
        if (typeof VolumeStudies !== 'undefined') VolumeStudies.setRange(rangeKey);
      },

      vsSetYear(yearStr) {
        this.vsRange = `year_${yearStr}`;
        if (typeof VolumeStudies !== 'undefined') VolumeStudies.setYear(yearStr);
      },

      vsSetUnit(unitKey) {
        this.vsUnit = unitKey;
        if (typeof VolumeStudies !== 'undefined') VolumeStudies.setUnit(unitKey);
      },

      setFlowBattleMode(mode) {
        this.flowBattleMode = mode;
      },

      _flowWriteUrl(push) {
        if (typeof window === 'undefined') return;
        const url = new URL(window.location.href);
        url.searchParams.set('tab', 'flows');
        if (this.flowViewMode && this.flowViewMode !== 'studio') url.searchParams.set('view', this.flowViewMode);
        else url.searchParams.delete('view');
        if (this.flowViewMode === 'volume_studies' && this.vsActiveStudy && this.vsActiveStudy !== 'vol') {
          url.searchParams.set('study', this.vsActiveStudy);
        } else {
          url.searchParams.delete('study');
        }
        if (this.flowTicker) url.searchParams.set('flow', this.flowTicker);
        else url.searchParams.delete('flow');
        url.searchParams.delete('ticker');
        if (CHART_TABS.some(tab => tab.key === this.flowChartTab)) url.searchParams.set('chart', this.flowChartTab);
        else url.searchParams.delete('chart');
        if (this.flowData?.records?.length) {
          if (this.flowRangePreset === 'custom') {
            url.searchParams.set('start', this.flowRangeStartDate);
            url.searchParams.set('end', this.flowRangeEndDate);
            url.searchParams.delete('range');
          } else {
            url.searchParams.set('range', this.flowRangePreset);
            url.searchParams.delete('start');
            url.searchParams.delete('end');
          }
        } else if (this.flowRangePreset && this.flowRangePreset !== '1y' && this.flowRangePreset !== 'custom') {
          url.searchParams.set('range', this.flowRangePreset);
          url.searchParams.delete('start');
          url.searchParams.delete('end');
        } else {
          url.searchParams.delete('start');
          url.searchParams.delete('end');
          url.searchParams.delete('range');
        }
        if (this.flowPriceEnabled && this.flowPriceAvailable) url.searchParams.set('price', '1');
        else url.searchParams.delete('price');
        const method = push ? 'pushState' : 'replaceState';
        window.history[method]({}, '', url);
      },

      _flowHandlePopState() {
        reconcileFlowHistory(this, window.location.search);
      },

      flowCloseResults() {
        this.flowSearchOpen = false;
        this.flowSearchActiveIndex = -1;
      },

      flowResetFilters() {
        this.flowTierFilter = 'all';
        this.flowCategoryFilter = 'all';
        this.flowStatusFilter = 'all';
        this.flowScannerRegime = 'all';
        this.flowScannerDirection = 'all';
        this.flowSearchQuery = '';
      },

      titleCaseCategory(value) {
        return titleCaseCategory(value);
      },

      shortCategoryName(value) {
        return shortCategoryName(value);
      },

      formatMoney(value, options) {
        return formatMoney(value, options);
      },

      formatPercent(value) {
        return formatPercent(value);
      },

      formatSignedPercent(value) {
        return formatSignedPercent(value);
      },

      formatPrice(value) {
        return formatPrice(value);
      },

      formatShareVolume(value) {
        return formatShareVolume(value);
      },

      flowAnnouncement() {
        if (this.flowInitialLoading) return 'Loading the curated fund flow catalog.';
        if (this.flowDataState === 'loading') return `Loading ${this.flowTicker} source history.`;
        if (!this.flowData) return `${this.flowTicker} source history is ${statusLabel(this.flowDataState).toLowerCase()}.`;
        return `${this.flowTicker} loaded with ${this.flowData.count} available source observations.`;
      }
    };
  }

  const api = {
    CHART_TABS,
    RANGE_PRESETS,
    buildWindowMetrics,
    cacheKey,
    causalPercentile10,
    completeRollingMeans: (records, windowSize) => (records || []).map((record, index) => completeRollingMean(records, index, windowSize)),
    completeRollingSums,
    empiricalPercentile,
    flowHistoryState,
    flowMetricRows,
    flowResearchApp,
    formatMoney,
    finiteScale,
    linePath,
    marketHistoryTab,
    normalizeFlowPayload,
    priorOnlyZScore,
    robustPriorZScore,
    volumeAdjustedZScore,
    momentum5DZScore,
    neweyWest5DZScore,
    reconcileFlowHistory,
    statusFromManifest,
    statusLabel
  };

  root.FlowResearch = api;
  root.flowResearchApp = flowResearchApp;
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
})(typeof window === 'undefined' ? globalThis : window);
