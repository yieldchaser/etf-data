/* 13F Funds page — data from docs/data/13f/*.json (built by python -m thirteenf.build).
 *
 * Consensus row layout (consensus_<sel>.json rows[period][i]):
 *  0 key  1 holders  2 holders_prev  3 new  4 added  5 trimmed  6 exited  7 avg_w  8 avg_w_chg
 *  9 max_w  10 max_cik  11 top10  12 call_value  13 put_value  14 call_funds  15 put_funds
 *  16 value  17 reported_price  18 score  19 s_breadth  20 s_size  21 s_buying
 * Fund holding row (funds/<id>.json quarters[i].h[j]):
 *  0 key  1 value  2 shares  3 weight  4 rank  5 action  6 share_chg  7 call_value  8 put_value
 */
(function () {
  const D = 'data/13f/';
  const getJSON = (u) => fetch(u, { cache: 'no-cache' }).then(r => (r.ok ? r.json() : Promise.reject(r.status)));

  function fmtMoney(v) {
    if (v == null || isNaN(v)) return '—';
    const a = Math.abs(v), s = v < 0 ? '−' : '';
    if (a >= 1e12) return `${s}$${(a / 1e12).toFixed(2)}T`;
    if (a >= 1e9) return `${s}$${(a / 1e9).toFixed(a >= 1e11 ? 0 : 1)}B`;
    if (a >= 1e6) return `${s}$${(a / 1e6).toFixed(a >= 1e8 ? 0 : 1)}M`;
    if (a >= 1e3) return `${s}$${(a / 1e3).toFixed(0)}K`;
    return `${s}$${a.toFixed(0)}`;
  }
  const fmtPct = (v, d = 1) => (v == null || isNaN(v) ? '—' : `${(v * 100).toFixed(d)}%`);
  const fmtSignedPct = (v, d = 1) => (v == null || isNaN(v) ? '—' : `${v > 0 ? '+' : v < 0 ? '−' : ''}${Math.abs(v * 100).toFixed(d)}%`);
  const fmtPp = (v) => (v == null || isNaN(v) ? '—' : `${v > 0 ? '+' : v < 0 ? '−' : ''}${Math.abs(v * 100).toFixed(1)} pp`);
  const fmtInt = (v) => (v == null || isNaN(v) ? '—' : Math.round(v).toLocaleString('en-US'));
  const csvCell = (v) => { const s = v == null ? '' : String(v); return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };

  window.thirteenF = function () {
    return {
      loading: true, error: '',
      meta: {}, funds: [], sec: {}, prices: {}, stocks: {}, overlap: null,
      cons: {}, sel: 'all', period: '', tab: 'overview',
      tabs: [
        { id: 'overview', label: 'Overview' }, { id: 'consensus', label: 'Consensus' },
        { id: 'changes', label: 'Changes' }, { id: 'heatmap', label: 'Heatmap' },
        { id: 'funds', label: 'Funds' }, { id: 'overlap', label: 'Overlap' },
        { id: 'options', label: 'Options' }, { id: 'factors', label: 'Sectors & factors' }, { id: 'systematic', label: 'Systematic flow' },
        { id: 'scout', label: 'Manager screen' }, { id: 'feed', label: 'Filings & stakes' },
      ],
      factors: null, scout: null, feed: null, optionsData: null, scoutFilter: 'all', scoutSort: 'ir', scoutDir: -1,
      q: '', minHolders: 2, sortKey: 'score', sortDir: -1, expanded: null, consLimit: 50,
      heatMetric: 'holders', fundSort: 'value', fundSortDir: -1, fundGroup: 'all', fundQ: '',
      // drawers
      fund: null, fundData: null, fundQi: 0, compareQi: -1, fundFilter: '',
      stock: null,

      async init() {
        const qs = new URLSearchParams(location.search);
        try {
          const [meta, funds, sec, prices] = await Promise.all([
            getJSON(D + 'meta.json'), getJSON(D + 'funds.json'), getJSON(D + 'securities.json'),
            getJSON(D + 'prices.json').catch(() => ({}))]);
          this.meta = meta; this.funds = funds; this.sec = sec; this.prices = prices;
          this.period = meta.periods.includes(qs.get('q')) ? qs.get('q') : meta.default;
          if (qs.get('sel') && meta.selections[qs.get('sel')]) this.sel = qs.get('sel');
          if (this.tabs.some(t => t.id === qs.get('tab'))) this.tab = qs.get('tab');
          await this.loadSel(this.sel);
          if (this.sel !== 'systematic') this.loadSel('systematic');
          getJSON(D + 'stocks.json').then(s => { this.stocks = s; }).catch(() => {});
          getJSON(D + 'overlap.json').then(o => { this.overlap = o; }).catch(() => {});
          getJSON(D + 'factors.json').then(o => { this.factors = o; }).catch(() => {});
          getJSON(D + 'scout.json').then(o => { this.scout = o; }).catch(() => {});
          getJSON(D + 'feed.json').then(o => { this.feed = o; }).catch(() => {});
          getJSON(D + 'options.json').then(o => { this.optionsData = o; }).catch(() => {});
          if (qs.get('fund')) this.openFund(qs.get('fund'));
          if (qs.get('stock')) this.openStock(qs.get('stock'));
        } catch (e) {
          this.error = 'The 13F data has not been built yet.';
        }
        this.loading = false;
        this.$watch('sel', v => { this.loadSel(v); this.expanded = null; this.syncUrl(); });
        this.$watch('period', () => { this.expanded = null; this.syncUrl(); });
        this.$watch('tab', () => this.syncUrl());
      },
      async loadSel(s) { if (!this.cons[s]) { const d = await getJSON(D + `consensus_${s}.json`); this.cons = { ...this.cons, [s]: d }; } },
      syncUrl() {
        const p = new URLSearchParams();
        if (this.tab !== 'overview') p.set('tab', this.tab);
        if (this.sel !== 'all') p.set('sel', this.sel);
        if (this.period && this.period !== this.meta.default) p.set('q', this.period);
        if (this.fund) p.set('fund', this.fund.id);
        if (this.stock) p.set('stock', this.stock);
        history.replaceState(null, '', location.pathname + (p.toString() ? '?' + p : ''));
      },

      // ── helpers ──────────────────────────────────────────────────────────
      fmtMoney, fmtPct, fmtSignedPct, fmtPp, fmtInt,
      label(p) { if (!p) return ''; const l = (this.meta.labels || {})[p]; if (l) return l; const d = new Date(p + 'T00:00:00Z'); return isNaN(d) ? p : `${d.getUTCFullYear()} Q${Math.floor(d.getUTCMonth() / 3) + 1}`; },
      tick(k) { return (this.sec[k] || [])[0] || ''; },
      nameOf(k) { return (this.sec[k] || [])[1] || k; },
      sectorOf(k) { return (this.sec[k] || [])[2] || ''; },
      isFundSec(k) { return !!(this.sec[k] || [])[3]; },
      fundByCik(c) { return this.funds.find(f => f.cik === c); },
      fundName(c) { const f = this.fundByCik(c); return f ? f.name : `CIK ${c}`; },
      groupLabel(g) { return ((this.meta.groups || {})[g] || {}).label || g; },
      selLabel(s) { return s === 'all' ? 'All fundamental' : s === 'giants' ? 'Large concentrated' : this.groupLabel(s); },
      inSel(f, s) { s = s || this.sel; return s === 'giants' ? !!f.giant : ((this.meta.selections || {})[s] || []).includes(f.group); },
      get selections() { return Object.keys(this.meta.selections || {}).filter(s => s !== 'systematic'); },
      priceNow(k) { const t = this.tick(k); return t && this.prices[t] ? this.prices[t][0] : null; },
      sinceReport(r) { const now = this.priceNow(r[0]); return now && r[17] ? now / r[17] - 1 : null; },
      toneColor(v) { return v > 0 ? 'var(--up)' : v < 0 ? 'var(--down)' : 'var(--text-2)'; },
      actColor(a) { return { NEW: 'var(--up)', ADD: 'var(--up)', TRIM: 'var(--down)', EXIT: 'var(--down)' }[a] || 'var(--text-3)'; },
      tickerLabel(k) { const t = this.tick(k); return t || this.nameOf(k).split(' ')[0].toUpperCase(); },

      // ── selection data ───────────────────────────────────────────────────
      get data() { return this.cons[this.sel] || {}; },
      get rows() { return ((this.data.rows || {})[this.period]) || []; },
      get totals() { return ((this.data.totals || {})[this.period]) || {}; },
      get filing() { return ((this.meta.filing || {})[this.period]) || {}; },
      get filedPct() { const f = this.filing; return f.expected ? f.filed / f.expected : 0; },
      get selFunds() { return this.funds.filter(f => this.inSel(f)); },

      get summaryLine() {
        const r = this.rows.filter(x => x[1] > 0 || x[6] > 0);
        const buy = [...r].sort((a, b) => (b[3] + b[4] - b[5] - b[6]) - (a[3] + a[4] - a[5] - a[6]) || b[18] - a[18]).slice(0, 3);
        const sell = [...r].sort((a, b) => (a[3] + a[4] - a[5] - a[6]) - (b[3] + b[4] - b[5] - b[6]) || b[1] - a[1]).slice(0, 3);
        const names = (xs) => xs.map(x => this.tickerLabel(x[0]));
        const join = (a) => a.length > 1 ? `${a.slice(0, -1).join(', ')} and ${a[a.length - 1]}` : (a[0] || '—');
        return `Most net buying: ${join(names(buy))} · most net selling: ${join(names(sell))}`;
      },
      get cards() {
        const r = this.rows.filter(x => !this.isFundSec(x[0]));
        if (!r.length) return [];
        const pick = (fn, f) => r.reduce((a, b) => (fn(b) > fn(a) ? b : a), r[0]);
        const net = x => x[3] + x[4] - x[5] - x[6];
        const crowd = pick(x => x[1] * 1000 + x[7]);
        const bought = pick(x => net(x) * 1000 + x[18]);
        const sold = pick(x => -net(x) * 1000 + x[1]);
        const bet = pick(x => x[9]);
        const calls = pick(x => x[12]);
        const puts = pick(x => x[13]);
        return [
          { l: 'Most net buying', k: bought[0], v: `${bought[3]} opened · ${bought[4]} added`, c: 'var(--up)' },
          { l: 'Most net selling', k: sold[0], v: `${sold[6]} sold out · ${sold[5]} trimmed`, c: 'var(--down)' },
          { l: 'Most widely held', k: crowd[0], v: `${crowd[1]} funds · ${fmtPct(crowd[7])} avg`, c: 'var(--cyan)' },
          { l: 'Largest single position', k: bet[0], v: `${fmtPct(bet[9])} of ${this.fundName(bet[10])}`, c: 'var(--amber)' },
          { l: 'Most call notional', k: calls[0], v: calls[12] ? `${fmtMoney(calls[12])} · ${calls[14]} fund${calls[14] === 1 ? '' : 's'}` : '—', c: 'var(--up)' },
          { l: 'Most put notional', k: puts[0], v: puts[13] ? `${fmtMoney(puts[13])} · ${puts[15]} fund${puts[15] === 1 ? '' : 's'}` : '—', c: 'var(--down)' },
        ];
      },
      get filingList() {
        const filed = new Set(this.totals.funds_cik || []);
        return this.selFunds.filter(f => f.status !== 'history')
          .map(f => ({ f, filed: filed.has(f.cik), date: f.hist.find(h => h[0] === this.period) ? (this.fundFiledOn(f, this.period)) : '' }))
          .sort((a, b) => (b.filed - a.filed) || (b.f.latest.value || 0) - (a.f.latest.value || 0));
      },
      fundFiledOn(f, p) { return f.latest.p === p ? f.latest.filed : ''; },

      get watchList() { const sysg = Object.entries(this.meta.groups || {}).filter(([, v]) => v.systematic).map(([g]) => g);
        return this.funds.filter(f => (f.flags || []).length && f.status !== 'history' && !sysg.includes(f.group)).sort((a, b) => (b.latest.value_all || 0) - (a.latest.value_all || 0)); },
      get giantList() { return this.funds.filter(f => f.giant).sort((a, b) => (b.latest.value || 0) - (a.latest.value || 0)); },

      // ── consensus table ──────────────────────────────────────────────────
      get consRows() {
        const q = this.q.trim().toUpperCase();
        let r = this.rows.filter(x => x[1] >= this.minHolders || (this.minHolders <= 1 && x[6] > 0));
        if (q) r = r.filter(x => this.tick(x[0]).toUpperCase().includes(q) || this.nameOf(x[0]).toUpperCase().includes(q));
        const col = { score: 18, holders: 1, new: 3, added: 4, trimmed: 5, exited: 6, avg: 7, max: 9, top10: 11, calls: 12, puts: 13, value: 16 }[this.sortKey];
        const key = this.sortKey === 'since' ? (x) => this.sinceReport(x) ?? -9
          : this.sortKey === 'net' ? (x) => x[3] + x[4] - x[5] - x[6] : (x) => x[col];
        return [...r].sort((a, b) => this.sortDir * ((key(a) ?? 0) - (key(b) ?? 0)) || b[18] - a[18]);
      },
      sortBy(k) { if (this.sortKey === k) this.sortDir *= -1; else { this.sortKey = k; this.sortDir = -1; } },
      sortCls(k) { return this.sortKey === k ? (this.sortDir < 0 ? 'sort-desc' : 'sort-asc') : ''; },
      holdersOf(k, p) { return ((this.stocks[k] || {})[p || this.period]) || []; },
      selHolders(k) {
        return this.holdersOf(k).filter(h => { const f = this.fundByCik(h[0]); return f && this.inSel(f); })
          .sort((a, b) => b[1] - a[1]);
      },
      exportCsv() {
        const head = ['ticker', 'name', 'score', 'holders', 'holders_prev', 'new', 'added', 'trimmed', 'exited', 'avg_weight', 'max_weight', 'top10', 'call_value', 'put_value', 'reported_price', 'price_now'];
        const lines = [head.join(',')].concat(this.consRows.map(r => [this.tick(r[0]), this.nameOf(r[0]), r[18], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[9], r[11], r[12], r[13], r[17], this.priceNow(r[0])].map(csvCell).join(',')));
        const a = document.createElement('a');
        a.href = URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/csv' }));
        a.download = `13f_consensus_${this.sel}_${this.period}.csv`; a.click();
      },

      // ── changes ──────────────────────────────────────────────────────────
      get changes() { return ((this.data.changes || {})[this.period]) || {}; },
      get netBuys() { return this.rows.filter(x => x[3] + x[4] > 0).sort((a, b) => (b[3] + b[4] - b[5] - b[6]) - (a[3] + a[4] - a[5] - a[6]) || b[18] - a[18]).slice(0, 15); },
      get netSells() { return this.rows.filter(x => x[5] + x[6] > 0).sort((a, b) => (a[3] + a[4] - a[5] - a[6]) - (b[3] + b[4] - b[5] - b[6]) || b[1] - a[1]).slice(0, 15); },
      get steady() { return this.data.steady || { rising: [], falling: [] }; },
      get steadyPeriods() { const p = this.meta.periods || []; return p.slice(-6); },

      // ── heatmap ──────────────────────────────────────────────────────────
      get heat() { return this.data.heat || { periods: [], keys: [], holders: [], weight: [] }; },
      heatCell(i, j) {
        const m = this.heatMetric === 'holders' ? this.heat.holders : this.heat.weight;
        const row = m[i] || [];
        const v = row[j] || 0;
        const max = Math.max(1e-9, ...m.flat());
        const prev = j > 0 ? (row[j - 1] || 0) : v;
        const a = Math.min(1, v / max);
        const tint = v > prev ? '52,211,153' : v < prev ? '251,113,133' : '34,211,238';
        return { v, txt: this.heatMetric === 'holders' ? (v || '·') : (v ? (v * 100).toFixed(1) : '·'),
                 style: `background: rgba(${tint}, ${(0.06 + a * 0.5).toFixed(3)}); color: ${a > 0.55 ? '#fff' : 'var(--text-2)'};` };
      },

      // ── funds ────────────────────────────────────────────────────────────
      get fundGroups() { return ['all', ...Object.keys(this.meta.groups || {})]; },
      get fundRows() {
        const q = this.fundQ.trim().toUpperCase();
        let r = this.funds.filter(f => this.fundGroup === 'all' || f.group === this.fundGroup);
        if (q) r = r.filter(f => (f.name + ' ' + f.people + ' ' + f.sec_name).toUpperCase().includes(q));
        const key = { value: f => f.latest.value, value_all: f => f.latest.value_all, positions: f => f.latest.positions,
                      top10: f => f.latest.top10, eff_n: f => f.latest.eff_n, turnover: f => f.turnover_avg ?? -1,
                      copy: f => f.copy ?? -1, options: f => f.latest.options_share, first: f => f.first, name: f => f.name,
                      filed: f => f.latest.filed }[this.fundSort];
        return [...r].sort((a, b) => { const x = key(a), y = key(b); return this.fundSortDir * (typeof x === 'string' ? x.localeCompare(y) : (x ?? 0) - (y ?? 0)); });
      },
      fundSortBy(k) { if (this.fundSort === k) this.fundSortDir *= -1; else { this.fundSort = k; this.fundSortDir = k === 'name' ? 1 : -1; } },
      fundSortCls(k) { return this.fundSort === k ? (this.fundSortDir < 0 ? 'sort-desc' : 'sort-asc') : ''; },
      async openFund(id) {
        const f = this.funds.find(x => x.id === id);
        if (!f) return;
        this.fund = f; this.fundData = null; this.fundFilter = ''; this.compareQi = -1;
        this.syncUrl();
        try { this.fundData = await getJSON(D + `funds/${id}.json`); } catch (e) { this.fundData = { quarters: [] }; }
        this.fundQi = this.fundData.quarters.length - 1;
        this.compareQi = this.fundQi - 1;
      },
      closeFund() { this.fund = null; this.fundData = null; this.syncUrl(); },
      get fq() { return this.fundData ? this.fundData.quarters[this.fundQi] : null; },
      get fqCompare() { return this.fundData && this.compareQi >= 0 ? this.fundData.quarters[this.compareQi] : null; },
      get fundHoldings() {
        const q = this.fq; if (!q) return [];
        const f = this.fundFilter.trim().toUpperCase();
        return q.h.filter(h => !f || this.tick(h[0]).toUpperCase().includes(f) || this.nameOf(h[0]).toUpperCase().includes(f));
      },
      get compareRows() {
        const a = this.fqCompare, b = this.fq; if (!a || !b) return [];
        const A = new Map(a.h.filter(h => h[5] !== 'EXIT').map(h => [h[0], h])), B = new Map(b.h.filter(h => h[5] !== 'EXIT').map(h => [h[0], h]));
        const keys = new Set([...A.keys(), ...B.keys()]);
        const f = this.fundFilter.trim().toUpperCase();
        return [...keys].filter(k => !f || this.tick(k).toUpperCase().includes(f) || this.nameOf(k).toUpperCase().includes(f)).map(k => {
          const x = A.get(k) || [k, 0, 0, 0], y = B.get(k) || [k, 0, 0, 0];
          return { k, s0: x[2], s1: y[2], v0: x[1], v1: y[1], w0: x[3], w1: y[3] };
        }).sort((p, q) => (q.v1 + q.v0 * 0.001) - (p.v1 + p.v0 * 0.001));
      },
      get fundOptions() { const q = this.fq; return q ? q.h.filter(h => (h[7] || 0) + (h[8] || 0) > 0).sort((a, b) => (b[7] + b[8]) - (a[7] + a[8])) : []; },
      get fundSectors() {
        const q = this.fq; if (!q) return [];
        const m = {};
        q.h.forEach(h => { if (h[3] > 0) { const s = this.isFundSec(h[0]) ? 'ETFs & funds' : (this.sectorOf(h[0]) || 'Not classified'); m[s] = (m[s] || 0) + h[3]; } });
        return Object.entries(m).sort((a, b) => b[1] - a[1]);
      },
      topLabels(q) {
        return q.h.filter(h => h[5] !== 'EXIT').map(h => ({ k: h[0], v: Math.max(h[1] || 0, h[7] || 0, h[8] || 0), o: (h[1] || 0) >= Math.max(h[7] || 0, h[8] || 0) ? '' : ((h[7] || 0) >= (h[8] || 0) ? ' calls' : ' puts') }))
          .sort((a, b) => b.v - a.v).slice(0, 4).map(x => this.tickerLabel(x.k) + x.o).join(', ');
      },
      exportFundCsv() {
        const rows = this.compareQi >= 0 && this.compareMode ? this.compareRows : null;
        let lines;
        if (rows) {
          lines = [['ticker', 'name', `shares_${this.fqCompare.p}`, `shares_${this.fq.p}`, `value_${this.fqCompare.p}`, `value_${this.fq.p}`].join(',')]
            .concat(rows.map(r => [this.tick(r.k), this.nameOf(r.k), r.s0, r.s1, r.v0, r.v1].map(csvCell).join(',')));
        } else {
          lines = [['ticker', 'name', 'value', 'shares', 'weight', 'action', 'share_change', 'call_value', 'put_value'].join(',')]
            .concat(this.fundHoldings.map(h => [this.tick(h[0]), this.nameOf(h[0]), h[1], h[2], h[3], h[5], h[6], h[7], h[8]].map(csvCell).join(',')));
        }
        const a = document.createElement('a');
        a.href = URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/csv' }));
        a.download = `13f_${this.fund.id}_${this.fq.p}.csv`; a.click();
      },
      compareMode: false,
      barsSvg(bars, fill, outline, height) {
        const r = bars.map(b => (outline && b.ha != null ? `<rect x="${b.x.toFixed(2)}" y="${(40 - b.ha * 0.4).toFixed(2)}" width="${b.w.toFixed(2)}" height="${(b.ha * 0.4).toFixed(2)}" fill="none" stroke="${outline}" stroke-width="0.25"/>` : '')
          + `<rect x="${b.x.toFixed(2)}" y="${(40 - b.h * 0.4).toFixed(2)}" width="${b.w.toFixed(2)}" height="${(b.h * 0.4).toFixed(2)}" fill="${b.on ? fill.replace(/[\d.]+\)$/, '0.95)') : fill}"><title>${b.tip}</title></rect>`).join('');
        return `<svg viewBox="0 0 100 40" preserveAspectRatio="none" style="width:100%;height:${height}px;display:block">${r}</svg>`;
      },
      histSvg(f) { return this.barsSvg(this.histBars(f).map(b => ({ ...b, h: b.hl, tip: `${this.label(b.p)}: ${fmtMoney(b.v)} long · ${fmtMoney(b.va)} incl. options` })), 'rgba(34,211,238,0.55)', 'rgba(34,211,238,0.35)', 120); },
      optSvg(c) { return this.barsSvg(this.optBars(c.k).map(b => ({ ...b, tip: `${this.label(b.p)}: ${c.f(b.v)}` })), `rgba(${c.c}, 0.45)`, null, 130); },
      histBars(f) {
        const h = f.hist.slice(-24), max = Math.max(1, ...h.map(x => x[2] || x[1] || 0));
        const w = 100 / Math.max(1, h.length);
        return h.map((x, i) => ({ x: i * w, w: w * 0.72, hl: ((x[1] || 0) / max) * 100, ha: ((x[2] || 0) / max) * 100, p: x[0], v: x[1], va: x[2] }));
      },

      // ── stock drawer ─────────────────────────────────────────────────────
      openStock(k) { this.stock = k; this.syncUrl(); },
      closeStock() { this.stock = null; this.syncUrl(); },
      get stockPeriods() { return Object.keys(this.stocks[this.stock] || {}).sort(); },
      get stockHolders() {
        return this.holdersOf(this.stock).map(h => ({ h, f: this.fundByCik(h[0]) || { name: `CIK ${h[0]}`, group: '' } }))
          .sort((a, b) => (b.h[1] - a.h[1]) || ((b.h[3] + b.h[4]) - (a.h[3] + a.h[4])));
      },
      stockCount(p) { return (this.holdersOf(this.stock, p)).filter(h => h[1] > 0).length; },
      get stockRow() { return this.rows.find(r => r[0] === this.stock) || ((this.cons.all || {}).rows || {})[this.period]?.find(r => r[0] === this.stock); },

      // ── overlap ──────────────────────────────────────────────────────────
      get overlapPairs() {
        const o = this.overlap; if (!o) return [];
        const out = [];
        for (let i = 0; i < o.ids.length; i++) for (let j = i + 1; j < o.ids.length; j++) out.push({ a: o.ids[i], b: o.ids[j], v: o.m[i][j] });
        return out.sort((x, y) => y.v - x.v).slice(0, 24);
      },
      get overlapMatrix() {
        const o = this.overlap; if (!o) return { ids: [], m: [] };
        const order = o.ids.map((id, i) => ({ id, i, f: this.funds.find(f => f.id === id) }))
          .sort((a, b) => (a.f?.group || '').localeCompare(b.f?.group || '') || (b.f?.latest.value || 0) - (a.f?.latest.value || 0)).slice(0, 36);
        return { ids: order.map(x => x.id), m: order.map(a => order.map(b => o.m[a.i][b.i])) };
      },
      fundShort(id) { const f = this.funds.find(x => x.id === id); return f ? f.name : id; },

      // ── options ──────────────────────────────────────────────────────────
      get opt() { const o = this.optionsData; return o ? (o[this.sel] || o.all || null) : null; },
      get optView() { const o = this.opt; return o ? (o.views[this.period] || {}) : {}; },
      get optSeries() {
        const o = this.opt; if (!o) return [];
        const s = o.series, n = s.periods.length;
        return s.periods.map((p, i) => ({ p, hr: s.hedge_ratio[i], pc: s.dir_pc[i], n: s.funds_hedging[i],
          bear: s.bearish_put[i], bull: s.bullish_call[i], prot: s.protective_put[i], idx: s.index_hedge[i], ov: s.call_overlay[i], long: s.long[i] })).slice(-Math.min(n, 36));
      },
      get optNow() { return this.optSeries.find(x => x.p === this.period) || this.optSeries[this.optSeries.length - 1] || null; },
      optPctile(key) {
        const xs = this.optSeries.map(x => x[key]).filter(v => v != null), v = this.optNow ? this.optNow[key] : null;
        if (v == null || !xs.length) return null;
        return xs.filter(x => x <= v).length / xs.length;
      },
      optBars(key) {
        const xs = this.optSeries, max = Math.max(1e-9, ...xs.map(x => x[key] || 0)), w = 100 / Math.max(1, xs.length);
        return xs.map((x, i) => ({ x: i * w, w: w * 0.7, h: ((x[key] || 0) / max) * 100, p: x.p, v: x[key], on: x.p === this.period }));
      },

      // ── sectors & factors ────────────────────────────────────────────────
      get fx() { return this.factors ? (this.factors[this.sel] || null) : null; },
      get factorNames() { return this.factors ? this.factors.factors : {}; },
      get fxIndex() { const f = this.fx; return f ? f.periods.indexOf(this.period) : -1; },
      tiltStats(e) {
        const xs = (this.fx ? this.fx.tilt[e] : []).filter(v => v != null);
        if (xs.length < 4) return null;
        const m = xs.reduce((a, b) => a + b, 0) / xs.length, sd = Math.sqrt(xs.reduce((a, b) => a + (b - m) ** 2, 0) / xs.length);
        return { m, sd: sd || 1e-9 };
      },
      tiltZ(e, v) { const s = this.tiltStats(e); return s && v != null ? (v - s.m) / s.sd : null; },
      get dominant() {
        const f = this.fx, i = this.fxIndex; if (!f || i < 0) return null;
        let best = null, bz = -1e9;
        Object.keys(this.factorNames).forEach(e => { const z = this.tiltZ(e, f.tilt[e][i]); if (z != null && z > bz) { bz = z; best = e; } });
        return best;
      },
      tiltCell(v, e) {
        if (v == null) return { txt: '—', style: 'color: var(--text-3)' };
        const z = this.tiltZ(e, v) ?? 0, a = Math.min(1, Math.abs(z) / 2);
        const c = z >= 0 ? '52,211,153' : '251,113,133';
        return { txt: v.toFixed(2), style: `background: rgba(${c}, ${(0.05 + a * 0.45).toFixed(3)}); color: ${a > 0.6 ? '#fff' : 'var(--text-2)'}` };
      },
      get sectorRows() {
        const f = this.fx; if (!f) return [];
        const ps = f.periods.slice(-8);
        const names = new Set(); ps.forEach(p => (f.sectors[p] || []).forEach(x => names.add(x[0])));
        const cur = Object.fromEntries((f.sectors[this.period] || f.sectors[ps[ps.length - 1]] || []));
        return [...names].map(n => ({ n, vals: ps.map(p => (Object.fromEntries(f.sectors[p] || [])[n]) || 0), cur: cur[n] || 0 }))
          .sort((a, b) => b.cur - a.cur);
      },
      get sectorPeriods() { return this.fx ? this.fx.periods.slice(-8) : []; },
      sectorColor(i) { return ['#22d3ee', '#34d399', '#fbbf24', '#c084fc', '#60a5fa', '#fb7185', '#f472b6', '#a3e635', '#2dd4bf', '#f97316', '#94a3b8', '#e879f9'][i % 12]; },

      // ── fund scout ───────────────────────────────────────────────────────
      get scoutRows() {
        if (!this.scout) return [];
        let r = this.scout.rows;
        if (this.scoutFilter === 'steady') r = r.filter(x => x.steady);
        if (this.scoutFilter === 'sensitive') r = r.filter(x => x.sensitive);
        if (this.scoutFilter === 'tech') r = r.filter(x => x.tech >= 0.5);
        if (this.scoutFilter === 'untracked') r = r.filter(x => !x.tracked);
        const k = this.scoutSort;
        return [...r].sort((a, b) => this.scoutDir * ((a[k] ?? -99) - (b[k] ?? -99)));
      },
      scoutSortBy(k) { if (this.scoutSort === k) this.scoutDir *= -1; else { this.scoutSort = k; this.scoutDir = -1; } },
      scoutSortCls(k) { return this.scoutSort === k ? (this.scoutDir < 0 ? 'sort-desc' : 'sort-asc') : ''; },
      giantsMode: 'managers',
      get giantRows() {
        const g = (this.scout && this.scout.giants) || [];
        if (this.giantsMode === 'all') return g;
        const corporate = /\b(CORP|CORPORATION|FOUNDATION|TRUST|PJSC|AB|AG|SE|PLC|GROUP INC|INVESTMENT CO)\.?$/i;
        return g.filter(x => x.tracked || (x.top1 < 0.9 && !corporate.test(x.name.replace(/[.,]+$/, ''))));
      },
      isPick(c) { return !!(this.scout && this.scout.picks.some(p => p.cik === c)); },
      regCell(v) {
        if (v == null) return { txt: '—', style: 'color: var(--text-3)' };
        const a = Math.min(1, Math.abs(v) / 0.4);
        return { txt: fmtSignedPct(v, 0), style: `background: rgba(${v >= 0 ? '52,211,153' : '251,113,133'}, ${(0.05 + a * 0.45).toFixed(3)}); color: ${a > 0.6 ? '#fff' : 'var(--text-2)'}` };
      },

      // ── feed ─────────────────────────────────────────────────────────────
      fundById(id) { return this.funds.find(f => f.id === id); },
      edgarLink(cik, acc) { return `https://www.sec.gov/Archives/edgar/data/${cik}/${String(acc).replace(/-/g, '')}/`; },

      // ── systematic ───────────────────────────────────────────────────────
      get sysRows() {
        const r = (((this.cons.systematic || {}).rows || {})[this.period]) || [];
        return [...r].filter(x => !this.isFundSec(x[0])).sort((a, b) => (b[3] + b[4] - b[5] - b[6]) - (a[3] + a[4] - a[5] - a[6]) || b[16] - a[16]).slice(0, 60);
      },
      get sysOptions() {
        const r = (((this.cons.systematic || {}).rows || {})[this.period]) || [];
        return [...r].sort((a, b) => (b[12] + b[13]) - (a[12] + a[13])).slice(0, 15);
      },
    };
  };
})();
