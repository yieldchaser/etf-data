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
  // Data files are read-only. Freezing them keeps Alpine from wrapping every row of every file in a
  // reactive proxy (a frozen object is left as is), which made table renders take seconds on laptops.
  const getJSON = (u) => fetch(u, { cache: 'no-cache' }).then(r => (r.ok ? r.json() : Promise.reject(r.status)))
    .then(d => (d && typeof d === 'object' ? Object.freeze(d) : d));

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
  const ordinal = (n) => { const v = Math.round(n), t = v % 100; return v + (t >= 11 && t <= 13 ? 'th' : ({ 1: 'st', 2: 'nd', 3: 'rd' }[v % 10] || 'th')); };
  function downloadCsv(name, head, rows) {
    const lines = [head.map(csvCell).join(',')].concat(rows.map(r => r.map(csvCell).join(',')));
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/csv' }));
    a.download = name; a.click();
  }
  const net = (x) => x[3] + x[4] - x[5] - x[6];
  // Alpine getters are recomputed on every read, and tables read them once per cell. memo() keeps
  // the last result while its inputs (compared by identity) are unchanged. Held outside Alpine state.
  const _memo = new Map();
  function memo(key, deps, fn) {
    const hit = _memo.get(key);
    if (hit && hit.deps.length === deps.length && hit.deps.every((d, i) => d === deps[i])) return hit.val;
    const val = fn();
    _memo.set(key, { deps, val });
    return val;
  }

  window.thirteenF = function () {
    return {
      loading: true, error: '',
      meta: {}, funds: [], sec: {}, prices: {}, stocks: {}, overlap: null,
      cons: {}, sel: 'all', pendingSel: null, selError: '', period: '', tab: 'overview',
      tabs: [
        { id: 'overview', label: 'Overview' }, { id: 'consensus', label: 'Consensus' },
        { id: 'changes', label: 'Changes' }, { id: 'heatmap', label: 'Heatmap' },
        { id: 'funds', label: 'Funds' }, { id: 'overlap', label: 'Overlap' },
        { id: 'options', label: 'Options' }, { id: 'factors', label: 'Sectors & factors' }, { id: 'systematic', label: 'Systematic flow' },
        { id: 'scout', label: 'Manager screen' }, { id: 'feed', label: 'Filings & stakes' },
      ],
      factors: null, scout: null, feed: null, optionsData: null, scoutFilter: 'all', scoutSort: 'ir', scoutDir: -1,
      q: '', minHolders: 2, sortKey: 'score', sortDir: -1, expanded: null, consLimit: 50,
      heatMetric: 'holders', heatQ: '', heatSort: -1, heatSortDir: -1, scoutQ: '', optEtfs: false, fundSort: 'value', fundSortDir: -1, fundGroup: 'all', fundQ: '',
      // drawers
      fund: null, fundData: null, fundQi: 0, compareQi: -1, fundFilter: '',
      stock: null, pair: null,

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
          // the per-stock holder file (several MB) and the systematic group load when first needed
          getJSON(D + 'overlap.json').then(o => { this.overlap = o; }).catch(() => {});
          getJSON(D + 'factors.json').then(o => { this.factors = o; }).catch(() => {});
          getJSON(D + 'scout.json').then(o => { this.scout = o; }).catch(() => {});
          getJSON(D + 'feed.json').then(o => { this.feed = o; }).catch(() => {});
          getJSON(D + 'options.json').then(o => { this.optionsData = o; }).catch(() => {});
          if (qs.get('fund')) this.openFund(qs.get('fund'));
          if (qs.get('stock')) this.openStock(qs.get('stock'));
          // ?ticker=NVDA (links from the ETF conviction pages): resolve the ticker to its 13F key
          if (qs.get('ticker')) {
            const t = qs.get('ticker').toUpperCase();
            const key = Object.keys(this.sec).find(k => (this.sec[k] || [])[0] === t && !this.isFundSec(k)) || Object.keys(this.sec).find(k => (this.sec[k] || [])[0] === t);
            if (key) this.openStock(key);
          }
          if (this.tab === 'systematic') this.loadSel('systematic');
        } catch (e) {
          this.error = 'The 13F data has not been built yet.';
        }
        this.loading = false;
        this.$watch('sel', () => { this.expanded = null; this.syncUrl(); });
        this.$watch('period', () => { this.expanded = null; this.syncUrl(); });
        this.$watch('tab', (t) => { this.syncUrl(); if (t === 'systematic') this.loadSel('systematic').catch(() => {}); });
      },
      async loadSel(s) { if (!this.cons[s]) { const d = await getJSON(D + `consensus_${s}.json`); this.cons = { ...this.cons, [s]: d }; } },
      // a group's file (several hundred KB) loads on first use; the current group stays on screen until it arrives
      async pickSel(s) {
        if (s === this.sel || this.pendingSel) return;
        this.pendingSel = s; this.selError = '';
        try { await this.loadSel(s); this.sel = s; } catch (e) { this.selError = `Could not load ${this.selLabel(s)}; try again.`; }
        this.pendingSel = null;
      },
      pickTab(id, ev) { this.tab = id; if (ev && ev.currentTarget) ev.currentTarget.blur(); },
      // which shared controls apply to the open tab
      get showGroups() { return ['overview', 'consensus', 'changes', 'heatmap', 'options', 'factors'].includes(this.tab); },
      get showQuarter() { return this.showGroups || this.tab === 'systematic'; },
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
      fmtMoney, fmtPct, fmtSignedPct, fmtPp, fmtInt, ordinal, net,
      label(p) { if (!p) return ''; const l = (this.meta.labels || {})[p]; if (l) return l; const d = new Date(p + 'T00:00:00Z'); return isNaN(d) ? p : `${d.getUTCFullYear()} Q${Math.floor(d.getUTCMonth() / 3) + 1}`; },
      tick(k) { return (this.sec[k] || [])[0] || ''; },
      nameOf(k) { return (this.sec[k] || [])[1] || k; },
      sectorOf(k) { return (this.sec[k] || [])[2] || ''; },
      isFundSec(k) { return !!(this.sec[k] || [])[3]; },
      // [4] = the ticker has a page on the ETF conviction dashboard (older files without it: assume yes)
      hasStockPage(k) { const s = this.sec[k] || []; return s.length < 5 ? true : !!s[4]; },
      fundFinder: '',
      pickFund() {
        const q = this.fundFinder.trim().toLowerCase(); if (!q) return;
        const f = this.funds.find(x => x.name.toLowerCase() === q) || this.funds.find(x => x.name.toLowerCase().includes(q) || (x.people || '').toLowerCase().includes(q));
        if (f) { this.openFund(f.id); this.fundFinder = ''; }
      },
      get _fundIndex() {
        return memo('fundIndex', [this.funds], () => ({ cik: new Map(this.funds.map(f => [f.cik, f])), id: new Map(this.funds.map(f => [f.id, f])) }));
      },
      fundByCik(c) { return this._fundIndex.cik.get(c); },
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
        const buy = this.netBuys.filter(x => !this.isFundSec(x[0])).slice(0, 3);
        const sell = this.netSells.filter(x => !this.isFundSec(x[0])).slice(0, 3);
        const names = (xs) => xs.map(x => `${this.tickerLabel(x[0])} (${net(x) > 0 ? '+' : '−'}${Math.abs(net(x))})`);
        const join = (a) => a.length > 1 ? `${a.slice(0, -1).join(', ')} and ${a[a.length - 1]}` : (a[0] || '—');
        return `Most net buying: ${join(names(buy))} · most net selling: ${join(names(sell))}`;
      },
      get cards() {
        const r = this.rows.filter(x => !this.isFundSec(x[0]));
        if (!r.length) return [];
        const pick = (fn) => r.reduce((a, b) => (fn(b) > fn(a) ? b : a), r[0]);
        const crowd = pick(x => x[1] * 1000 + x[7]);
        const bought = this.netBuys.find(x => !this.isFundSec(x[0])) || pick(x => net(x) * 1000 + x[18]);
        const sold = this.netSells.find(x => !this.isFundSec(x[0])) || pick(x => -net(x) * 1000 + x[1]);
        const bet = pick(x => x[9]);
        const calls = pick(x => x[12]);
        const puts = pick(x => x[13]);
        return [
          { l: 'Most net buying', k: bought[0], v: `net +${net(bought)} · ${bought[3]} opened · ${bought[4]} added`, c: 'var(--up)' },
          { l: 'Most net selling', k: sold[0], v: `net −${Math.abs(net(sold))} · ${sold[6]} sold out · ${sold[5]} trimmed`, c: 'var(--down)' },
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
      get consRows() { return memo('consRows', [this.rows, this.q, this.minHolders, this.sortKey, this.sortDir, this.prices, this.sec], () => this._consRows()); },
      _consRows() {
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
        downloadCsv(`13f_consensus_${this.sel}_${this.period}.csv`,
          ['ticker', 'name', 'score', 'holders', 'holders_prev', 'new', 'added', 'trimmed', 'exited', 'net', 'avg_weight', 'max_weight', 'top10', 'call_value', 'put_value', 'quarter_end_price', 'price_now'],
          this.consRows.map(r => [this.tick(r[0]), this.nameOf(r[0]), r[18], r[1], r[2], r[3], r[4], r[5], r[6], net(r), r[7], r[9], r[11], r[12], r[13], r[17], this.priceNow(r[0])]));
      },

      // ── changes ──────────────────────────────────────────────────────────
      get changes() { return ((this.data.changes || {})[this.period]) || {}; },
      // ranked over every security in the quarter (built server-side), not just the top rows by score
      get netLists() { return ((this.data.net || {})[this.period]) || null; },
      get netBuys() { const n = this.netLists; return (n ? n.buy : this.rows.filter(x => net(x) > 0).sort((a, b) => net(b) - net(a) || b[1] - a[1])).slice(0, 15); },
      get netSells() { const n = this.netLists; return (n ? n.sell : this.rows.filter(x => net(x) < 0).sort((a, b) => net(a) - net(b) || b[2] - a[2])).slice(0, 15); },
      get steady() { return this.data.steady || { rising: [], falling: [] }; },
      get steadyPeriods() { const p = this.meta.periods || []; return p.slice(-6); },

      // ── heatmap ──────────────────────────────────────────────────────────
      get heat() { return this.data.heat || { periods: [], keys: [], holders: [], weight: [] }; },
      get heatMatrix() { return this.heatMetric === 'holders' ? this.heat.holders : this.heat.weight; },
      get heatMax() { const m = this.heatMatrix; return memo('heatMax', [m], () => Math.max(1e-9, ...m.flat())); },
      // row indices after search and sort (column j by value; -1 = consensus order)
      get heatRows() { return memo('heatRows', [this.heat, this.heatQ, this.heatSort, this.heatSortDir, this.heatMetric, this.sec], () => this._heatRows()); },
      _heatRows() {
        const q = this.heatQ.trim().toUpperCase(), m = this.heatMatrix;
        let idx = this.heat.keys.map((k, i) => i);
        if (q) idx = idx.filter(i => this.tick(this.heat.keys[i]).toUpperCase().includes(q) || this.nameOf(this.heat.keys[i]).toUpperCase().includes(q));
        if (this.heatSort === 'ticker') return idx.sort((a, b) => this.heatSortDir * this.tickerLabel(this.heat.keys[a]).localeCompare(this.tickerLabel(this.heat.keys[b])));
        if (this.heatSort >= 0) idx.sort((a, b) => this.heatSortDir * (((m[a] || [])[this.heatSort] || 0) - ((m[b] || [])[this.heatSort] || 0)));
        return idx;
      },
      heatSortBy(c) { if (this.heatSort === c) this.heatSortDir *= -1; else { this.heatSort = c; this.heatSortDir = c === 'ticker' ? 1 : -1; } },
      heatSortCls(c) { return this.heatSort === c ? (this.heatSortDir < 0 ? 'sort-desc' : 'sort-asc') : ''; },
      exportHeatCsv() {
        const h = this.heat, m = this.heatMatrix;
        downloadCsv(`13f_heatmap_${this.heatMetric}_${this.sel}.csv`, ['ticker', 'name', 'sector', ...h.periods],
          this.heatRows.map(i => [this.tick(h.keys[i]), this.nameOf(h.keys[i]), this.sectorOf(h.keys[i]), ...h.periods.map((p, j) => (m[i] || [])[j] || 0)]));
      },
      heatCell(i, j) {
        const row = this.heatMatrix[i] || [];
        const v = row[j] || 0;
        const prev = j > 0 ? (row[j - 1] || 0) : v;
        const a = Math.min(1, v / this.heatMax);
        const tint = v > prev ? '52,211,153' : v < prev ? '251,113,133' : '34,211,238';
        return { v, txt: this.heatMetric === 'holders' ? (v || '·') : (v ? (v * 100).toFixed(1) + '%' : '·'),
                 style: `background: rgba(${tint}, ${(0.06 + a * 0.5).toFixed(3)}); color: ${a > 0.55 ? '#fff' : 'var(--text-2)'};` };
      },

      // ── funds ────────────────────────────────────────────────────────────
      get fundGroups() { return ['all', ...Object.keys(this.meta.groups || {})]; },
      get fundRows() { return memo('fundRows', [this.funds, this.fundQ, this.fundGroup, this.fundSort, this.fundSortDir], () => this._fundRows()); },
      _fundRows() {
        const q = this.fundQ.trim().toUpperCase();
        let r = this.funds.filter(f => this.fundGroup === 'all' || f.group === this.fundGroup);
        if (q) r = r.filter(f => (f.name + ' ' + f.people + ' ' + f.sec_name).toUpperCase().includes(q));
        const key = { value: f => f.latest.value, value_all: f => f.latest.value_all, positions: f => f.latest.positions,
                      top10: f => f.latest.top10, eff_n: f => f.latest.eff_n, turnover: f => f.turnover_avg ?? -1,
                      copy: f => f.copy ?? -1, options: f => f.latest.options_share, first: f => f.first, name: f => f.name,
                      filed: f => f.latest.filed }[this.fundSort];
        return [...r].sort((a, b) => { const x = key(a), y = key(b); return this.fundSortDir * (typeof x === 'string' ? x.localeCompare(y) : (x ?? 0) - (y ?? 0)); });
      },
      exportFundsCsv() {
        downloadCsv('13f_funds.csv', ['fund', 'people', 'group', 'long_book', 'incl_options', 'positions', 'top10', 'eff_n', 'turnover_qtr', 'kept_4q', 'options_share', 'last_filed', 'quarters'],
          this.fundRows.map(f => [f.name, f.people, this.groupLabel(f.group), f.latest.value, f.latest.value_all, f.latest.positions, f.latest.top10, f.latest.eff_n, f.turnover_avg, f.copy, f.latest.options_share, f.latest.filed, f.quarters]));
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
        if (rows) {
          downloadCsv(`13f_${this.fund.id}_${this.fq.p}.csv`, ['ticker', 'name', `shares_${this.fqCompare.p}`, `shares_${this.fq.p}`, `value_${this.fqCompare.p}`, `value_${this.fq.p}`],
            rows.map(r => [this.tick(r.k), this.nameOf(r.k), r.s0, r.s1, r.v0, r.v1]));
        } else {
          downloadCsv(`13f_${this.fund.id}_${this.fq.p}.csv`, ['ticker', 'name', 'value', 'shares', 'weight', 'action', 'share_change', 'call_value', 'put_value'],
            this.fundHoldings.map(h => [this.tick(h[0]), this.nameOf(h[0]), h[1], h[2], h[3], h[5], h[6], h[7], h[8]]));
        }
      },
      compareMode: false,
      // bar chart with a y axis: gridlines at 0 / half / max, labels in HTML so they are not stretched
      barsSvg(bars, fill, outline, height, max, fmt) {
        const grid = [0, 0.5, 1].map(f => `<line x1="0" x2="100" y1="${(40 - f * 40).toFixed(2)}" y2="${(40 - f * 40).toFixed(2)}" stroke="rgba(255,255,255,${f ? 0.07 : 0.18})" stroke-width="1" vector-effect="non-scaling-stroke"${f ? ' stroke-dasharray="2 3"' : ''}/>`).join('');
        const r = bars.map(b => (outline && b.ha != null ? `<rect x="${b.x.toFixed(2)}" y="${(40 - b.ha * 0.4).toFixed(2)}" width="${b.w.toFixed(2)}" height="${(b.ha * 0.4).toFixed(2)}" fill="none" stroke="${outline}" stroke-width="1" vector-effect="non-scaling-stroke"/>` : '')
          + `<rect x="${b.x.toFixed(2)}" y="${(40 - b.h * 0.4).toFixed(2)}" width="${b.w.toFixed(2)}" height="${(b.h * 0.4).toFixed(2)}" fill="${b.on ? fill.replace(/[\d.]+\)$/, '0.95)') : fill}"><title>${b.tip}</title></rect>`).join('');
        const lab = (f) => `<span style="position:absolute;right:calc(100% + 6px);top:${((1 - f) * height - 6).toFixed(0)}px;font:10px ui-monospace,monospace;color:var(--text-3);white-space:nowrap">${fmt ? fmt(max * f) : ''}</span>`;
        return `<div style="position:relative;margin-left:${fmt ? 52 : 0}px">${fmt ? lab(1) + lab(0.5) + lab(0) : ''}<svg viewBox="0 0 100 40" preserveAspectRatio="none" style="width:100%;height:${height}px;display:block;overflow:visible">${grid}${r}</svg></div>`;
      },
      histSvg(f) { const b = this.histBars(f); return this.barsSvg(b.map(x => ({ ...x, h: x.hl, tip: `${this.label(x.p)}: ${fmtMoney(x.v)} long · ${fmtMoney(x.va)} incl. options` })), 'rgba(34,211,238,0.55)', 'rgba(34,211,238,0.35)', 120, b.max, fmtMoney); },
      optSvg(c) { const b = this.optBars(c.k); return this.barsSvg(b.map(x => ({ ...x, tip: `${this.label(x.p)}: ${c.f(x.v)}` })), `rgba(${c.c}, 0.45)`, null, 130, b.max, c.f); },
      histBars(f) {
        const h = f.hist.slice(-24), max = Math.max(1, ...h.map(x => x[2] || x[1] || 0));
        const w = 100 / Math.max(1, h.length);
        const out = h.map((x, i) => ({ x: i * w, w: w * 0.72, hl: ((x[1] || 0) / max) * 100, ha: ((x[2] || 0) / max) * 100, p: x[0], v: x[1], va: x[2] }));
        out.max = max; return out;
      },

      // ── stock drawer ─────────────────────────────────────────────────────
      stocksLoading: false,
      openStock(k) {
        this.stock = k; this.syncUrl();
        if (!this.stocksLoaded && !this.stocksLoading) {
          this.stocksLoading = true;
          getJSON(D + 'stocks.json').then(s => { this.stocks = s; this.stocksLoaded = true; }).catch(() => {}).finally(() => { this.stocksLoading = false; });
        }
      },
      stocksLoaded: false,
      closeStock() { this.stock = null; this.syncUrl(); },
      get stockPeriods() { return Object.keys(this.stocks[this.stock] || {}).sort(); },
      get stockHolders() {
        return this.holdersOf(this.stock).map(h => ({ h, f: this.fundByCik(h[0]) || { name: `CIK ${h[0]}`, group: '' } }))
          .sort((a, b) => (b.h[1] - a.h[1]) || ((b.h[3] + b.h[4]) - (a.h[3] + a.h[4])));
      },
      stockCount(p) { return (this.holdersOf(this.stock, p)).filter(h => h[1] > 0).length; },
      get stockMax() { return Math.max(1, ...this.stockPeriods.map(p => this.stockCount(p))); },
      findRow(s, k) {
        const d = this.cons[s] || {}, n = (d.net || {})[this.period] || {};
        return ((d.rows || {})[this.period] || []).find(r => r[0] === k) || (n.buy || []).find(r => r[0] === k) || (n.sell || []).find(r => r[0] === k);
      },
      // KPIs follow the active filter; when the stock is not in that group's data they fall back to all fundamental funds
      get stockRowSel() { const r = this.findRow(this.sel, this.stock); return r ? this.sel : (this.findRow('all', this.stock) ? 'all' : null); },
      get stockRow() { const s = this.stockRowSel; return s ? this.findRow(s, this.stock) : null; },

      // ── overlap ──────────────────────────────────────────────────────────
      get overlapPairs() {
        const o = this.overlap; if (!o) return [];
        return memo('overlapPairs', [o], () => {
        const out = [];
        for (let i = 0; i < o.ids.length; i++) for (let j = i + 1; j < o.ids.length; j++) out.push({ a: o.ids[i], b: o.ids[j], v: o.m[i][j] });
        return out.sort((x, y) => y.v - x.v).slice(0, 24);
        });
      },
      get overlapMatrix() {
        const o = this.overlap; if (!o) return { ids: [], m: [] };
        return memo('overlapMatrix', [o, this.funds], () => {
        const order = o.ids.map((id, i) => ({ id, i, f: this.fundById(id) }))
          .sort((a, b) => (a.f?.group || '').localeCompare(b.f?.group || '') || (b.f?.latest.value || 0) - (a.f?.latest.value || 0)).slice(0, 36);
        return { ids: order.map(x => x.id), m: order.map(a => order.map(b => o.m[a.i][b.i])) };
        });
      },
      // the matrix body as one HTML string: ~1,300 cells with live bindings made this tab slow to open
      get overlapBodyHtml() {
        const om = this.overlapMatrix;
        return memo('overlapBody', [om], () => {
          const esc = (t) => String(t).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
          return om.ids.map((id, i) => {
            const name = esc(this.fundShort(id));
            const cells = om.m[i].map((v, j) => {
              if (i === j) return '<td class="c" style="background:#111;color:#333"></td>';
              const tip = `${name} × ${esc(this.fundShort(om.ids[j]))}: ${(v * 100).toFixed(1)}%`;
              return `<td class="c cursor-pointer" data-a="${esc(id)}" data-b="${esc(om.ids[j])}" title="${tip}" style="background: rgba(34,211,238,${(0.04 + v * 1.1).toFixed(3)}); color:${v > 0.4 ? '#fff' : 'var(--text-3)'}">${v >= 0.005 ? Math.round(v * 100) : '·'}</td>`;
            }).join('');
            return `<tr><td class="pl-3 text-[11px] text-zinc-300 cursor-pointer" data-a="${esc(id)}">${name}</td>${cells}</tr>`;
          }).join('');
        });
      },
      async openPair(a, b) {
        if (!a || !b || a === b) return;
        this.pair = { a, b, rows: null };
        try {
          const [A, B] = await Promise.all([getJSON(D + `funds/${a}.json`), getJSON(D + `funds/${b}.json`)]);
          const p = this.overlap ? this.overlap.p : null;
          const pick = (d) => d.quarters.find(q => q.p === p) || d.quarters[d.quarters.length - 1];
          const qa = pick(A), qb = pick(B);
          const wa = new Map(qa.h.filter(h => h[3] > 0).map(h => [h[0], h[3]])), wb = new Map(qb.h.filter(h => h[3] > 0).map(h => [h[0], h[3]]));
          const rows = [...wa.keys()].filter(k => wb.has(k)).map(k => ({ k, a: wa.get(k), b: wb.get(k), m: Math.min(wa.get(k), wb.get(k)) })).sort((x, y) => y.m - x.m);
          if (this.pair && this.pair.a === a && this.pair.b === b) this.pair = { a, b, rows, pa: qa.p, pb: qb.p, total: rows.reduce((s, r) => s + r.m, 0) };
        } catch (e) { this.pair = { a, b, rows: [], total: 0 }; }
      },
      closePair() { this.pair = null; },
      fundShort(id) { const f = this._fundIndex.id.get(id); return f ? f.name : id; },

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
      optPctLabel(key, long) { const p = this.optPctile(key); if (p == null) return ''; const o = `${ordinal(Math.max(1, p * 100))} pctile`; return long ? `${o} of quarters since ${this.label((this.optSeries[0] || {}).p)}` : o; },
      // directional lists: single stocks by default; ETFs and index products on request
      optList(id) { return (this.optView[id] || []).filter(x => this.optEtfs || !(x[3] != null ? x[3] : this.isFundSec(x[0]))).slice(0, 15); },
      optBars(key) {
        const xs = this.optSeries, max = Math.max(1e-9, ...xs.map(x => x[key] || 0)), w = 100 / Math.max(1, xs.length);
        const out = xs.map((x, i) => ({ x: i * w, w: w * 0.7, h: ((x[key] || 0) / max) * 100, p: x.p, v: x[key], on: x.p === this.period }));
        out.max = max; return out;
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
      get scoutRows() { return memo('scoutRows', [this.scout, this.scoutFilter, this.scoutSort, this.scoutDir, this.scoutQ], () => this._scoutRows()); },
      _scoutRows() {
        if (!this.scout) return [];
        let r = this.scout.rows;
        if (this.scoutFilter === 'steady') r = r.filter(x => x.steady);
        if (this.scoutFilter === 'sensitive') r = r.filter(x => x.sensitive);
        if (this.scoutFilter === 'tech') r = r.filter(x => x.tech >= 0.5);
        if (this.scoutFilter === 'untracked') r = r.filter(x => !x.tracked);
        const q = this.scoutQ.trim().toUpperCase();
        if (q) r = r.filter(x => x.name.toUpperCase().includes(q));
        const k = this.scoutSort;
        if (k === 'name') return [...r].sort((a, b) => this.scoutDir * a.name.localeCompare(b.name));
        return [...r].sort((a, b) => this.scoutDir * ((a[k] ?? -99) - (b[k] ?? -99)));
      },
      exportScoutCsv() {
        const reg = (this.scout && this.scout.regimes) || [];
        downloadCsv('13f_manager_screen.csv', ['manager', 'cik', 'long_book', 'top10', 'tech', 'excess_yr_from_quarter_end', 'copy_yr_from_filing', 'ir', 'hit', 'max_dd', 'beta', ...reg, 'years_filing', 'consistent', 'cycle_dependent'],
          this.scoutRows.map(x => [x.name, x.cik, x.book, x.top10, x.tech, x.ex, x.copy, x.ir, x.hit, x.dd, x.beta, ...x.reg, x.years, x.steady ? 1 : 0, x.sensitive ? 1 : 0]));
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
      fundById(id) { return this._fundIndex.id.get(id); },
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
