const PAGE_SIZE = 20;
const CHART = { width: 760, height: 260, left: 46, right: 96, top: 12, bottom: 30 };

// 坐标轴刻度：取 1、2、5 这样的整数间隔，大约 count 个
function ticks(low, high, count) {
  const raw = (high - low) / count || 1, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map(n => n * power).find(s => s >= raw);
  const out = [];
  for (let i = Math.ceil(low / step); i * step <= high + step / 1e6; i++) out.push(Number((i * step).toPrecision(8)));
  return out;
}

Vue.createApp({
  data: () => ({
    token: sessionStorage.getItem('token') || '',
    me: null, scripts: [], workers: [], tasks: [], notices: [], detail: null,
    batches: [], batch: null, sortBy: '', mode: 'single', hover: null, showSkipped: false,
    search: { metric: '', trials: 20, parallel: 1, limit: true, minRatio: 0.5, maxRatio: 1.2, prune: true, pruneTrials: 5, pruneSteps: 5, ranges: {} },
    admin: { users: [], changes: [], dead: 0 },
    pipelines: [], runs: [], datasets: [], run: null, report: null, picked: [], experiment: null,
    runForm: { submitNo: crypto.randomUUID(), pipelineId: null, name: '', source: '', params: {} },
    filter: '', hasMore: false, error: '', busy: false,
    form: { submitNo: crypto.randomUUID(), scriptId: null, params: {}, gpuNeed: 1, priority: 0 },
    modes: { single: '跑一次', multi: '试多组参数', search: '自动搜索' },
    labels: { WAITING: '等待中', RUNNING: '运行中', SUCCESS: '成功', FAILED: '失败', CANCELLED: '已取消', PRUNED: '提前停止', SKIPPED: '跳过' },
  }),
  computed: {
    filters() { return { '': '全部', ...this.labels }; },
    multi() { return this.mode === 'multi'; },
    script() { return this.scripts.find(s => s.id === this.form.scriptId); },
    pipeline() { return this.pipelines.find(p => p.id === this.runForm.pipelineId); },
    runSteps() {
      const tasks = Object.fromEntries(this.run.tasks.map(t => [t.step, t])), decisions = JSON.parse(this.run.run.decisions);
      return JSON.parse(this.run.run.steps).map((s, i) => ({ ...s, n: i + 1, task: tasks[i + 1], decision: decisions[i + 1] }));
    },
    // 两次实验的对比，或者一次实验用的数据和上一版相比改了什么。两种都画成同样的表
    experimentView() {
      const e = this.experiment;
      if (!e) return null;
      const label = d => `${d.name} v${d.version}`;
      if (!e.diff) return { title: `任务 ${e.experiment.task.id} 的数据从哪来`, parts: e.dataChanges.map((d, i) => ({
        title: `${d.param}：${label(d.version)}，` + (d.previous ? `和 v${d.previous.version} 比` : '这是第一个版本'),
        heads: d.previous && [label(d.previous), label(d.version)], ...d.diff, steps: e.experiment.data[i].steps })) };
      const [x, y] = [e.a, e.b].map(r => JSON.parse(r.result?.metrics || '{}')), heads = [e.a, e.b].map(r => '任务 ' + r.task.id);
      const metrics = [...new Set([...Object.keys(x), ...Object.keys(y)])].sort().map(n => {
        const change = n in x && n in y ? Number((y[n] - x[n]).toFixed(3)) : '';
        return { name: n.replace(/@(.+)/, '（$1）'), a: x[n], b: y[n], change: change > 0 ? '+' + change : change };
      });
      return { title: heads.join(' 和 '), heads, metrics, parts: [{ title: '哪里不一样', heads, ...e.diff }] };
    },
    metricNames() { return Object.keys(JSON.parse(this.script?.metrics || '{}')); },
    defs() { return this.script ? JSON.parse(this.script.params) : {}; },
    combinations() {
      return this.multi ? Object.values(this.batchParams()).reduce((n, values) => n * new Set(values).size, 1) : 1;
    },
    // 只显示这一批里取值不同的参数；指标不全的排在最后
    batchTable() {
      const directions = JSON.parse(this.batch.batch.scriptMetrics || '{}');
      const rows = this.batch.results.map(r => ({ ...r, values: JSON.parse(r.params) }));
      const params = Object.keys(rows[0].values).filter(p => new Set(rows.map(r => r.values[p])).size > 1);
      const names = [...new Set([...Object.keys(directions), ...rows.flatMap(r => Object.keys(r.metrics || {}))])];
      const metrics = names.map(name => ({ name, arrow: { max: ' ↑', min: ' ↓' }[directions[name]] || '' }));
      const key = r => {
        if (!this.sortBy) return r.ranks?.sum ?? Infinity;
        const v = r.metrics?.[this.sortBy];
        return v === undefined ? Infinity : directions[this.sortBy] === 'max' ? -v : v;
      };
      rows.sort((a, b) => (key(a) === key(b) ? a.taskId - b.taskId : key(a) - key(b)));
      return { params, metrics, rows: rows.filter(r => this.showSkipped || r.status !== 'SKIPPED') };
    },
    searchConfig() { return this.batch?.search ? JSON.parse(this.batch.search.config) : null; },
    // 每组训练一条线。只分“提前停止”和其他两种颜色，最好的一条加粗并标出来
    chart() {
      const drawn = this.searchConfig ? this.batch.results.filter(r => r.curve?.length) : [];
      if (!drawn.length) return null;
      const { metric, goal } = this.searchConfig, sign = goal === 'max' ? 1 : -1;
      const all = drawn.flatMap(r => r.curve), xs = all.map(p => p[0]), ys = all.map(p => p[1]).sort((a, b) => a - b);
      // 刚开始训练时差得很远，会把后面的曲线压成一团，所以最差的 5% 不画进范围里
      const cut = Math.floor(ys.length * 0.05), [low, high] = sign > 0 ? [ys[cut], ys.at(-1)] : [ys[0], ys.at(-1 - cut)];
      const [x0, x1] = [Math.min(...xs), Math.max(...xs)], c = CHART;
      const x = v => c.left + (x1 === x0 ? 0.5 : (v - x0) / (x1 - x0)) * (c.width - c.left - c.right);
      const y = v => c.height - c.bottom - (high === low ? 0.5 : (v - low) / (high - low)) * (c.height - c.top - c.bottom);
      const done = drawn.filter(r => r.status === 'SUCCESS' && r.metrics?.[metric] !== undefined);
      const best = done.reduce((a, r) => (!a || sign * (r.metrics[metric] - a.metrics[metric]) > 0 ? r : a), null);
      const lines = drawn.map(r => {
        const dots = r.curve.map(([step, value]) => ({ step, value, x: x(step), y: y(value) }));
        return { id: r.taskId, status: r.status, kind: r === best ? 'best' : r.status === 'PRUNED' ? 'pruned' : 'other',
          dots, last: dots.at(-1), path: dots.map(d => `${d.x.toFixed(1)},${d.y.toFixed(1)}`).join(' ') };
      }).sort((a, b) => (a.kind === 'best') - (b.kind === 'best'));       // 最好的最后画，盖在上面
      return { metric, lines, yTicks: ticks(low, high, 4).map(v => ({ v, y: y(v) })),
        xTicks: ticks(x0, x1, 6).filter(Number.isInteger).map(v => ({ v, x: x(v) })) };
    },
  },
  mounted() {
    if (this.token) this.login();
    // 上一次还没回来就跳过：要确认的清单可能有几百 KB，网络慢时重复下载会越堵越慢
    let busy = false;
    setInterval(async () => {
      if (!this.me || document.hidden || busy) return;
      busy = true;
      await this.refresh();
      busy = false;
    }, 3000);
  },
  methods: {
    async api(path, body) {
      const res = await fetch('/api' + path, {
        method: body === undefined ? 'GET' : 'POST',
        headers: { Authorization: 'Bearer ' + this.token, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      const text = await res.text();
      const data = text ? JSON.parse(text) : null;
      if (!res.ok) {
        if (res.status === 401) this.logout();
        throw new Error(data?.message || '请求失败');
      }
      return data;
    },
    async guard(fn) {
      this.error = '';
      try { await fn(); } catch (e) { this.error = e.message; }
    },
    login() {
      return this.guard(async () => {
        this.me = await this.api('/me');
        sessionStorage.setItem('token', this.token);
        [this.scripts, this.pipelines, this.datasets] = await Promise.all([this.api('/scripts'), this.api('/pipelines'), this.api('/datasets')]);
        if (this.pipelines.length) { this.runForm.pipelineId = this.pipelines[0].id; this.resetRunParams(); }
        if (this.scripts.length) { this.form.scriptId = this.scripts[0].id; this.resetParams(); }
        await this.refresh();
      });
    },
    logout() {
      sessionStorage.removeItem('token');
      Object.assign(this, { me: null, token: '', tasks: [], notices: [], detail: null, batches: [], batch: null, runs: [], run: null, report: null, picked: [], experiment: null });
    },
    resetParams() {
      const s = this.search;
      if (!this.metricNames.includes(s.metric)) s.metric = this.metricNames[0] || '';
      s.parallel = Math.min(s.parallel, this.me.maxGpu) || 1;
      s.ranges = Object.fromEntries(Object.entries(this.defs).map(([k, d]) => [k, this.options(d) ? [] : { min: '', max: '' }]));
      const first = d => d.default ?? this.options(d)[0];
      const start = d => (!this.multi ? first(d) : this.options(d) ? [first(d)] : String(d.default));
      this.form.params = Object.fromEntries(Object.entries(this.defs).map(([k, d]) => [k, start(d)]));
    },
    // 只能从几个值里选的参数，返回有哪些值；能随便填的返回 undefined
    options(def) { return def.type === 'dataset' ? this.datasets.map(d => `${d.name} v${d.version}`) : def.values; },
    batchParams() {
      const split = v => String(v).split(/[,，\s]+/).filter(Boolean).map(Number);
      return Object.fromEntries(Object.entries(this.form.params).map(([k, v]) => [k, Array.isArray(v) ? v : split(v)]));
    },
    // 没填范围的参数就固定用基准值
    searchBody() {
      const s = this.search, picked = Object.entries(s.ranges).filter(([, r]) => (Array.isArray(r) ? r.length : r.min !== '' || r.max !== ''));
      const space = Object.fromEntries(picked.map(([k, r]) => [k, Array.isArray(r) ? { values: r } : r]));
      const limit = s.limit && this.script.estimate;
      return { submitNo: this.form.submitNo, scriptId: this.form.scriptId, gpuNeed: this.form.gpuNeed, params: this.form.params, space,
        metric: s.metric, trials: s.trials, parallel: s.parallel, minRatio: limit ? s.minRatio : null, maxRatio: limit ? s.maxRatio : null,
        pruneTrials: s.prune ? s.pruneTrials : null, pruneSteps: s.prune ? s.pruneSteps : null };
    },
    resetRunParams() {
      this.runForm.params = Object.fromEntries(this.pipeline.steps.map(s =>
        [s.name, Object.fromEntries(Object.entries(JSON.parse(s.params)).map(([k, d]) => [k, d.default]))]));
    },
    startRun() {
      if (this.busy) return;
      this.busy = true;
      return this.guard(async () => {
        const run = await this.api('/runs', this.runForm);
        this.runForm.submitNo = crypto.randomUUID();
        await this.refresh();
        await this.showRun(run.id);
      }).finally(() => { this.busy = false; });
    },
    openRun(id) {
      return this.guard(async () => {
        await this.showRun(id);
        this.$refs.run.scrollIntoView({ block: 'nearest' });
      });
    },
    // 清单可能有几百 KB，只在走到等人确认的那一步时取一次；勾选过的不会被定时刷新冲掉
    async showRun(id, refreshing) {
      const run = await this.api('/runs/' + id), { step, status } = run.run;
      if (refreshing && this.run?.run.id !== id) return;                  // 等待期间已经关掉，或者换了一个
      if (status !== 'CONFIRMING') this.report = null;
      else if (this.report?.key !== id + '-' + step) this.report = { key: id + '-' + step, ...await this.api(`/runs/${id}/steps/${step}/report`) };
      this.run = run;
      await this.$nextTick();
    },
    confirmRun() {
      const { id, step } = this.run.run, remove = this.report.items.filter(i => i.checked).map(i => i.id);
      return this.actRun(id, 'confirm', { step, remove });
    },
    actRun(id, name, body = {}) {
      return this.guard(async () => { await this.api(`/runs/${id}/${name}`, body); await this.refresh(); });
    },
    runStatus(r) {
      const steps = JSON.parse(r.steps);
      return { RUNNING: `第 ${r.step} 步，共 ${steps.length} 步：${steps[r.step - 1].name}`, CONFIRMING: `等你确认：${steps[r.step - 1].name}`,
        DONE: '已发布', CANCELLED: '已取消' }[r.status];
    },
    counts(d) { const { total, ...rest } = JSON.parse(d.counts); return `${total} 个（` + Object.entries(rest).map(e => e.join(' ')).join('，') + '）'; },
    submit() {
      if (this.busy) return;
      this.busy = true;
      return this.guard(async () => {
        const { submitNo, scriptId, gpuNeed } = this.form;
        if (this.mode === 'single') await this.api('/tasks', this.form);
        else {
          const created = this.multi ? await this.api('/batches', { submitNo, scriptId, gpuNeed, params: this.batchParams() })
            : await this.api('/batches/search', this.searchBody());
          this.batch = await this.api('/batches/' + created.id);
        }
        // 提交成功才换新编号；网络出错时编号不变，再点一次也不会多出一个任务
        this.form.submitNo = crypto.randomUUID();
        await this.refresh();
      }).finally(() => { this.busy = false; });
    },
    page(beforeId) {
      const q = new URLSearchParams();
      if (this.filter) q.set('status', this.filter);
      if (beforeId) q.set('beforeId', beforeId);
      return this.api('/tasks?' + q);
    },
    // 定时刷新只更新第一页，已经翻出来的旧任务保留
    async refresh() {
      try {
        const filter = this.filter;
        const [first, workers, notices, batches, runs, datasets] = await Promise.all(
          [this.page(), this.api('/workers'), this.api('/notices'), this.api('/batches'), this.api('/runs'), this.api('/datasets')]);
        if (filter !== this.filter) return;
        const last = first.length ? first[first.length - 1].id : 0;
        const older = first.length === PAGE_SIZE ? this.tasks.filter(t => t.id < last) : [];
        if (!older.length) this.hasMore = first.length === PAGE_SIZE;
        this.tasks = [...first, ...older];
        Object.assign(this, { workers, notices, batches, runs, datasets });
        if (this.run) await this.showRun(this.run.run.id, true);
        if (this.me?.admin) {
          const [users, changes, queues] = await Promise.all([this.api('/admin/users'), this.api('/admin/changes?limit=8'),
            this.api('/admin/queues').catch(() => ({}))]);      // RabbitMQ 停了也不能影响其他内容
          this.admin = { users, changes, dead: queues['task.dead']?.messages || 0 };
        }
        const openedBatch = this.batch?.batch.id;
        if (openedBatch) {
          const fresh = await this.api('/batches/' + openedBatch);
          if (this.batch?.batch.id === openedBatch) this.batch = fresh;
        }
        const opened = this.detail?.task.id;
        if (opened) {
          const fresh = await this.api('/tasks/' + opened);
          if (this.detail?.task.id === opened) this.detail = fresh;   // 等待期间可能已经关掉或换了一个
        }
      } catch (e) { this.error = e.message; }
    },
    more() {
      return this.guard(async () => {
        const next = await this.page(this.tasks[this.tasks.length - 1].id);
        this.tasks.push(...next);
        this.hasMore = next.length === PAGE_SIZE;
      });
    },
    setFilter(key) {
      Object.assign(this, { filter: key, tasks: [], error: '' });
      return this.refresh();
    },
    open(id) {
      return this.guard(async () => {
        this.detail = await this.api('/tasks/' + id);
        await this.$nextTick();
        this.$refs.detail.scrollIntoView({ block: 'nearest' });
      });
    },
    openNotice(n) { return n.runId ? this.openRun(n.runId) : n.batchId ? this.openBatch(n.batchId) : n.taskId && this.open(n.taskId); },
    // 点两个任务的“对比”，就打开它们的对比
    pick(id) {
      this.picked = this.picked.includes(id) ? [] : [...this.picked, id].sort((a, b) => a - b);
      if (this.picked.length < 2) return;
      const [a, b] = this.picked;
      this.picked = [];
      return this.showExperiment(`compare?a=${a}&b=${b}`);
    },
    showExperiment(path) {
      return this.guard(async () => {
        this.experiment = await this.api('/experiments/' + path);
        await this.$nextTick();
        this.$refs.experiment.scrollIntoView({ block: 'nearest' });
      });
    },
    usesData(t) { return this.datasets.some(d => Object.values(JSON.parse(t.params)).includes(`${d.name} v${d.version}`)); },
    act(id, name) {
      return this.guard(async () => { await this.api(`/tasks/${id}/${name}`, {}); await this.refresh(); });
    },
    openBatch(id) {
      return this.guard(async () => {
        this.batch = await this.api('/batches/' + id);
        Object.assign(this, { sortBy: '', hover: null, showSkipped: false });
        await this.$nextTick();
        this.$refs.batch.scrollIntoView({ block: 'nearest' });
      });
    },
    actBatch(id, name) {
      return this.guard(async () => { await this.api(`/batches/${id}/${name}`, {}); await this.refresh(); });
    },
    progress(b) {
      const parts = [['成功', b.success], ['提前停止', b.pruned], ['失败', b.failed], ['取消', b.cancelled], ['跳过', b.skipped], ['运行中', b.running], ['等待', b.waiting]];
      const state = { RUNNING: '搜索中，', DONE: '搜索结束，', CANCELLED: '搜索已取消，' }[b.searchStatus] || '';
      return `${state}共 ${b.total} 个：` + parts.filter(p => p[1]).map(p => p.join(' ')).join('，');
    },
    // 鼠标移到图上，找最近的一个点
    moveOnChart(e) {
      const box = e.currentTarget.getBoundingClientRect(), scale = CHART.width / box.width;
      const mx = (e.clientX - box.left) * scale, my = (e.clientY - box.top) * scale;
      let near = null;
      for (const line of this.chart.lines) for (const dot of line.dots) {
        const far = Math.hypot(dot.x - mx, dot.y - my);
        if (far < 40 && (!near || far < near.far)) near = { far, line, dot };
      }
      this.hover = near;
    },
    readNotices() {
      const maxId = this.notices[0].id;       // 只标记看到的，期间新来的通知不受影响
      return this.guard(async () => { await this.api('/notices/read?maxId=' + maxId, {}); await this.refresh(); });
    },
    setQuota(u) {
      const value = prompt(`${u.name} 最多同时用几张卡？`, u.maxGpu);
      if (value === null) return;
      return this.guard(async () => { await this.api(`/admin/users/${u.id}/max-gpu`, { value: Number(value) }); await this.refresh(); });
    },
    resendDead() {
      return this.guard(async () => { await this.api('/admin/queues/dead/resend', {}); await this.refresh(); });
    },
    toggleWorker(w) {
      return this.guard(async () => { await this.api(`/admin/workers/${w.id}/enabled`, { value: !w.enabled }); await this.refresh(); });
    },
    statusText(t) {
      if (t.status === 'RUNNING' && t.cancelRequested) return '正在取消';
      if (t.status === 'WAITING' && t.nextRunAt) return '等待重试';
      return this.labels[t.status];
    },
    attemptText(a) {
      if (!a.endedAt) return '执行中';
      return a.exitCode === null ? '执行机失去联系' : '退出码 ' + a.exitCode;
    },
    time(s) { return s.slice(5, 19).replace('T', ' '); },
    duration(t) {
      if (!t.startedAt || !t.finishedAt) return '';
      const sec = Math.round((new Date(t.finishedAt) - new Date(t.startedAt)) / 1000);
      return sec < 60 ? sec + ' 秒' : Math.floor(sec / 60) + ' 分 ' + sec % 60 + ' 秒';
    },
  },
}).mount('#app');
