Vue.createApp({
  data: () => ({
    token: sessionStorage.getItem('token') || '', me: null, jobs: [], datasets: [], error: '', busy: false,
    clip: null, at: 0, images: {}, dirty: false, asking: 0,        // images：第几张 → 图片地址
    form: { submitNo: crypto.randomUUID(), dataset: '', name: '', clipSize: 20 },
  }),
  computed: {
    reviewing() { return this.clip.clip.status === 'REVIEWING'; },
    no() { return this.clip.clip.fromNo + this.at; },
    box() { return this.clip.boxes[this.at]; },
    model() { return this.clip.modelBoxes[this.at]; },
  },
  async mounted() {
    if (!this.token) return;
    await this.guard(async () => {
      this.me = await this.api('/me');
      this.datasets = await this.api('/datasets');
      await this.refresh();
      this.show(await this.api('/label/mine'));         // 刷新页面以后，接着标手里的那一段
    });
    setInterval(() => { if (this.me && !document.hidden) this.guard(this.refresh, true); }, 5000);
    setInterval(() => { if (this.clip && this.dirty && !this.busy) this.save(); }, 30000);
    addEventListener('keydown', e => {
      if (!this.clip || e.target.tagName === 'INPUT') return;
      const move = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
      if (move) this.at = Math.min(this.clip.boxes.length - 1, Math.max(0, this.at + move));
    });
  },
  watch: { at() { this.loadImages(); } },
  methods: {
    async request(path, body) {
      const res = await fetch('/api' + path, {
        method: body === undefined ? 'GET' : 'POST',
        headers: { Authorization: 'Bearer ' + this.token, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      if (!res.ok) throw new Error((await res.json().catch(() => null))?.message || '请求失败');
      return res;
    },
    async api(path, body) {
      const text = await (await this.request(path, body)).text();
      return text ? JSON.parse(text) : null;
    },
    async guard(fn, quiet) {
      if (!quiet) this.error = '';
      try { return await fn(); } catch (e) { this.error = e.message; }
    },
    // 正在请求时不接受第二次点击
    async once(fn) {
      if (this.busy) return;
      this.busy = true;
      await this.guard(fn);
      this.busy = false;
    },
    async refresh() { this.jobs = await this.api('/label/jobs'); },
    show(clip) {
      Object.values(this.images).forEach(URL.revokeObjectURL);
      Object.assign(this, { clip, at: 0, images: {}, dirty: false });
      if (clip) this.loadImages();
    },
    // 图片接口也要登录，<img> 带不了令牌，所以自己取回来。顺便把后面 3 张也取了，翻页不用等
    async loadImages() {
      const { id, fromNo, toNo } = this.clip.clip;
      for (let no = this.no; no < Math.min(toNo, this.no + 4); no++) {
        if (this.images[no]) continue;
        const blob = await this.guard(async () => (await this.request(`/label/clips/${id}/images/${no}`)).blob(), true);
        if (this.clip?.clip.id !== id) return;          // 等待期间已经换了一段
        if (blob) this.images[no] = URL.createObjectURL(blob);
      }
    },
    create() {
      return this.once(async () => {
        await this.api('/label/jobs', this.form);
        this.form.submitNo = crypto.randomUUID();
        await this.refresh();
      });
    },
    cancel(id) {
      if (!confirm('取消以后，已经标好的也不会发布。确定取消？')) return;
      return this.once(async () => { await this.api(`/label/jobs/${id}/cancel`, {}); await this.refresh(); this.show(await this.api('/label/mine')); });
    },
    claim(id, review) {
      return this.once(async () => {
        const clip = await this.api(`/label/jobs/${id}/claim?review=${review}`, {});
        if (!clip) throw new Error(review ? '没有可以审核的（不能审核自己标的）' : '没有可以领的了');
        this.show(clip);
        await this.refresh();
      });
    },
    changed(i) { return JSON.stringify(this.clip.boxes[i]) !== JSON.stringify(this.clip.modelBoxes[i]); },
    setBox(box) {
      this.clip.boxes[this.at] = box && [...box];
      this.dirty = true;
    },
    // 点一下目标，由模型画框。算的时候可以翻到别的图，回来以后还是改原来那张
    async click(e) {
      if (this.reviewing) return;
      const area = e.currentTarget.getBoundingClientRect(), { id } = this.clip.clip, { at, no } = this;
      const x = Math.floor((e.clientX - area.left) / area.width * this.clip.width), y = Math.floor((e.clientY - area.top) / area.height * this.clip.height);
      this.asking++;
      await this.guard(async () => {
        const { box } = await this.api(`/label/clips/${id}/predict`, { no, x, y });
        if (this.clip?.clip.id !== id) return;
        if (!box) throw new Error('这里没有找到目标，换个地方点');
        this.clip.boxes[at] = box;
        this.dirty = true;
      });
      this.asking--;
    },
    setCorner(k, value) {
      const box = [...(this.box || [0, 0, this.clip.width, this.clip.height])];
      box[k] = Math.round(Number(value));
      this.setBox(box);
    },
    body() { return { version: this.clip.clip.version, boxes: this.clip.boxes }; },
    save() {
      return this.once(async () => {
        const body = this.body(), sent = JSON.stringify(body.boxes);
        this.clip.clip.version = (await this.api(`/label/clips/${this.clip.clip.id}/save`, body)).version;
        this.dirty = JSON.stringify(this.clip.boxes) !== sent;      // 保存期间又改了，还要再存一次
      });
    },
    finish(action, note) {
      return this.once(async () => {
        await this.api(`/label/clips/${this.clip.clip.id}/${action}`, action === 'submit' ? this.body() : { version: this.clip.clip.version, note });
        this.show(null);
        await this.refresh();
      });
    },
    reject() {
      const note = prompt('哪里不对？会告诉标注的人');
      if (note) return this.finish('reject', note);
    },
    statusText(j) {
      return { PREPARING: `预标注中（任务 ${j.taskId}）`, LABELING: `通过 ${j.accepted} / ${j.total} 段`, PUBLISHING: `导出中（任务 ${j.taskId}）`,
        DONE: '已发布', CANCELLED: '已取消' }[j.status];
    },
    time(s) { return s.slice(11, 16); },
  },
}).mount('#app');
