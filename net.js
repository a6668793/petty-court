// 小事法庭的連線層：免登入，透過公共 MQTT 轉接站交換「在場狀態」。
// 測試版同時連兩個公共轉接站，任一個通就能玩；正式版只要把 BROKERS 換成自己的伺服器。
(() => {
  const BROKERS = window.COURT_BROKERS || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const ROOT = 'a6668793/petty-court/v1/';
  const GONE = 7000, MAX = 2048;
  let lib;
  const load = () => lib ||= new Promise((ok, no) => {
    const s = document.createElement('script');
    s.src = 'vendor/mqtt.min.js'; s.onload = ok; s.onerror = () => { lib = null; no(new Error('mqtt')); };
    document.head.append(s);
  });

  // 用網站伺服器的時間校正裝置時鐘，大家才會同時開庭
  async function offset() {
    try {
      const a = Date.now(), r = await fetch('net.js?t=' + a, { method: 'HEAD', cache: 'no-store' }), b = Date.now();
      const d = Date.parse(r.headers.get('date')) + 500 - (a + b) / 2;
      return Math.abs(d) > 1500 ? d : 0;
    } catch { return 0; }
  }

  async function join(name) {
    if (!/^[a-z0-9]{4,16}$/.test(name)) throw new Error('name');
    await load();
    const id = [...crypto.getRandomValues(new Uint8Array(8))].map(x => x.toString(16).padStart(2, '0')).join('');
    const base = ROOT + name + '/', mine = base + id, seen = new Map(), subs = [];
    let self = {}, seq = 0, closed = false;
    const list = () => [
      { peer: id, by: null, isMe: true, sameTab: true, kind: 'viewer', guest: false, presence: self },
      ...[...seen].filter(([, v]) => v.p).map(([k, v]) => ({ peer: k, by: null, isMe: false, sameTab: false, kind: 'viewer', guest: false, presence: v.p }))
    ];
    const fire = () => { if (!closed) { const peers = list(); subs.forEach(f => f({ peers })); } };
    const hear = (topic, buf) => {
      const who = topic.slice(base.length);
      if (who === id || !/^[0-9a-f]{16}$/.test(who) || buf.length > MAX) return;
      if (!buf.length) { if (seen.delete(who)) fire(); return; }
      let m; try { m = JSON.parse(buf.toString()); } catch { return; }
      if (!m || !Number.isFinite(m.n) || typeof m.p !== 'object' || !m.p) return;
      const old = seen.get(who);
      if (old && m.n <= old.n) return;                 // 兩個轉接站會收到重複訊息
      if (!old && seen.size >= 200) return;
      seen.set(who, { n: m.n, p: m.p, at: Date.now() }); fire();
    };
    const cs = BROKERS.map(url => {
      const c = window.mqtt.connect(url, { clientId: 'pc_' + id, clean: true, keepalive: 30, reconnectPeriod: 4000, connectTimeout: 8000, will: { topic: mine, payload: '', qos: 0, retain: false } });
      c.on('connect', () => c.subscribe(base + '+', { qos: 0 }));
      c.on('message', hear); c.on('error', () => {});
      return c;
    });
    const stop = () => { closed = true; clearInterval(tm); cs.forEach(c => { if (c.connected) c.publish(mine, ''); c.end(false); }); };
    const tm = setInterval(() => {
      let hit = false;
      for (const [k, v] of seen) if (Date.now() - v.at > GONE) { seen.delete(k); hit = true; }
      if (hit) fire();
    }, 1000);
    try {
      await new Promise((ok, no) => {
        const t = setTimeout(() => no(new Error('timeout')), 9000);
        cs.forEach(c => c.once('connect', () => { clearTimeout(t); ok(); }));
      });
    } catch (e) { stop(); throw e; }
    return {
      onPeers(f) { subs.push(f); setTimeout(fire); },
      async presence(patch) {
        self = { ...self, ...patch };
        for (const k in self) if (self[k] === null) delete self[k];
        const msg = JSON.stringify({ n: Date.now() * 10 + (seq++ % 10), p: self });
        cs.forEach(c => { if (c.connected) c.publish(mine, msg); });
      },
      leave: stop
    };
  }
  window.COURT_NET = { join, offset };

  // 網站版可以直接下載圖片
  window.claude = {
    use: async n => n === 'downloads' ? {
      async save({ filename, data }) {
        const a = document.createElement('a'); a.href = URL.createObjectURL(data); a.download = filename; a.click();
        setTimeout(() => URL.revokeObjectURL(a.href), 5000);
      }
    } : null
  };
})();
