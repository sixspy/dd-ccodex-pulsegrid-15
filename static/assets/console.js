const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;

const SAMPLE = "68 0E 00 00 00 00 01 01 03 00 0B 00 F3 03 00 01";
const VIEW_ID = "PG-REJ-15";
const CRITERION_LABEL = "口径甲 · 严格分列（选定不变）";

function readDetail(payload) {
  if (!payload) return "请求失败";
  if (typeof payload.detail === "string") return payload.detail;
  if (payload.error) return payload.error;
  return "请求格式不对";
}

createApp({
  setup() {
    const token = ref(sessionStorage.getItem("pulsegrid.token") || "");
    const badge = ref("grid01");
    const pin = ref("grid01");
    const me = ref(null);
    const stations = ref([]);
    const inbox = ref([]);
    const telemetry = ref([]);
    const quarantine = ref([]);
    const links = ref([]);
    const frames = ref([]);
    const batchNo = ref("");
    const hexBody = ref("");
    const note = ref("");
    const selected = ref("");
    const clock = ref("");
    const error = ref("");
    const busy = ref(false);
    // PG-REJ-15 清零灯状态（完全由后端两册数据派生，前端不自己判绿）
    const lamp = ref(null);
    const lampMsg = ref(null);
    const lampBusy = ref(false);
    let timer = 0;
    let lampTimer = 0;

    const signedIn = computed(() => Boolean(token.value && me.value));
    const selectedBay = computed(() => {
      for (const station of stations.value) {
        for (const bay of station.bays) {
          if (bay.code === selected.value) return { station, bay };
        }
      }
      return null;
    });
    const visibleTelemetry = computed(() => {
      const bay = selected.value;
      if (!bay) return telemetry.value;
      return telemetry.value.filter((row) => row.bay_code === bay);
    });
    const visibleQuarantine = computed(() => quarantine.value);
    const linkHint = computed(() => {
      const found = selectedBay.value;
      if (!found) return "未选间隔时，启动帧记到链路广播";
      return `当前公共地址 ${found.station.common_addr} · ${found.station.link_phase}`;
    });
    const lampCounts = computed(() => (lamp.value && lamp.value.counts) || {
      quarantine_active: 0, mixed: 0, reject: 0, unknown: 0, telemetry_total: 0,
    });
    const lampText = computed(() => {
      const state = lamp.value && lamp.value.lamp;
      const map = {
        blocked: "熄灭 · 串味阻断，禁止点亮",
        review: "熄灭 · 归属待核",
        ready: "熄灭 · 仅剩正当拒收",
        clear: "点亮 · 已清零",
      };
      return map[state] || "等待检查";
    });
    const lampBusyBtn = computed(() => lampBusy.value || busy.value);

    function tick() {
      const now = new Date();
      const pad = (n) => String(n).padStart(2, "0");
      clock.value = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
    }

    async function api(path, options) {
      const headers = Object.assign({ "Content-Type": "application/json" }, (options && options.headers) || {});
      if (token.value) headers.Authorization = `Bearer ${token.value}`;
      const response = await fetch(path, Object.assign({}, options, { headers }));
      const text = await response.text();
      let payload = {};
      if (text) {
        try { payload = JSON.parse(text); } catch (err) { payload = { detail: text }; }
      }
      if (response.status === 401) {
        logout();
        throw new Error(readDetail(payload));
      }
      if (!response.ok) {
        const err = new Error(readDetail(payload));
        err.payload = payload;
        throw err;
      }
      return payload;
    }

    async function refresh() {
      const [yard, box, tel, rv, board] = await Promise.all([
        api("/api/stream/yard"),
        api("/api/stream/inbox"),
        api("/api/ledger/telemetry"),
        api("/api/ledger/reject-view"),
        api("/api/ledger/link-board"),
      ]);
      stations.value = yard.stations || [];
      inbox.value = box.rows || [];
      telemetry.value = tel.rows || [];
      quarantine.value = rv.rows || [];
      lamp.value = rv.status || null;
      links.value = board.rows || [];
    }

    async function loadLamp(silent) {
      if (!token.value) return;
      try {
        const rv = await api("/api/ledger/reject-view");
        lamp.value = rv.status || null;
        if (Array.isArray(rv.rows)) quarantine.value = rv.rows;
        if (!silent && lamp.value) lampMsg.value = { type: lamp.value.green ? "ok" : "err", text: lamp.value.lamp_label };
      } catch (err) {
        if (!silent) lampMsg.value = { type: "err", text: err.message || "清零检查失败" };
      }
    }

    async function enter() {
      error.value = "";
      busy.value = true;
      try {
        const session = await api("/api/gate/login", {
          method: "POST",
          body: JSON.stringify({ badge: badge.value.trim(), pin: pin.value }),
        });
        token.value = session.token;
        sessionStorage.setItem("pulsegrid.token", session.token);
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "登录失败";
      } finally {
        busy.value = false;
      }
    }

    function logout() {
      token.value = "";
      me.value = null;
      lamp.value = null;
      lampMsg.value = null;
      sessionStorage.removeItem("pulsegrid.token");
    }

    function chooseBay(station, bay) {
      selected.value = selected.value === bay.code ? "" : bay.code;
      if (!note.value.includes("公共地址")) {
        note.value = `公共地址${station.common_addr}`;
      }
    }

    function fillSample() {
      hexBody.value = SAMPLE;
      if (!batchNo.value) batchNo.value = "手输-接地刀";
      const found = selectedBay.value;
      note.value = found ? `公共地址${found.station.common_addr}` : "公共地址11";
    }

    async function preview() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/preview", {
          method: "POST",
          body: JSON.stringify({ hex_body: hexBody.value, note: note.value }),
        });
        frames.value = result.frames || [];
      } catch (err) {
        error.value = err.message || "预览失败";
      } finally {
        busy.value = false;
      }
    }

    async function ingest() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/ingest", {
          method: "POST",
          body: JSON.stringify({
            batch_no: batchNo.value.trim(),
            hex_body: hexBody.value,
            note: note.value,
          }),
        });
        frames.value = result.frames || [];
        await refresh();
      } catch (err) {
        error.value = err.message || "入册失败";
      } finally {
        busy.value = false;
      }
    }

    function showRow(row) {
      frames.value = [{
        index: row.frame_index,
        kind: "I",
        disposition: row.reason_code ? "quarantine" : "ledger",
        summary: row.value_text || row.reason_text,
        reason_code: row.reason_code || "",
        reason_text: row.reason_text || "",
        type_name: row.type_name || "",
        cot_name: row.cot_name || "",
        ioa: row.ioa,
        hex_slice: row.hex_slice || "",
        objects: [],
      }];
    }

    // ---- PG-REJ-15 清零灯动作 ----
    async function checkLamp() {
      lampBusy.value = true;
      lampMsg.value = null;
      try {
        const status = await api("/api/ledger/clear-check", { method: "POST", body: "{}" });
        lamp.value = status;
        lampMsg.value = { type: status.green ? "ok" : "err", text: status.lamp_label };
      } catch (err) {
        lampMsg.value = { type: "err", text: err.message || "清零检查失败" };
      } finally {
        lampBusy.value = false;
      }
    }

    async function clearLane() {
      lampBusy.value = true;
      lampMsg.value = null;
      try {
        const result = await api("/api/ledger/reject/clear", { method: "POST", body: "{}" });
        if (result.status) lamp.value = result.status;
        lampMsg.value = {
          type: "ok",
          text: `安全清廊完成：删除正当拒收 ${result.cleared} 条；串味行此前已被分列，遥测册未被删除或改写`,
        };
        await refresh();
      } catch (err) {
        if (err.payload && err.payload.status) lamp.value = err.payload.status;
        lampMsg.value = { type: "err", text: err.message || "一键清廊被安全闸门拒绝" };
      } finally {
        lampBusy.value = false;
      }
    }

    async function restoreMixed() {
      lampBusy.value = true;
      lampMsg.value = null;
      try {
        const result = await api("/api/ledger/reject/restore", {
          method: "POST",
          body: JSON.stringify({}),
        });
        if (result.status) lamp.value = result.status;
        lampMsg.value = {
          type: "ok",
          text: `分列归位完成：${result.restored_rows} 条串味正式行复核后回到遥测册（${result.telemetry_rows_added} 条遥测），隔离廊对应占位已移除，未标“已清理”`,
        };
        await refresh();
      } catch (err) {
        if (err.payload && err.payload.status) lamp.value = err.payload.status;
        lampMsg.value = { type: "err", text: err.message || "串味分列归位失败" };
      } finally {
        lampBusy.value = false;
      }
    }

    async function resetScene() {
      lampBusy.value = true;
      lampMsg.value = null;
      try {
        const result = await api("/api/ledger/reject/seed-pg15", {
          method: "POST",
          body: JSON.stringify({ reset: true }),
        });
        if (result.view && result.view.status) lamp.value = result.view.status;
        await refresh();
        lampMsg.value = { type: "ok", text: "PG-REJ-15 现场已重置：3 条串味正式遥测行混入隔离廊 + 3 条正当拒收" };
      } catch (err) {
        lampMsg.value = { type: "err", text: err.message || "PG-REJ-15 现场重置失败" };
      } finally {
        lampBusy.value = false;
      }
    }

    onMounted(async () => {
      tick();
      timer = setInterval(tick, 1000);
      lampTimer = setInterval(() => {
        if (signedIn.value && !document.hidden && !lampBusy.value) loadLamp(true);
      }, 2500);
      if (!token.value) return;
      try {
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "";
      }
    });
    onBeforeUnmount(() => {
      clearInterval(timer);
      clearInterval(lampTimer);
    });

    return {
      VIEW_ID, CRITERION_LABEL,
      badge, pin, me, stations, inbox, telemetry, quarantine, links, frames,
      batchNo, hexBody, note, selected, clock, error, busy,
      lamp, lampMsg, lampBusy, lampCounts, lampText, lampBusyBtn,
      signedIn, visibleTelemetry, visibleQuarantine, linkHint, selectedBay,
      enter, logout, chooseBay, fillSample, preview, ingest, showRow,
      checkLamp, clearLane, restoreMixed, resetScene, loadLamp,
    };
  },
  template: `
    <div v-if="!signedIn" class="login-layer">
      <form class="login-card" @submit.prevent="enter">
        <h1>脉冲网远动调度台</h1>
        <p>IEC 60870-5-104 · 工牌进入当班 · 现场视图 {{ VIEW_ID }}</p>
        <label>工牌<input v-model="badge" autocomplete="username"/></label>
        <label>口令<input v-model="pin" type="password" autocomplete="current-password"/></label>
        <button class="primary" :disabled="busy">进入调度台</button>
        <div class="error">{{ error }}</div>
        <p class="muted login-hint">演练工牌 grid01 / grid01</p>
      </form>
    </div>
    <div v-else class="console">
      <header class="status">
        <div class="brand">
          <strong>脉冲网远动调度台</strong>
          <span>{{ me.display }} · {{ me.shift_name }} · {{ me.bay_scope }} · {{ clock }}</span>
        </div>
        <div class="pills">
          <span class="pill pill-view">现场视图 {{ VIEW_ID }}</span>
          <span class="pill">遥测 {{ telemetry.length }}</span>
          <span class="pill">隔离 {{ quarantine.length }}</span>
          <span class="pill">链路 {{ links.length }}</span>
        </div>
        <button @click="logout">交班</button>
      </header>

      <section class="lampbar" :class="'lampbar-' + (lamp ? lamp.lamp : 'none')">
        <div class="lamp-state">
          <span class="lamp-dot" :class="lamp ? ('dot-' + lamp.lamp) : 'dot-off'"></span>
          <div class="lamp-state-text">
            <div class="lamp-title">
              清零指示灯
              <span class="lamp-name" :class="lamp && lamp.green ? 'is-green' : 'is-off'">{{ lampText }}</span>
              <span v-if="lamp && lamp.blocked" class="alarm-chip">串味告警 · 禁亮</span>
            </div>
            <div class="lamp-label">{{ lamp ? lamp.lamp_label : '登录后核对 PG-REJ-15 清零灯与两册基线' }}</div>
          </div>
        </div>
        <div class="lamp-meta">
          <span class="tag tag-mixed">串味正式行 {{ lampCounts.mixed }}</span>
          <span class="tag tag-rej">正当拒收 {{ lampCounts.reject }}</span>
          <span class="tag tag-unk">待核 {{ lampCounts.unknown }}</span>
          <span class="tag tag-tel">遥测册 {{ lampCounts.telemetry_total }}</span>
          <span class="criterion-badge" :title="CRITERION_LABEL">{{ CRITERION_LABEL }}</span>
          <span class="muted check-id" v-if="lamp">{{ lamp.check_id }} · {{ lamp.checked_at }}</span>
        </div>
        <div class="lamp-actions">
          <button :disabled="lampBusyBtn" @click="checkLamp">触发清零检查</button>
          <button class="warn" :disabled="lampBusyBtn || !lamp || lampCounts.mixed === 0" @click="restoreMixed">串味分列归位</button>
          <button class="primary danger-btn" :disabled="lampBusyBtn" @click="clearLane">一键清廊（安全闸门）</button>
          <button class="ghost" :disabled="lampBusyBtn" @click="resetScene">重置 PG-REJ-15 现场</button>
        </div>
        <div class="lamp-msg" :class="lampMsg ? ('msg-' + lampMsg.type) : ''">{{ lampMsg ? lampMsg.text : '每 2.5 秒自动复核；清零灯由两册真实数据派生，无存储绿灯开关。' }}</div>
      </section>

      <aside class="bay">
        <h2>间隔树</h2>
        <div v-for="station in stations" :key="station.code">
          <div class="tree-station">{{ station.name }} · 公共地址 {{ station.common_addr }} · {{ station.link_phase }}</div>
          <div v-for="bay in station.bays" :key="bay.code" class="tree-bay" :class="{active: selected===bay.code}" @click="chooseBay(station, bay)">
            {{ bay.name }} · {{ bay.voltage_kv }}kV
            <div v-for="point in bay.points" :key="point.ioa" class="tree-point">{{ point.ioa }} {{ point.name }}</div>
          </div>
        </div>
      </aside>
      <section class="center">
        <div class="pane">
          <h2>帧入册台 · 字节入流</h2>
          <div class="form">
            <div class="rowline">
              <input class="grow" v-model="batchNo" placeholder="批次号"/>
              <button @click="fillSample">填入接地刀样例</button>
            </div>
            <textarea v-model="hexBody" placeholder="68 开头的 104 十六进制"></textarea>
            <input v-model="note" placeholder="备注，可写公共地址11"/>
            <div class="muted">{{ linkHint }}</div>
            <div class="rowline">
              <button :disabled="busy" @click="preview">预览</button>
              <button class="primary" :disabled="busy" @click="ingest">入册</button>
            </div>
            <div class="error">{{ error }}</div>
            <div class="muted">最近入箱 {{ inbox.length }} 批</div>
            <div v-for="row in inbox" :key="row.id" class="tree-point">{{ row.batch_no }} · {{ row.frame_count }} 帧 · {{ row.note }}</div>
          </div>
        </div>
        <div class="pane">
          <h2>即时译码</h2>
          <div class="decode">
            <div v-if="!frames.length" class="empty">预览或入册后，帧裁决显示在这里。</div>
            <article v-for="frame in frames" :key="frame.index" class="frame">
              <div :class="frame.disposition === 'quarantine' ? 'bad' : (frame.disposition === 'link' ? 'linkish' : 'ok')">
                #{{ frame.index }} {{ frame.kind }} · {{ frame.disposition === 'ledger' ? '入册' : (frame.disposition === 'link' ? '链路' : '隔离') }}
              </div>
              <div>{{ frame.summary }}</div>
              <div class="muted" v-if="frame.type_name">{{ frame.type_name }} · {{ frame.cot_name }} · IOA {{ frame.ioa }}</div>
              <div class="bad" v-if="frame.reason_text">{{ frame.reason_text }}</div>
              <div class="hex" v-if="frame.hex_slice">{{ frame.hex_slice }}</div>
            </article>
          </div>
        </div>
      </section>
      <section class="dock">
        <div class="dock-col">
          <h2>遥测册（正式台账）</h2>
          <table>
            <thead><tr><th>间隔</th><th>点号</th><th>值</th><th>品质</th><th>原因</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleTelemetry" :key="row.id" @click="showRow(row)">
                <td>{{ row.bay_code }}</td>
                <td>{{ row.ioa }}</td>
                <td>{{ row.value_text }}</td>
                <td>{{ row.quality }}</td>
                <td>{{ row.cot_name }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleTelemetry.length" class="empty">这一侧还没有入册值。</div>
        </div>
        <div class="dock-col lane-col">
          <h2>隔离廊 · 混读判定</h2>
          <table>
            <thead><tr><th>批次</th><th>分列判定</th><th>原因</th><th>说明</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleQuarantine" :key="row.id" :class="{'row-mixed': row.mixed}" @click="showRow(row)" :title="row.classify_note || ''">
                <td>{{ row.batch_no }}</td>
                <td>
                  <span v-if="row.mixed" class="tag tag-mixed">串味正式行</span>
                  <span v-else-if="row.lane_kind === 'unknown'" class="tag tag-unk">待核</span>
                  <span v-else class="tag tag-rej">正当拒收</span>
                </td>
                <td class="bad">{{ row.reason_code }}</td>
                <td>{{ row.reason_text }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleQuarantine.length" class="empty">隔离廊是空的，清零灯已点亮。</div>
        </div>
        <div class="dock-col">
          <h2>链路窗</h2>
          <table>
            <thead><tr><th>对端</th><th>相位</th><th>待收</th><th>积压</th></tr></thead>
            <tbody>
              <tr v-for="row in links" :key="row.common_addr">
                <td>{{ row.peer_name }}</td>
                <td>{{ row.phase }}</td>
                <td>{{ row.expected_ns }}</td>
                <td>{{ row.unacked }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  `,
}).mount("#app");
