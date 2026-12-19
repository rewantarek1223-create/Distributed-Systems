package com.cracker.web;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

public class DashBoardServer {

    public static final int DEFAULT_HTTP_PORT = 8090;

    private final int port;
    private final int wsPort;
    private final String runId = UUID.randomUUID().toString();
    private final Supplier<String> statusJsonSupplier;
    private final Runnable onStartRequested;
    private HttpServer server;
    private ExecutorService httpPool;

    public DashBoardServer(int port, int wsPort, Supplier<String> statusJsonSupplier, Runnable onStartRequested) {
        this.port = port;
        this.wsPort = wsPort;
        this.statusJsonSupplier = statusJsonSupplier;
        this.onStartRequested = onStartRequested;
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        httpPool = Executors.newFixedThreadPool(4);
        server.setExecutor(httpPool);

        server.createContext("/", this::handleIndex);
        server.createContext("/mobile", this::handleMobile);
        server.createContext("/api/status", this::handleStatus);
        server.createContext("/api/start", this::handleStart);

        server.start();
    }

    public void stop() {
        if (server != null) {
            server.stop(0);
        }
        if (httpPool != null) {
            httpPool.shutdownNow();
        }
    }

    private void handleIndex(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendText(exchange, 405, "text/plain", "Method Not Allowed");
            return;
        }
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        sendText(exchange, 200, "text/html; charset=UTF-8", DASHBOARD_HTML);
    }

    private void handleMobile(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendText(exchange, 405, "text/plain", "Method Not Allowed");
            return;
        }
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        String html = MOBILE_WORKER_HTML.replace("__WS_PORT__", Integer.toString(wsPort));
        sendText(exchange, 200, "text/html; charset=UTF-8", html);
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendText(exchange, 405, "text/plain", "Method Not Allowed");
            return;
        }
        String json = statusJsonSupplier.get();
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("X-Run-Id", runId);
        sendText(exchange, 200, "application/json; charset=UTF-8", json);
    }

    private void handleStart(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendText(exchange, 405, "text/plain", "Method Not Allowed");
            return;
        }
        onStartRequested.run();
        sendText(exchange, 200, "application/json; charset=UTF-8", "{\"ok\":true}");
    }

    private void sendText(HttpExchange exchange, int code, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static final String DASHBOARD_HTML = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
            <meta charset="UTF-8">
            <meta name="viewport" content="width=device-width, initial-scale=1.0">
            <title>Distributed SHA-256 Cluster Dashboard</title>
            <style>
              :root {
                --bg: #0b1120; --card: #111827; --border: #1f2937;
                --text: #e5e7eb; --muted: #9ca3af;
                --blue: #38bdf8; --green: #22c55e; --red: #ef4444; --amber: #f59e0b; --purple: #a855f7;
              }
              * { box-sizing: border-box; margin: 0; padding: 0; }
              body { font-family: 'Segoe UI', system-ui, sans-serif; background: var(--bg); color: var(--text); padding: 20px; }
              .wrap { max-width: 1220px; margin: 0 auto; }
              header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 18px; }
              h1 { font-size: 1.45rem; font-weight: 700; letter-spacing: .3px; }
              .sub { color: var(--muted); font-size: .84rem; margin-top: 3px; font-family: monospace; word-break: break-all; }
              .controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
              .badge { padding: 6px 12px; border-radius: 999px; font-size: .8rem; font-weight: 700; letter-spacing: .5px; }
              .st-WAITING { background: #1e293b; color: var(--amber); border: 1px solid var(--amber); }
              .st-RUNNING { background: #082f49; color: var(--blue); border: 1px solid var(--blue); }
              .st-FOUND, .st-SUITE_DONE { background: #052e16; color: var(--green); border: 1px solid var(--green); }
              .st-NOT_FOUND { background: #450a0a; color: var(--red); border: 1px solid var(--red); }
              button { background: var(--green); color: #052e16; border: none; padding: 8px 18px; border-radius: 8px; font-weight: 700; cursor: pointer; font-size: .9rem; }
              button:hover { filter: brightness(1.1); }
              button:disabled { background: #374151; color: #9ca3af; cursor: not-allowed; }
              .mobile-link { background: #1e1b4b; color: #c4b5fd; border: 1px solid #6d28d9; padding: 7px 12px; border-radius: 8px; font-size: .82rem; text-decoration: none; font-weight: 600; }
              .banner { display: none; background: linear-gradient(90deg, #052e16, #064e3b); border: 1px solid var(--green); border-radius: 12px; padding: 14px 18px; margin-bottom: 16px; }
              .banner h2 { color: var(--green); font-size: 1.15rem; }
              .banner .pw { font-family: monospace; font-size: 1.45rem; color: #fff; background: #022c22; padding: 2px 10px; border-radius: 6px; margin: 0 6px; }
              .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(185px, 1fr)); gap: 12px; margin-bottom: 16px; }
              .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }
              .label { font-size: .74rem; color: var(--muted); text-transform: uppercase; letter-spacing: .6px; }
              .val { font-size: 1.4rem; font-weight: 700; margin-top: 6px; font-variant-numeric: tabular-nums; }
              .val.blue { color: var(--blue); } .val.green { color: var(--green); } .val.amber { color: var(--amber); }
              .progress-card { margin-bottom: 16px; }
              .bar-top { display: flex; justify-content: space-between; font-size: .85rem; margin-bottom: 8px; gap: 10px; flex-wrap: wrap; }
              .bar-bg { width: 100%; height: 14px; background: #1f2937; border-radius: 999px; overflow: hidden; }
              .bar-fill { height: 100%; width: 0%; background: linear-gradient(90deg, #0284c7, #38bdf8, #22c55e); transition: width .25s ease; }
              .two-col { display: grid; grid-template-columns: 1.15fr 1.25fr; gap: 16px; margin-bottom: 16px; }
              @media (max-width: 860px) { .two-col { grid-template-columns: 1fr; } }
              .section-title { font-size: .95rem; font-weight: 600; margin-bottom: 10px; color: #f3f4f6; display: flex; justify-content: space-between; align-items: center; }
              table { width: 100%; border-collapse: collapse; font-size: .85rem; }
              th, td { text-align: left; padding: 8px 8px; border-bottom: 1px solid var(--border); }
              th { color: var(--muted); font-size: .74rem; text-transform: uppercase; }
              td.num { font-variant-numeric: tabular-nums; font-family: monospace; }
              .pill { padding: 3px 8px; border-radius: 6px; font-size: .73rem; font-weight: 700; display: inline-block; }
              .online, .pass { background: rgba(34,197,94,.15); color: var(--green); }
              .dead, .fail { background: rgba(239,68,68,.15); color: var(--red); }
              .running-p { background: rgba(56,189,248,.15); color: var(--blue); }
              .pending-p { background: rgba(156,163,175,.15); color: var(--muted); }
              .tag-mobile { background: rgba(168,85,247,.2); color: #d8b4fe; padding: 2px 6px; border-radius: 5px; font-size: .7rem; font-weight: 700; margin-left: 5px; }
              .tag-desktop { background: rgba(56,189,248,.15); color: #7dd3fc; padding: 2px 6px; border-radius: 5px; font-size: .7rem; font-weight: 700; margin-left: 5px; }
              .chart-box { width: 100%; height: 220px; background: #0f172a; border-radius: 8px; padding: 6px; }
              .log-box { height: 220px; overflow-y: auto; background: #0f172a; border-radius: 8px; padding: 10px; font-family: monospace; font-size: .79rem; line-height: 1.5; }
              .log-line { color: #cbd5e1; border-bottom: 1px solid #1e293b; padding: 2px 0; }
              .log-err { color: #fca5a5; }
              .log-ok { color: #86efac; font-weight: 700; }
              .log-warn { color: #fcd34d; }
            </style>
            </head>
            <body>
            <div class="wrap">
              <header>
                <div>
                  <h1>Distributed SHA-256 Cluster Monitor</h1>
                  <div class="sub" id="targetInfo">Connecting to Master...</div>
                </div>
                <div class="controls">
                  <a class="mobile-link" href="/mobile" target="_blank">Open Mobile Worker (/mobile)</a>
                  <span id="stateBadge" class="badge st-WAITING">WAITING</span>
                  <button id="startBtn" onclick="startCluster()">Start Test Suite</button>
                </div>
              </header>

              <div class="banner" id="foundBanner">
                <h2 id="bannerTitle"></h2>
              </div>

              <div class="grid">
                <div class="card"><div class="label">Current Test Speed</div><div class="val blue" id="speed">0 H/s</div></div>
                <div class="card"><div class="label">Current Test Hashes</div><div class="val" id="hashes">0</div></div>
                <div class="card"><div class="label">Current Test Time</div><div class="val" id="elapsed">0.00s</div></div>
                <div class="card"><div class="label">Active Workers</div><div class="val green" id="workersCount">0 / 0</div></div>
                <div class="card"><div class="label">Re-queued Tasks</div><div class="val amber" id="requeued">0</div></div>
                <div class="card"><div class="label">In-Flight / Retry</div><div class="val" id="inflight">0 / 0</div></div>
              </div>

              <div class="card progress-card">
                <div class="bar-top">
                  <span id="currentTestLabel">Keyspace Progress</span>
                  <span id="progressText">0.00%</span>
                </div>
                <div class="bar-bg"><div class="bar-fill" id="progressBar"></div></div>
              </div>

              <div class="card" style="margin-bottom:16px;">
                <div class="section-title">
                  <span>Standard Test Suite Progress (Week 1–4 Vectors)</span>
                  <span style="color:var(--muted);font-size:.8rem" id="suiteCounter">0 / 0 passed</span>
                </div>
                <div style="overflow-x:auto;">
                  <table>
                    <thead>
                      <tr>
                        <th>#</th><th>Test Case</th><th>Length</th><th>Status</th>
                        <th>Expected</th><th>Actual</th><th>Winner</th><th>Time</th><th>Cluster Speed</th>
                      </tr>
                    </thead>
                    <tbody id="suiteBody"></tbody>
                  </table>
                </div>
              </div>

              <div class="card" style="margin-bottom:16px;">
                <div class="section-title">
                  <span>Workers Status (Desktop TCP + Mobile WebSocket)</span>
                  <span style="color:var(--muted);font-size:.8rem" id="totalThreads">0 online threads</span>
                </div>
                <div style="overflow-x:auto;">
                  <table>
                    <thead>
                      <tr>
                        <th>Worker</th><th>Status</th><th>Threads</th><th>Current Task</th>
                        <th>Heartbeat</th><th>Done</th><th>Lost</th><th>Total Hashes</th>
                      </tr>
                    </thead>
                    <tbody id="workersBody">
                      <tr><td colspan="8" style="color:var(--muted);text-align:center;">Waiting for workers to connect...</td></tr>
                    </tbody>
                  </table>
                </div>
              </div>

              <div class="two-col">
                <div class="card">
                  <div class="section-title"><span>Live Cluster Events</span></div>
                  <div class="log-box" id="logBox"></div>
                </div>
                <div class="card">
                  <div class="section-title">
                    <span id="chartTitle">Cluster Speed History</span>
                    <span style="color:var(--blue);font-size:.8rem" id="peakSpeed">Peak: 0 H/s</span>
                  </div>
                  <div class="chart-box">
                    <svg id="speedChart" width="100%" height="100%" viewBox="0 0 480 205"></svg>
                  </div>
                </div>
              </div>
            </div>

            <script>
              const speedHistory = [];
              let currentRunId = null;
              let lastTestIndex = -1;
              let peakSpeed = 0;
              let finalPointRecorded = false;

              function fmt(n) { return Math.round(n).toLocaleString(); }
              function fmtShort(n) {
                if (n >= 1e9) return (n / 1e9).toFixed(1) + 'G';
                if (n >= 1e6) return (n / 1e6).toFixed(1) + 'M';
                if (n >= 1e3) return (n / 1e3).toFixed(0) + 'K';
                return Math.round(n).toString();
              }
              function esc(s) {
                return String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
              }

              function resetChart() {
                speedHistory.length = 0;
                peakSpeed = 0;
                finalPointRecorded = false;
                document.getElementById('peakSpeed').textContent = 'Peak: 0 H/s';
                renderChart();
              }

              async function startCluster() {
                document.getElementById('startBtn').disabled = true;
                try { await fetch('/api/start', { method: 'POST' }); } catch (e) {}
              }

              function recordPoint(t, speed) {
                if (!Number.isFinite(t) || !Number.isFinite(speed) || t < 0 || speed < 0) return;
                if (speedHistory.length === 0 && t > 0) speedHistory.push({ t: 0, speed: 0 });
                if (speedHistory.length > 0 && t <= speedHistory[speedHistory.length - 1].t) return;

                if (speed > peakSpeed) peakSpeed = speed;
                speedHistory.push({ t, speed });
                if (speedHistory.length > 600) {
                  const down = [];
                  for (let i = 0; i < speedHistory.length; i += 2) down.push(speedHistory[i]);
                  const last = speedHistory[speedHistory.length - 1];
                  if (down[down.length - 1] !== last) down.push(last);
                  speedHistory.length = 0;
                  speedHistory.push(...down);
                }
                document.getElementById('peakSpeed').textContent = 'Peak: ' + fmt(peakSpeed) + ' H/s';
                renderChart();
              }

              function renderChart() {
                const svg = document.getElementById('speedChart');
                const W = 480, H = 205;
                const padL = 56, padR = 16, padT = 18, padB = 36;
                const plotW = W - padL - padR;
                const plotH = H - padT - padB;

                const yMax = peakSpeed > 0 ? peakSpeed * 1.1 : 1000000;
                const tMin = 0;
                const tMax = speedHistory.length > 0 ? Math.max(speedHistory[speedHistory.length - 1].t, 0.5) : 5;

                let html = '<defs>' +
                  '<linearGradient id="areaGrad" x1="0" y1="0" x2="0" y2="1">' +
                    '<stop offset="0%" stop-color="#38bdf8" stop-opacity="0.30"/>' +
                    '<stop offset="100%" stop-color="#38bdf8" stop-opacity="0.02"/>' +
                  '</linearGradient>' +
                  '<clipPath id="plotClip"><rect x="' + padL + '" y="' + padT + '" width="' + plotW + '" height="' + plotH + '"/></clipPath>' +
                  '</defs>';

                html += '<text x="' + (padL - 8) + '" y="' + (padT - 6) + '" text-anchor="end" fill="#64748b" font-size="10" font-family="monospace">H/s</text>';

                const yTicks = 4;
                for (let i = 0; i <= yTicks; i++) {
                  const ratio = i / yTicks;
                  const y = padT + plotH - ratio * plotH;
                  const val = ratio * yMax;
                  const stroke = (i === 0) ? '#475569' : '#1e293b';
                  const dash = (i === 0) ? '' : ' stroke-dasharray="3,3"';
                  html += '<line x1="' + padL + '" y1="' + y.toFixed(1) + '" x2="' + (padL + plotW) + '" y2="' + y.toFixed(1) + '" stroke="' + stroke + '" stroke-width="1"' + dash + '/>';
                  html += '<text x="' + (padL - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end" fill="#94a3b8" font-size="10" font-family="monospace">' + fmtShort(val) + '</text>';
                }

                html += '<line x1="' + padL + '" y1="' + padT + '" x2="' + padL + '" y2="' + (padT + plotH) + '" stroke="#475569" stroke-width="1"/>';

                const xTicks = 4;
                for (let i = 0; i <= xTicks; i++) {
                  const ratio = i / xTicks;
                  const x = padL + ratio * plotW;
                  const tVal = tMin + ratio * (tMax - tMin);
                  html += '<line x1="' + x.toFixed(1) + '" y1="' + (padT + plotH) + '" x2="' + x.toFixed(1) + '" y2="' + (padT + plotH + 4) + '" stroke="#475569" stroke-width="1"/>';
                  html += '<text x="' + x.toFixed(1) + '" y="' + (padT + plotH + 16) + '" text-anchor="middle" fill="#94a3b8" font-size="10" font-family="monospace">' + tVal.toFixed(1) + 's</text>';
                }

                html += '<text x="' + (padL + plotW / 2).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle" fill="#64748b" font-size="10" font-family="sans-serif">Elapsed Time (seconds)</text>';

                if (speedHistory.length >= 2) {
                  const mapped = speedHistory.map(p => ({
                    x: padL + ((p.t - tMin) / (tMax - tMin)) * plotW,
                    y: padT + plotH - (p.speed / yMax) * plotH
                  }));
                  const coords = mapped.map(m => m.x.toFixed(1) + ',' + m.y.toFixed(1));
                  const firstX = mapped[0].x.toFixed(1);
                  const lastX = mapped[mapped.length - 1].x.toFixed(1);
                  const baseY = (padT + plotH).toFixed(1);
                  const areaPts = firstX + ',' + baseY + ' ' + coords.join(' ') + ' ' + lastX + ',' + baseY;

                  html += '<g clip-path="url(#plotClip)">' +
                    '<polygon points="' + areaPts + '" fill="url(#areaGrad)"/>' +
                    '<polyline fill="none" stroke="#38bdf8" stroke-width="2.2" stroke-linejoin="round" points="' + coords.join(' ') + '"/>' +
                    '</g>';
                }
                svg.innerHTML = html;
              }

              async function poll() {
                try {
                  const res = await fetch('/api/status', { cache: 'no-store' });
                  const runId = res.headers.get('X-Run-Id');
                  const d = await res.json();

                  if (runId && runId !== currentRunId) {
                    currentRunId = runId;
                    lastTestIndex = -1;
                    resetChart();
                    document.getElementById('foundBanner').style.display = 'none';
                  }

                  if (d.testIndex !== lastTestIndex) {
                    lastTestIndex = d.testIndex;
                    resetChart();
                  }

                  const suiteDone = (d.state === 'SUITE_DONE');

                  document.getElementById('targetInfo').textContent =
                    '[' + (d.testIndex + 1) + '/' + d.totalTests + ' ' + d.testName + '] Target: ' + d.targetHash
                    + ' | L=' + d.passwordLength + ' | Space=' + fmt(d.totalSpace);

                  document.getElementById('currentTestLabel').textContent =
                    'Keyspace Progress — ' + d.testName + ' (L=' + d.passwordLength + ')';
                  document.getElementById('chartTitle').textContent =
                    'Speed History — ' + d.testName;

                  const badge = document.getElementById('stateBadge');
                  badge.textContent = d.state;
                  badge.className = 'badge st-' + d.state;

                  document.getElementById('startBtn').disabled = (d.state !== 'WAITING');

                  const banner = document.getElementById('foundBanner');
                  const bannerTitle = document.getElementById('bannerTitle');
                  if (suiteDone) {
                    const passed = d.suite.filter(t => t.status === 'PASS').length;
                    banner.style.display = 'block';
                    bannerTitle.innerHTML = 'ALL TESTS COMPLETED: <span class="pw">' + passed + ' / ' + d.suite.length + ' PASSED</span>';
                  } else if (d.state === 'FOUND') {
                    banner.style.display = 'block';
                    bannerTitle.innerHTML = esc(d.testName) + ' CRACKED: <span class="pw">' + esc(d.foundPassword) + '</span> — Winner: ' + esc(d.winnerWorker);
                  } else {
                    banner.style.display = 'none';
                  }

                  document.getElementById('speed').textContent = fmt(d.clusterSpeed) + ' H/s';
                  document.getElementById('hashes').textContent = fmt(d.totalHashes);
                  document.getElementById('elapsed').textContent = d.elapsedSeconds.toFixed(2) + 's';
                  document.getElementById('requeued').textContent = d.requeuedTasks;
                  document.getElementById('inflight').textContent = d.inFlightTasks + ' / ' + d.retryQueueSize;

                  const online = d.workers.filter(w => w.alive);
                  const threads = online.reduce((sum, w) => sum + w.cores, 0);
                  document.getElementById('workersCount').textContent = online.length + ' / ' + d.workers.length;
                  document.getElementById('totalThreads').textContent = threads + ' online threads';

                  const pct = Math.min(100, d.progressPercent);
                  document.getElementById('progressBar').style.width = pct.toFixed(2) + '%';
                  document.getElementById('progressText').textContent = pct.toFixed(2) + '% (' + fmt(d.totalHashes) + ' / ' + fmt(d.totalSpace) + ')';

                  if (d.state === 'RUNNING') {
                    recordPoint(d.elapsedSeconds, d.clusterSpeed);
                  } else if ((d.state === 'FOUND' || d.state === 'NOT_FOUND' || suiteDone) && !finalPointRecorded && d.elapsedSeconds > 0) {
                    finalPointRecorded = true;
                    recordPoint(d.elapsedSeconds, d.clusterSpeed);
                  }

                  // جدول الـ Test Suite
                  const passedCnt = d.suite.filter(t => t.status === 'PASS').length;
                  document.getElementById('suiteCounter').textContent = passedCnt + ' / ' + d.suite.length + ' passed';
                  document.getElementById('suiteBody').innerHTML = d.suite.map((t, i) => {
                    let stCls = 'pending-p';
                    if (t.status === 'PASS') stCls = 'pass';
                    else if (t.status === 'FAIL') stCls = 'fail';
                    else if (t.status === 'RUNNING') stCls = 'running-p';
                    return '<tr>' +
                      '<td class="num">' + (i + 1) + '</td>' +
                      '<td><strong>' + esc(t.name) + '</strong></td>' +
                      '<td class="num">L=' + t.length + '</td>' +
                      '<td><span class="pill ' + stCls + '">' + esc(t.status) + '</span></td>' +
                      '<td class="num">' + esc(t.expected) + '</td>' +
                      '<td class="num">' + esc(t.actual || '-') + '</td>' +
                      '<td>' + esc(t.winner || '-') + '</td>' +
                      '<td class="num">' + (t.timeSeconds > 0 ? t.timeSeconds.toFixed(3) + 's' : '-') + '</td>' +
                      '<td class="num">' + (t.speed > 0 ? fmt(t.speed) + ' H/s' : '-') + '</td>' +
                      '</tr>';
                  }).join('');

                  // جدول الـ Workers
                  const tbody = document.getElementById('workersBody');
                  if (d.workers.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="8" style="color:var(--muted);text-align:center;">Waiting for workers to connect...</td></tr>';
                  } else {
                    tbody.innerHTML = d.workers.map(w => {
                      let hbDisplay = '-';
                      if (w.alive) {
                        hbDisplay = suiteDone ? 'Done' : (w.lastHeartbeatMsAgo / 1000).toFixed(1) + 's ago';
                      }
                      const typeTag = w.mobile
                        ? '<span class="tag-mobile">MOBILE WS</span>'
                        : '<span class="tag-desktop">DESKTOP TCP</span>';
                      const recTag = w.reconnects > 0
                        ? ' <span style="color:var(--amber);font-size:.72rem">(reconn x' + w.reconnects + ')</span>'
                        : '';
                      return '<tr>' +
                        '<td><strong>' + esc(w.name) + '</strong>' + typeTag + recTag + '<br><span style="color:var(--muted);font-size:.75rem">' + esc(w.ip) + '</span></td>' +
                        '<td><span class="pill ' + (w.alive ? 'online' : 'dead') + '">' + (w.alive ? 'ONLINE' : 'DEAD') + '</span></td>' +
                        '<td class="num">' + w.cores + '</td>' +
                        '<td class="num">' + esc(w.currentTask) + '</td>' +
                        '<td class="num">' + hbDisplay + '</td>' +
                        '<td class="num">' + w.chunksDone + '</td>' +
                        '<td class="num" style="color:' + (w.tasksFailed > 0 ? 'var(--red)' : 'inherit') + '">' + w.tasksFailed + '</td>' +
                        '<td class="num">' + fmt(w.hashes) + '</td>' +
                        '</tr>';
                    }).join('');
                  }

                  const logBox = document.getElementById('logBox');
                  logBox.innerHTML = d.events.map(ev => {
                    let cls = 'log-line';
                    if (ev.includes('DEAD') || ev.includes('EXPIRED') || ev.includes('Connection lost') || ev.includes('[FAIL]')) cls += ' log-err';
                    else if (ev.includes('FOUND') || ev.includes('[PASS]')) cls += ' log-ok';
                    else if (ev.includes('reconnected') || ev.includes('MOBILE')) cls += ' log-warn';
                    return '<div class="' + cls + '">' + esc(ev) + '</div>';
                  }).join('');
                } catch (e) {}
              }

              renderChart();
              poll();
              setInterval(poll, 300);
            </script>
            </body>
            </html>
            """;

    private static final String MOBILE_WORKER_HTML = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
            <meta charset="UTF-8">
            <meta name="viewport" content="width=device-width, initial-scale=1.0">
            <title>Mobile SHA-256 Worker</title>
            <style>
              * { box-sizing: border-box; margin: 0; padding: 0; }
              body { font-family: 'Segoe UI', system-ui, sans-serif; background: #0b1120; color: #e5e7eb; padding: 18px; }
              .box { max-width: 480px; margin: 0 auto; }
              h1 { font-size: 1.35rem; margin-bottom: 6px; color: #c4b5fd; }
              .sub { font-size: .82rem; color: #9ca3af; margin-bottom: 16px; }
              .card { background: #111827; border: 1px solid #1f2937; border-radius: 12px; padding: 14px; margin-bottom: 14px; }
              label { display: block; font-size: .78rem; color: #9ca3af; margin-bottom: 5px; margin-top: 8px; }
              input { width: 100%; background: #0f172a; border: 1px solid #334155; color: #fff; padding: 9px 10px; border-radius: 8px; font-size: .95rem; }
              .row { display: flex; gap: 10px; margin-top: 14px; }
              button { flex: 1; padding: 11px; border: none; border-radius: 8px; font-weight: 700; font-size: .95rem; cursor: pointer; }
              .btn-join { background: #22c55e; color: #052e16; }
              .btn-stop { background: #ef4444; color: #fff; }
              button:disabled { background: #374151; color: #9ca3af; }
              .stats { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
              .stat { background: #0f172a; padding: 10px; border-radius: 8px; }
              .stat .k { font-size: .72rem; color: #9ca3af; text-transform: uppercase; }
              .stat .v { font-size: 1.15rem; font-weight: 700; color: #38bdf8; margin-top: 4px; font-family: monospace; }
              .log { height: 210px; overflow-y: auto; background: #0f172a; border-radius: 8px; padding: 10px; font-family: monospace; font-size: .78rem; line-height: 1.45; }
              .ok { color: #86efac; } .err { color: #fca5a5; }
            </style>
            </head>
            <body>
            <div class="box">
              <h1>Mobile SHA-256 Worker</h1>
              <div class="sub">Heterogeneous WebSocket Node (Multi-Thread Web Workers)</div>

              <div class="card">
                <label>Device Name</label>
                <input id="nameInput" value="Mobile_Phone" />
                <label>Web Worker Threads</label>
                <input id="threadsInput" type="number" min="1" max="16" value="4" />
                <div class="row">
                  <button id="joinBtn" class="btn-join" onclick="connectWorker()">Join Cluster</button>
                  <button id="stopBtn" class="btn-stop" onclick="disconnectWorker()" disabled>Disconnect</button>
                </div>
              </div>

              <div class="card stats">
                <div class="stat"><div class="k">Status</div><div class="v" id="st">IDLE</div></div>
                <div class="stat"><div class="k">Speed</div><div class="v" id="spd">0 H/s</div></div>
                <div class="stat"><div class="k">Chunks Done</div><div class="v" id="chk">0</div></div>
                <div class="stat"><div class="k">Total Hashes</div><div class="v" id="hsh">0</div></div>
              </div>

              <div class="card">
                <div class="log" id="log"></div>
              </div>
            </div>

            <script>
              const WS_PORT = __WS_PORT__;
              const defaultThreads = Math.min(Math.max(navigator.hardwareConcurrency || 4, 1), 8);
              document.getElementById('threadsInput').value = defaultThreads;
              const isAndroid = /Android/i.test(navigator.userAgent);
              const isIOS = /iPhone|iPad/i.test(navigator.userAgent);
              document.getElementById('nameInput').value = isAndroid ? 'Android_Phone' : (isIOS ? 'iPhone_Worker' : 'Browser_Worker');

              let ws = null;
              let hbTimer = null;
              let activeWorkers = [];
              let activeTaskId = null;
              let chunksDone = 0;
              let totalHashes = 0;
              let currentRunId = null;
              let manualStop = false;

              function log(msg, cls) {
                const box = document.getElementById('log');
                const div = document.createElement('div');
                if (cls) div.className = cls;
                div.textContent = '[' + new Date().toLocaleTimeString() + '] ' + msg;
                box.prepend(div);
              }

              // كود الـ Web Worker: SHA-256 صافي + Odometer (يشتغل على HTTP بدون قيود HTTPS)
              const WORKER_SRC = `
                const K = new Int32Array([
                  0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
                  0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
                  0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
                  0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
                  0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
                  0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
                  0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
                  0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
                ]);
                const W = new Int32Array(64);

                self.onmessage = function(e) {
                  const { start, count, t0,t1,t2,t3,t4,t5,t6,t7, charsetCodes, length } = e.data;
                  const base = charsetCodes.length;
                  const digits = new Int32Array(length);
                  const cand = new Uint8Array(length);

                  let rem = start;
                  for (let pos = length - 1; pos >= 0; pos--) {
                    const d = rem % base;
                    digits[pos] = d;
                    cand[pos] = charsetCodes[d];
                    rem = Math.floor(rem / base);
                  }

                  const padWordIdx = length >> 2;
                  const padShift = 24 - ((length & 3) << 3);
                  const bitLen = length << 3;

                  for (let i = 0; i < count; i++) {
                    for (let j = 0; j < 15; j++) W[j] = 0;
                    for (let j = 0; j < length; j++) {
                      W[j >> 2] |= cand[j] << (24 - ((j & 3) << 3));
                    }
                    W[padWordIdx] |= 0x80 << padShift;
                    W[15] = bitLen;

                    for (let j = 16; j < 64; j++) {
                      const w15 = W[j - 15];
                      const w2 = W[j - 2];
                      const s0 = ((w15 >>> 7) | (w15 << 25)) ^ ((w15 >>> 18) | (w15 << 14)) ^ (w15 >>> 3);
                      const s1 = ((w2 >>> 17) | (w2 << 15)) ^ ((w2 >>> 19) | (w2 << 13)) ^ (w2 >>> 10);
                      W[j] = (W[j - 16] + s0 + W[j - 7] + s1) | 0;
                    }

                    let a=0x6a09e667|0, b=0xbb67ae85|0, c=0x3c6ef372|0, d=0xa54ff53a|0;
                    let e0=0x510e527f|0, f=0x9b05688c|0, g=0x1f83d9ab|0, h=0x5be0cd19|0;

                    for (let j = 0; j < 64; j++) {
                      const S1 = ((e0 >>> 6) | (e0 << 26)) ^ ((e0 >>> 11) | (e0 << 21)) ^ ((e0 >>> 25) | (e0 << 7));
                      const ch = (e0 & f) ^ (~e0 & g);
                      const temp1 = (h + S1 + ch + K[j] + W[j]) | 0;
                      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
                      const maj = (a & b) ^ (a & c) ^ (b & c);
                      const temp2 = (S0 + maj) | 0;

                      h = g; g = f; f = e0; e0 = (d + temp1) | 0;
                      d = c; c = b; b = a; a = (temp1 + temp2) | 0;
                    }

                    if (((0x6a09e667 + a) | 0) === t0 &&
                        ((0xbb67ae85 + b) | 0) === t1 &&
                        ((0x3c6ef372 + c) | 0) === t2 &&
                        ((0xa54ff53a + d) | 0) === t3 &&
                        ((0x510e527f + e0) | 0) === t4 &&
                        ((0x9b05688c + f) | 0) === t5 &&
                        ((0x1f83d9ab + g) | 0) === t6 &&
                        ((0x5be0cd19 + h) | 0) === t7) {
                      let pw = '';
                      for (let j = 0; j < length; j++) pw += String.fromCharCode(cand[j]);
                      self.postMessage({ found: true, password: pw, checked: i + 1 });
                      return;
                    }

                    if (i + 1 < count) {
                      for (let pos = length - 1; pos >= 0; pos--) {
                        const next = digits[pos] + 1;
                        if (next < base) {
                          digits[pos] = next;
                          cand[pos] = charsetCodes[next];
                          break;
                        } else {
                          digits[pos] = 0;
                          cand[pos] = charsetCodes[0];
                        }
                      }
                    }
                  }
                  self.postMessage({ found: false, checked: count });
                };
              `;

              const workerBlobUrl = URL.createObjectURL(new Blob([WORKER_SRC], { type: 'application/javascript' }));

              function stopActiveWorkers() {
                for (const w of activeWorkers) w.terminate();
                activeWorkers = [];
                activeTaskId = null;
              }

              function runTask(taskId, startIndex, endIndex, targetHex, charset, length, numThreads) {
                stopActiveWorkers();
                activeTaskId = taskId;
                const total = endIndex - startIndex;
                const tWords = [];
                for (let i = 0; i < 8; i++) tWords.push(parseInt(targetHex.slice(i * 8, i * 8 + 8), 16) | 0);
                const charsetCodes = new Uint8Array(charset.length);
                for (let i = 0; i < charset.length; i++) charsetCodes[i] = charset.charCodeAt(i);

                const slices = Math.min(numThreads, total);
                const baseSize = Math.floor(total / slices);
                const rem = total % slices;
                let cursor = startIndex;
                let finished = 0;
                let taskChecked = 0;
                const t0 = performance.now();

                document.getElementById('st').textContent = 'TASK #' + taskId;

                for (let s = 0; s < slices; s++) {
                  const count = baseSize + (s < rem ? 1 : 0);
                  const sliceStart = cursor;
                  cursor += count;

                  const w = new Worker(workerBlobUrl);
                  activeWorkers.push(w);

                  w.onmessage = (ev) => {
                    if (activeTaskId !== taskId) return;
                    taskChecked += ev.data.checked;

                    if (ev.data.found) {
                      const sec = Math.max((performance.now() - t0) / 1000, 0.001);
                      const spd = Math.round(taskChecked / sec);
                      stopActiveWorkers();
                      chunksDone++;
                      totalHashes += taskChecked;
                      document.getElementById('chk').textContent = chunksDone;
                      document.getElementById('hsh').textContent = totalHashes.toLocaleString();
                      document.getElementById('spd').textContent = spd.toLocaleString() + ' H/s';
                      log('FOUND task #' + taskId + ' -> "' + ev.data.password + '" (' + spd.toLocaleString() + ' H/s)', 'ok');
                      if (ws && ws.readyState === 1) {
                        ws.send('FOUND ' + taskId + ' ' + ev.data.password + ' ' + taskChecked);
                      }
                      return;
                    }

                    finished++;
                    if (finished === slices) {
                      const sec = Math.max((performance.now() - t0) / 1000, 0.001);
                      const spd = Math.round(taskChecked / sec);
                      stopActiveWorkers();
                      chunksDone++;
                      totalHashes += taskChecked;
                      document.getElementById('chk').textContent = chunksDone;
                      document.getElementById('hsh').textContent = totalHashes.toLocaleString();
                      document.getElementById('spd').textContent = spd.toLocaleString() + ' H/s';
                      log('Done task #' + taskId + ' (' + taskChecked.toLocaleString() + ' hashes | ' + spd.toLocaleString() + ' H/s)');
                      if (ws && ws.readyState === 1) {
                        ws.send('DONE ' + taskId + ' ' + taskChecked);
                      }
                    }
                  };

                  w.postMessage({
                    start: sliceStart, count,
                    t0: tWords[0], t1: tWords[1], t2: tWords[2], t3: tWords[3],
                    t4: tWords[4], t5: tWords[5], t6: tWords[6], t7: tWords[7],
                    charsetCodes, length
                  });
                }
              }

              async function connectWorker(resetStats = false) {
                manualStop = false;
                document.getElementById('joinBtn').disabled = true;
                document.getElementById('stopBtn').disabled = false;
            
            try {
              const res = await fetch('/api/status', { cache: 'no-store' });
              const runId = res.headers.get('X-Run-Id');
              if (runId && currentRunId && runId !== currentRunId) {
                chunksDone = 0;
                totalHashes = 0;
                document.getElementById('chk').textContent = '0';
                document.getElementById('hsh').textContent = '0';
                document.getElementById('spd').textContent = '0 H/s';
                document.getElementById('log').innerHTML = '';
              }
              if (runId) currentRunId = runId;
            } catch (e) {}
            
                const name = (document.getElementById('nameInput').value || 'Mobile_Phone').trim().replace(/\\s+/g, '_');
                const threads = Math.min(defaultThreads, Math.max(1, parseInt(document.getElementById('threadsInput').value, 10) || defaultThreads));
                document.getElementById('threadsInput').value = threads;
                const wsUrl = 'ws://' + window.location.hostname + ':' + WS_PORT;
                document.getElementById('joinBtn').disabled = true;
                document.getElementById('stopBtn').disabled = false;
                document.getElementById('st').textContent = 'CONNECTING';
                log('Connecting to ' + wsUrl + '...');

                ws = new WebSocket(wsUrl);

                ws.onopen = () => {
                  document.getElementById('st').textContent = 'ONLINE';
                  log('Connected! Registering ' + name + ' (' + threads + ' threads)', 'ok');
                  ws.send('REGISTER ' + name + ' ' + threads);

                  clearInterval(hbTimer);
                  hbTimer = setInterval(() => {
                    if (ws && ws.readyState === 1) ws.send('HEARTBEAT');
                  }, 2000);
                };

                ws.onmessage = (ev) => {
                  const parts = ev.data.trim().split(/\\s+/);
                  const cmd = parts[0];
                  if (cmd === 'HEARTBEAT') return;
                  if (cmd === 'TASK') {
                    runTask(
                      Number(parts[1]), Number(parts[2]), Number(parts[3]),
                      parts[4], parts[5], Number(parts[6]), threads
                    );
                  } else if (cmd === 'ABORT') {
                    stopActiveWorkers();
                    document.getElementById('st').textContent = 'WAITING';
                    log('ABORT received — ready for next test case');
                  } else if (cmd === 'NO_WORK') {
                    stopActiveWorkers();
                    manualStop = true;
                    document.getElementById('st').textContent = 'DONE';
                    log('All tests completed (NO_WORK).', 'ok');
                    ws.close();
                  }
                };

                ws.onclose = () => {
                  clearInterval(hbTimer);
                  stopActiveWorkers();
                  if (!manualStop) {
                    document.getElementById('st').textContent = 'RECONNECTING';
                    log('Disconnected. Retrying in 2s...', 'err');
                    setTimeout(() => { if (!manualStop) connectWorker(); }, 2000);
                  } else {
                    document.getElementById('joinBtn').disabled = false;
                    document.getElementById('stopBtn').disabled = true;
                  }
                };

                ws.onerror = () => {
                  log('WebSocket error (check Master firewall port ' + WS_PORT + ')', 'err');
                };
              }

              function disconnectWorker() {
                manualStop = true;
                clearInterval(hbTimer);
                stopActiveWorkers();
                if (ws) ws.close();
                document.getElementById('st').textContent = 'STOPPED';
                document.getElementById('joinBtn').disabled = false;
                document.getElementById('stopBtn').disabled = true;
                log('Disconnected manually.');
              }
            </script>
            </body>
            </html>
            """;
}
