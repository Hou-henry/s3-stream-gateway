#!/usr/bin/env node
/**
 * Automated High-Availability Chaos & Failover Test Suite for S3 Stream Gateway v3.0
 *
 * Tests all 3 layers live through Keepalived + Nginx Active/Standby VIP (10.19.1.99:8088):
 *   1. Active-Active Gateway baseline + round-robin distribution
 *   2. Gateway node crash mid-playback (zero-error transparent failover via Nginx)
 *   3. Master Nginx outage -> Keepalived VIP auto-failover to Backup + auto-failback
 *   4. Worker graceful drain (SIGTERM mid-transcode -> completes cleanly without failure)
 *   5. Worker sudden SIGKILL crash -> PG lease expiration -> peer Worker auto-takeover
 *   6. Full cleanup & non-regression verification (.93:7000 & .93:8080 untouched)
 */
import fs from "node:fs";
import { execSync } from "node:child_process";

const VIP = process.env.HA_VIP_URL || "http://10.19.1.99:8088";
const JUMP = process.env.HA_SSH_JUMP || "dapp@10.19.1.91";
const BUCKET = process.env.HA_TEST_BUCKET || "stream-media-source";
const KEY = process.env.HA_TEST_KEY || "demo20261215/大门口_雪.mp4";
const REPORT_PATH = process.env.HA_REPORT_JSON || "";

const envFile = process.env.S3_ENV_FILE || "/Users/houhaoyu/CAIH_resource/s3-stream-media/.env";
const envText = fs.readFileSync(envFile, "utf8");
const getEnv = (k) => (envText.match(new RegExp("^" + k + "=(.*)$", "m")) || [])[1]?.trim();
const AK = process.env.S3_ACCESS_KEY || getEnv("S3_ACCESS_KEY");
const SK = process.env.S3_SECRET_KEY || getEnv("S3_SECRET_KEY");
if (!AK || !SK) {
  throw new Error("Missing S3_ACCESS_KEY / S3_SECRET_KEY");
}

const HDRS = {
  "X-S3-Access-Key": AK,
  "X-S3-Secret-Key": SK,
  "Content-Type": "application/json",
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const nowISO = () => new Date().toISOString();

function sshExec(host, cmd) {
  const b64 = Buffer.from(cmd, "utf8").toString("base64");
  const full = `ssh -o BatchMode=yes ${JUMP} "ssh -o BatchMode=yes ${host} 'echo ${b64} | base64 -d | bash'"`;
  return execSync(full, { encoding: "utf8", timeout: 30000 }).trim();
}

async function fetchTimed(url, opts = {}, timeoutMs = 4000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const t0 = Date.now();
  try {
    const res = await fetch(url, { ...opts, signal: ctrl.signal });
    const text = await res.text();
    let json = null;
    try { json = JSON.parse(text); } catch {}
    return {
      ok: res.ok,
      status: res.status,
      ms: Date.now() - t0,
      nginxNode: res.headers.get("x-nginx-node") || "",
      upstream: res.headers.get("x-gateway-upstream") || "",
      text,
      json,
    };
  } catch (err) {
    return { ok: false, status: 0, ms: Date.now() - t0, nginxNode: "", upstream: "", error: err.message };
  } finally {
    clearTimeout(timer);
  }
}

async function apiJSON(method, path, body) {
  const r = await fetchTimed(VIP + path, {
    method,
    headers: HDRS,
    body: body ? JSON.stringify(body) : undefined,
  }, 15000);
  return r;
}

const report = {
  started_at: nowISO(),
  vip: VIP,
  scenarios: {},
  all_passed: false,
};

function logSection(title) {
  console.log(`\n==================== ${title} ====================`);
}

function assert(cond, msg) {
  if (!cond) throw new Error("ASSERTION FAILED: " + msg);
}

async function restoreAllServices() {
  console.log("\n[restore] Ensuring all HA services on .92 and .93 are active...");
  try {
    sshExec("10.19.1.93", "sudo -n systemctl start s3-stream-gateway.service s3-stream-gateway-worker.service nginx keepalived");
    sshExec("10.19.1.92", "sudo -n systemctl start s3-stream-gateway-api.service s3-stream-gateway-worker.service nginx keepalived");
  } catch (e) {
    console.error("[restore] warning:", e.message);
  }
}

async function main() {
  let remuxDashURL = "";
  let remuxSegURL = "";

  try {
    // ------------------------------------------------------------------
    // Scenario 1: Active-Active Baseline + Prepare Live CMAF Stream
    // ------------------------------------------------------------------
    logSection("Scenario 1: VIP 基线与双活轮询校验");
    const upstreams = new Set();
    const nginxNodes = new Set();
    let okCount = 0;
    for (let i = 0; i < 10; i++) {
      const r = await fetchTimed(VIP + "/api/health");
      if (r.ok) okCount++;
      if (r.upstream) upstreams.add(r.upstream);
      if (r.nginxNode) nginxNodes.add(r.nginxNode);
    }
    console.log(`10/10 health via VIP: ok=${okCount}, nginx=${[...nginxNodes]}, upstreams=${[...upstreams]}`);
    assert(okCount === 10, `expected 10/10 ok, got ${okCount}`);
    assert(upstreams.size === 2, `expected 2 active upstreams, got ${[...upstreams]}`);

    // Clean any old derived data first & create fast remux stream (~0.8s) for streaming failover probes
    await apiJSON("DELETE", "/api/derived", { bucket: BUCKET, object_key: KEY, mode: "all" });
    const tcRemux = await apiJSON("POST", "/api/transcode", { bucket: BUCKET, object_key: KEY, mode: "remux" });
    assert(tcRemux.ok, "remux enqueue failed: " + tcRemux.text);
    let remuxReady = null;
    for (let i = 0; i < 30; i++) {
      await sleep(1000);
      const st = await apiJSON("POST", "/api/transcode/status", { bucket: BUCKET, object_key: KEY, mode: "remux" });
      if (st.json?.status === "ready") { remuxReady = st.json; break; }
      if (st.json?.status === "failed") throw new Error("remux failed: " + st.json.error);
    }
    assert(remuxReady, "remux did not become ready in time");
    const playRemux = await apiJSON("POST", "/api/play", { bucket: BUCKET, object_key: KEY, codec: "remux" });
    assert(playRemux.ok && playRemux.json.mode === "cmaf", "play remux failed: " + playRemux.text);
    remuxDashURL = playRemux.json.dash_url;
    assert(remuxDashURL.startsWith(VIP), "dash_url should point to VIP: " + remuxDashURL);
    const mpdRes = await fetchTimed(remuxDashURL);
    assert(mpdRes.ok && mpdRes.text.includes("MPD"), "MPD fetch via VIP failed");
    remuxSegURL = remuxDashURL.replace("manifest.mpd", "init-stream0.m4s");
    const segRes = await fetchTimed(remuxSegURL);
    assert(segRes.ok && segRes.text.length > 100, "init segment fetch via VIP failed");
    console.log(`Live CMAF stream ready via VIP (worker=${remuxReady.worker_id}, sec=${remuxReady.encode_sec}s), MPD=200, init.m4s=200`);
    report.scenarios.baseline = {
      passed: true,
      ok_requests: okCount,
      nginx_master: [...nginxNodes][0],
      upstreams: [...upstreams],
      remux_worker: remuxReady.worker_id,
    };

    // ------------------------------------------------------------------
    // Scenario 2: Gateway Node Crash Mid-Playback (Zero-Error Failover)
    // ------------------------------------------------------------------
    logSection("Scenario 2: 网关节点 api-93 突发宕机演练（播放与 API 零报错）");
    let gwLoopStop = false;
    let gwTotal = 0, gwErrors = 0;
    const gwUpstreamsDuringOutage = new Set();
    let outageActive = false;

    const gwStreamLoop = (async () => {
      let n = 0;
      while (!gwLoopStop) {
        const url = (n % 2 === 0) ? remuxDashURL : remuxSegURL;
        const r = await fetchTimed(url, {}, 3000);
        gwTotal++;
        if (!r.ok) {
          gwErrors++;
          console.log(`   [gw-loop] FAIL status=${r.status} err=${r.error}`);
        } else if (outageActive) {
          gwUpstreamsDuringOutage.add(r.upstream);
        }
        n++;
        await sleep(200);
      }
    })();

    await sleep(1000);
    console.log("-> Stopping Gateway-1 (10.19.1.93:8090)...");
    sshExec("10.19.1.93", "sudo -n systemctl stop s3-stream-gateway.service");
    outageActive = true;
    await sleep(5000);
    outageActive = false;
    gwLoopStop = true;
    await gwStreamLoop;

    console.log(`During Gateway-1 outage: total_requests=${gwTotal}, errors=${gwErrors}, upstreams_during_outage=${[...gwUpstreamsDuringOutage]}`);
    assert(gwErrors === 0, `expected 0 errors during gateway failover, got ${gwErrors}`);
    assert([...gwUpstreamsDuringOutage].some((u) => u.includes("10.19.1.92:8090")), "traffic did not route to surviving Gateway-2");

    // Restore Gateway-1 & verify automatic recovery after fail_timeout (5s)
    console.log("-> Restoring Gateway-1 (10.19.1.93:8090) and waiting 6s for upstream recovery...");
    sshExec("10.19.1.93", "sudo -n systemctl start s3-stream-gateway.service");
    await sleep(6500);
    const recoveredUpstreams = new Set();
    for (let i = 0; i < 8; i++) {
      const r = await fetchTimed(VIP + "/api/health");
      if (r.ok && r.upstream) recoveredUpstreams.add(r.upstream);
    }
    console.log(`After Gateway-1 recovery: upstreams=${[...recoveredUpstreams]}`);
    assert(recoveredUpstreams.size === 2, `Gateway-1 did not rejoin pool: ${[...recoveredUpstreams]}`);
    report.scenarios.gateway_failover = {
      passed: true,
      continuous_requests: gwTotal,
      errors: gwErrors,
      surviving_upstream: [...gwUpstreamsDuringOutage],
      recovered_upstreams: [...recoveredUpstreams],
    };

    // ------------------------------------------------------------------
    // Scenario 3: Master Nginx Outage -> Keepalived VIP Auto Failover & Failback
    // ------------------------------------------------------------------
    logSection("Scenario 3: 主 Nginx (.92) 宕机 -> Keepalived VIP 自动切备 (.93) 与回切");
    const preVip = await fetchTimed(remuxDashURL);
    assert(preVip.ok && preVip.nginxNode === "mdwmongodbtest02", `expected MASTER mdwmongodbtest02, got ${preVip.nginxNode}`);

    const tFailStart = Date.now();
    console.log("-> Stopping MASTER nginx on 10.19.1.92 (leaving .93:7000 untouched)...");
    sshExec("10.19.1.92", "sudo -n systemctl stop nginx");

    let switchedToBackup = false;
    let failoverSec = 0;
    let blipErrors = 0;
    let backupUpstream = "";
    for (let i = 0; i < 30; i++) {
      const r = await fetchTimed(remuxDashURL, {}, 1500);
      if (r.ok && r.nginxNode === "mdwmongodbtest03") {
        switchedToBackup = true;
        failoverSec = Number(((Date.now() - tFailStart) / 1000).toFixed(2));
        backupUpstream = r.upstream;
        break;
      }
      if (!r.ok) blipErrors++;
      await sleep(500);
    }
    const vipOn93 = sshExec("10.19.1.93", "ip -o -4 addr show eth0 | grep 10.19.1.99 || true");
    console.log(`VIP failover to BACKUP (.93): switched=${switchedToBackup}, failover_sec=${failoverSec}s, blip_probes=${blipErrors}, upstream=${backupUpstream}`);
    assert(switchedToBackup, "VIP did not fail over to Backup Nginx (.93)");
    assert(vipOn93.includes("10.19.1.99"), "10.19.1.99 not present on .93 eth0");

    // Verify full playback & API still work cleanly via Backup Nginx
    const backupSeg = await fetchTimed(remuxSegURL);
    assert(backupSeg.ok && backupSeg.nginxNode === "mdwmongodbtest03", "segment fetch via Backup Nginx failed");

    // Restart Master Nginx & verify automatic failback
    const tRecoverStart = Date.now();
    console.log("-> Restoring MASTER nginx on 10.19.1.92 and verifying automatic failback...");
    sshExec("10.19.1.92", "sudo -n systemctl start nginx");
    let failedBack = false;
    let failbackSec = 0;
    for (let i = 0; i < 30; i++) {
      const r = await fetchTimed(VIP + "/api/health", {}, 1500);
      if (r.ok && r.nginxNode === "mdwmongodbtest02") {
        failedBack = true;
        failbackSec = Number(((Date.now() - tRecoverStart) / 1000).toFixed(2));
        break;
      }
      await sleep(500);
    }
    console.log(`VIP failback to MASTER (.92): failed_back=${failedBack}, failback_sec=${failbackSec}s`);
    assert(failedBack, "VIP did not fail back to Master Nginx (.92)");
    report.scenarios.nginx_keepalived_failover = {
      passed: true,
      failover_sec: failoverSec,
      blip_probes: blipErrors,
      backup_node: "mdwmongodbtest03",
      failback_sec: failbackSec,
    };

    // ------------------------------------------------------------------
    // Scenario 4: Worker Graceful Drain (SIGTERM mid-transcode -> zero job failure)
    // ------------------------------------------------------------------
    logSection("Scenario 4: Worker 优雅发版 (SIGTERM) 排空演练（在途任务零中断）");
    const tcDrain = await apiJSON("POST", "/api/transcode", {
      bucket: BUCKET, object_key: KEY, mode: "h264", resolutions: ["360p"], force: true,
    });
    assert(tcDrain.ok, "drain job enqueue failed: " + tcDrain.text);

    let drainWorker = "";
    for (let i = 0; i < 40; i++) {
      const st = await apiJSON("POST", "/api/transcode/status", { bucket: BUCKET, object_key: KEY, mode: "h264" });
      if (st.json?.status === "running" && st.json?.worker_id) {
        drainWorker = st.json.worker_id;
        break;
      }
      if (st.json?.status === "ready") {
        drainWorker = st.json.worker_id;
        break;
      }
      await sleep(500);
    }
    assert(drainWorker, "drain job never started running");
    const drainHost = drainWorker.includes("92") ? "10.19.1.92" : "10.19.1.93";
    console.log(`Job claimed by ${drainWorker} (${drainHost}) -> sending SIGTERM via systemctl restart --no-block...`);
    sshExec(drainHost, "sudo -n systemctl restart --no-block s3-stream-gateway-worker.service");

    await sleep(1200);
    const drainProbe = await fetchTimed(`http://${drainHost}:8095/healthz`, {}, 2000);
    console.log(`   During drain, ${drainWorker} /healthz -> HTTP ${drainProbe.status} draining=${drainProbe.json?.draining} active_jobs=${drainProbe.json?.active_jobs}`);

    let drainDone = null;
    for (let i = 0; i < 120; i++) {
      await sleep(1500);
      const st = await apiJSON("POST", "/api/transcode/status", { bucket: BUCKET, object_key: KEY, mode: "h264" });
      if (st.json?.status === "ready") { drainDone = st.json; break; }
      if (st.json?.status === "failed") throw new Error("drain job failed unexpectedly: " + st.json.error);
    }
    assert(drainDone && drainDone.worker_id === drainWorker, `expected ${drainWorker} to finish job gracefully, got ${JSON.stringify(drainDone)}`);
    console.log(`Graceful drain SUCCESS: ${drainWorker} finished h264 360p cleanly in ${drainDone.encode_sec}s (${drainDone.derived_bytes} bytes), then restarted!`);
    // Ensure restarted worker is back active
    for (let i = 0; i < 20; i++) {
      const h = await fetchTimed(`http://${drainHost}:8095/healthz`, {}, 2000);
      if (h.ok && h.json?.draining === false) break;
      await sleep(1000);
    }
    report.scenarios.worker_graceful_drain = {
      passed: true,
      worker: drainWorker,
      saw_draining_503: drainProbe.status === 503 && drainProbe.json?.draining === true,
      encode_sec: drainDone.encode_sec,
      derived_bytes: drainDone.derived_bytes,
    };

    // ------------------------------------------------------------------
    // Scenario 5: Worker Sudden SIGKILL Crash -> PG Lease Expire -> Peer Auto-Takeover
    // ------------------------------------------------------------------
    logSection("Scenario 5: Worker 突发 SIGKILL 宕机 -> PG 租约超时 -> 备 Worker 自动接管");
    const tcCrash = await apiJSON("POST", "/api/transcode", {
      bucket: BUCKET, object_key: KEY, mode: "h264", resolutions: ["360p"], force: true,
    });
    assert(tcCrash.ok, "crash job enqueue failed: " + tcCrash.text);

    let victimWorker = "";
    let progressAtKill = 0;
    for (let i = 0; i < 40; i++) {
      const st = await apiJSON("POST", "/api/transcode/status", { bucket: BUCKET, object_key: KEY, mode: "h264" });
      if (st.json?.status === "running" && st.json?.worker_id && (st.json?.progress || 0) >= 1) {
        victimWorker = st.json.worker_id;
        progressAtKill = st.json.progress;
        break;
      }
      await sleep(500);
    }
    assert(victimWorker, "crash test job never entered running state");
    const victimHost = victimWorker.includes("92") ? "10.19.1.92" : "10.19.1.93";
    const peerWorker = victimWorker.includes("92") ? "worker-93" : "worker-92";
    const tKill = Date.now();
    console.log(`Job running on ${victimWorker} (${victimHost}) at ${progressAtKill}% -> injecting SIGKILL crash + keeping ${victimWorker} down!`);
    // Worker & ffmpeg run as user dapp: SIGKILL both directly (no graceful shutdown), then stop unit before RestartSec=5 triggers
    sshExec(victimHost, "pkill -9 -f '[r]ole=worker' || true; pkill -9 -f '[s]3gw-cmaf-' || true; sudo -n systemctl stop s3-stream-gateway-worker.service");

    let sawRequeue = false;
    let sawTakeover = false;
    let takeoverSec = 0;
    let takeoverDone = null;
    for (let i = 0; i < 150; i++) {
      await sleep(2000);
      const st = await apiJSON("POST", "/api/transcode/status", { bucket: BUCKET, object_key: KEY, mode: "h264" });
      const s = st.json;
      if (!s) continue;
      if (s.status === "queued" && !sawRequeue) {
        sawRequeue = true;
        console.log(`   [+${Math.round((Date.now() - tKill)/1000)}s] Lease expired -> job automatically requeued (${s.error})`);
      }
      if (s.status === "running" && s.worker_id && s.worker_id !== victimWorker && !sawTakeover) {
        sawTakeover = true;
        takeoverSec = Number(((Date.now() - tKill) / 1000).toFixed(1));
        console.log(`   [+${takeoverSec}s] Peer ${s.worker_id} took over job automatically!`);
      }
      if (s.status === "ready") {
        takeoverDone = s;
        break;
      }
      if (s.status === "failed") {
        throw new Error("crash failover job failed: " + s.error);
      }
    }
    assert(takeoverDone && takeoverDone.worker_id === peerWorker, `expected ${peerWorker} to complete failover job, got ${JSON.stringify(takeoverDone)}`);
    const playAfterCrash = await apiJSON("POST", "/api/play", { bucket: BUCKET, object_key: KEY, codec: "h264" });
    const mpdAfterCrash = await fetchTimed(playAfterCrash.json.dash_url);
    assert(mpdAfterCrash.ok && mpdAfterCrash.text.includes('height="360"'), "playback after worker failover failed");
    console.log(`Crash failover SUCCESS: ${victimWorker} killed -> ${peerWorker} reclaimed in ${takeoverSec}s & finished cleanly (encode=${takeoverDone.encode_sec}s, MPD=200)!`);

    // Restore victim worker
    console.log(`-> Restoring ${victimWorker} (${victimHost})...`);
    sshExec(victimHost, "sudo -n systemctl start s3-stream-gateway-worker.service");
    report.scenarios.worker_crash_failover = {
      passed: true,
      victim_worker: victimWorker,
      peer_worker: peerWorker,
      progress_at_kill: progressAtKill,
      takeover_sec: takeoverSec,
      encode_sec: takeoverDone.encode_sec,
      derived_bytes: takeoverDone.derived_bytes,
    };

    // ------------------------------------------------------------------
    // Scenario 6: Cleanup + Full Cluster Health & Untouched Services Verification
    // ------------------------------------------------------------------
    logSection("Scenario 6: 清理测试缓存与全集群基线复检");
    const delAll = await apiJSON("DELETE", "/api/derived", { bucket: BUCKET, object_key: KEY, mode: "all" });
    assert(delAll.ok, "final cleanup failed: " + delAll.text);
    await sleep(2000);

    const [vipH, gw1H, gw2H, wk1H, wk2H, s3lbH, old8080H] = await Promise.all([
      fetchTimed(VIP + "/api/health"),
      fetchTimed("http://10.19.1.93:8090/api/health"),
      fetchTimed("http://10.19.1.92:8090/api/health"),
      fetchTimed("http://10.19.1.93:8095/healthz"),
      fetchTimed("http://10.19.1.92:8095/healthz"),
      fetchTimed("http://10.19.1.93:7000/nginx-health"),
      fetchTimed("http://10.19.1.93:8080/api/health"),
    ]);
    assert(vipH.ok && gw1H.ok && gw2H.ok && wk1H.ok && wk2H.ok && s3lbH.ok && old8080H.ok,
      `health check failed: vip=${vipH.status} gw1=${gw1H.status} gw2=${gw2H.status} wk1=${wk1H.status} wk2=${wk2H.status} s3lb=${s3lbH.status} old8080=${old8080H.status}`);
    console.log(`Cleanup gc_objects=${delAll.json.gc_objects}; ALL 7 endpoints healthy (VIP=${vipH.nginxNode}, GW1, GW2, WK1, WK2, S3-LB:7000, OLD:8080)!`);

    report.scenarios.cleanup_and_baseline = {
      passed: true,
      gc_objects: delAll.json.gc_objects,
      vip_owner: vipH.nginxNode,
      s3_lb_7000_ok: s3lbH.ok,
      old_8080_ok: old8080H.ok,
    };
    report.all_passed = true;
    report.finished_at = nowISO();
    console.log("\n✅ ALL 6 HA CHAOS SCENARIOS PASSED!");
  } finally {
    await restoreAllServices();
    if (REPORT_PATH) {
      fs.writeFileSync(REPORT_PATH, JSON.stringify(report, null, 2));
    }
  }
}

main().catch((err) => {
  console.error("\n❌ HA CHAOS TEST FAILED:", err);
  process.exit(1);
});
