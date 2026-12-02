/**
 * muse2api Cookie Auto-Sync — MV3 service worker
 *
 * When auto-sync is enabled in the popup and an accountId has been linked,
 * watches muse.ai cookie changes and periodically pushes refreshed cookies to
 * PATCH {base}/admin/accounts/{accountId}. Cookies are never persisted in
 * extension storage; only a non-reversible fingerprint is kept to skip no-ops.
 */

"use strict";

const STORE_KEY = "muse2api_ext_cfg";
const SYNC_META_KEY = "muse2api_ext_sync_meta";
const ALARM_NAME = "muse2api_autosync";
const DEBOUNCE_ALARM = "muse2api_autosync_debounce";
const ESSENTIAL = ["hatch_sess"];
const WATCHED = new Set([
  "hatch_sess",
  "hatch_vml",
  "hatch_native_auth_device",
  "__Host-hatch_one_tap",
  "hatch_gw",
]);

async function grabCookies() {
  const all = await chrome.cookies.getAll({ domain: "muse.ai" });
  const cookies = {};
  const expires = {};
  for (const c of all) {
    const dom = (c.domain || "").replace(/^\./, "").toLowerCase();
    if (dom !== "muse.ai" && !dom.endsWith(".muse.ai")) continue;
    if (!c.name || !c.value) continue;
    cookies[c.name] = c.value;
    if (c.expirationDate) expires[c.name] = Math.floor(c.expirationDate);
  }
  return { cookies, expires };
}

async function sha256Hex(text) {
  const buf = new TextEncoder().encode(text);
  const digest = await crypto.subtle.digest("SHA-256", buf);
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function jarHash(cookies, expires) {
  const payload = JSON.stringify({
    c: Object.keys(cookies).sort().map((k) => [k, cookies[k]]),
    e: Object.keys(expires).sort().map((k) => [k, expires[k]]),
  });
  return sha256Hex(payload);
}

async function ensureAlarm() {
  const o = await chrome.storage.local.get(STORE_KEY);
  const cfg = o[STORE_KEY] || {};
  if (cfg.autoSync && cfg.base && cfg.key && cfg.accountId) {
    chrome.alarms.create(ALARM_NAME, { periodInMinutes: 30 });
  } else {
    chrome.alarms.clear(ALARM_NAME);
  }
}

async function syncNow(reason) {
  const store = await chrome.storage.local.get([STORE_KEY, SYNC_META_KEY]);
  const cfg = store[STORE_KEY] || {};
  const meta = store[SYNC_META_KEY] || {};

  if (!cfg.autoSync || !cfg.base || !cfg.key || !cfg.accountId) return;

  try {
    const { cookies, expires } = await grabCookies();
    if (ESSENTIAL.some((name) => !cookies[name])) return;

    const hash = await jarHash(cookies, expires);
    if (meta.lastHash === hash && meta.accountId === cfg.accountId && reason !== "manual") {
      return;
    }

    const res = await fetch(`${cfg.base}/admin/accounts/${encodeURIComponent(cfg.accountId)}`, {
      method: "PATCH",
      headers: {
        "Content-Type": "application/json",
        Authorization: "Bearer " + cfg.key,
      },
      body: JSON.stringify({ cookies, cookie_expires: expires }),
    });

    const nextMeta = {
      accountId: cfg.accountId,
      lastAttemptAt: Date.now(),
      lastStatus: res.ok ? "ok" : `http_${res.status}`,
      lastHash: res.ok ? hash : meta.lastHash || "",
      lastSyncAt: res.ok ? Date.now() : meta.lastSyncAt || 0,
    };
    await chrome.storage.local.set({ [SYNC_META_KEY]: nextMeta });
  } catch (e) {
    await chrome.storage.local.set({
      [SYNC_META_KEY]: {
        ...meta,
        accountId: cfg.accountId,
        lastAttemptAt: Date.now(),
        lastStatus: "network_error",
      },
    });
  }
}

function configureSidePanel() {
  if (chrome.sidePanel && chrome.sidePanel.setPanelBehavior) {
    chrome.sidePanel.setPanelBehavior({ openPanelOnActionClick: true }).catch(() => {});
  }
}

chrome.runtime.onInstalled.addListener(() => {
  configureSidePanel();
  ensureAlarm();
});

chrome.runtime.onStartup.addListener(() => {
  configureSidePanel();
  ensureAlarm();
});

configureSidePanel();

chrome.storage.onChanged.addListener((changes, area) => {
  if (area === "local" && changes[STORE_KEY]) {
    ensureAlarm();
  }
});

chrome.cookies.onChanged.addListener((changeInfo) => {
  if (changeInfo.removed) return;
  const c = changeInfo.cookie || {};
  const dom = (c.domain || "").replace(/^\./, "").toLowerCase();
  if (dom !== "muse.ai" && !dom.endsWith(".muse.ai")) return;
  if (!WATCHED.has(c.name)) return;
  // Debounce rapid multi-cookie updates into a single PATCH call.
  chrome.alarms.create(DEBOUNCE_ALARM, { delayInMinutes: 0.1 });
});

chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === ALARM_NAME || alarm.name === DEBOUNCE_ALARM) {
    syncNow(alarm.name);
  }
});

chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg && msg.type === "MUSE2API_SYNC_NOW") {
    syncNow("manual").then(() => sendResponse({ ok: true }));
    return true;
  }
  return false;
});
