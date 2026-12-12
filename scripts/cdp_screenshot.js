// T38: capture REAL rendered screenshots via Chrome DevTools Protocol.
// Uses Node 22's built-in WebSocket — no puppeteer/playwright dependency.
// Waits for a page-specific readiness marker (real data rendered) before
// capturing, so screenshots never show a loading skeleton or empty frame.
//
// Usage:
//   node scripts/cdp_screenshot.js <url> <out.png> <readyText> [width] [height]
//   readyText is a substring that must appear in document.body.innerText.

const { spawn } = require("child_process");
const fs = require("fs");
const http = require("http");

// Node's fetch() honours HTTP_PROXY even for 127.0.0.1 in this environment,
// so use the raw http client for the CDP discovery endpoint to bypass proxy.
function httpJson(url) {
  return new Promise((resolve, reject) => {
    http.get(url, (res) => {
      let body = "";
      res.on("data", (c) => (body += c));
      res.on("end", () => {
        try { resolve(JSON.parse(body)); } catch (e) { reject(e); }
      });
    }).on("error", reject);
  });
}

const CHROME = "C:/Program Files/Google/Chrome/Application/chrome.exe";
const [url, out, readyText, w = "1440", h = "900"] = process.argv.slice(2);
if (!url || !out || !readyText) {
  console.error("usage: cdp_screenshot.js <url> <out.png> <readyText> [w] [h]");
  process.exit(2);
}

// CDP_PORT is supplied by the caller (bash), which launches Chrome with the
// debugging port. Spawning Chrome from Node fails to bind the port in this
// environment (proxy/env inheritance), so bash owns the browser process.
const port = parseInt(process.env.CDP_PORT || "9444", 10);
const chrome = { kill() {} }; // no-op: the caller kills Chrome

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  let targets;
  for (let i = 0; i < 40; i++) {
    try {
      targets = await httpJson(`http://127.0.0.1:${port}/json`);
      if (targets.length) break;
    } catch (_) {}
    await sleep(150);
  }
  if (!targets || !targets.length) throw new Error("Chrome CDP did not start");
  const wsUrl = targets[0].webSocketDebuggerUrl;
  const ws = new WebSocket(wsUrl);
  await new Promise((res, rej) => { ws.onopen = res; ws.onerror = rej; });

  let id = 0;
  const pending = new Map();
  ws.onmessage = (ev) => {
    const m = JSON.parse(ev.data);
    if (m.id && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
  };
  const send = (method, params = {}) => new Promise((res) => {
    const myId = ++id;
    pending.set(myId, res);
    ws.send(JSON.stringify({ id: myId, method, params }));
  });

  await send("Page.enable");
  await send("Runtime.enable");
  // Surface browser-side console/exceptions to diagnose render failures.
  ws.onmessage = (ev) => {
    const m = JSON.parse(ev.data);
    if (m.id && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
    if (m.method === "Runtime.exceptionThrown") {
      const d = m.params && m.params.exceptionDetails;
      if (d) console.error("BROWSER EXCEPTION:", d.text, d.exception && d.exception.description);
    }
    if (m.method === "Runtime.consoleAPICalled" && m.params.type === "error") {
      console.error("BROWSER CONSOLE ERROR:", (m.params.args || []).map(a => a.value || a.description).join(" "));
    }
  };
  await send("Page.navigate", { url });

  // Poll the real DOM until the page-specific readiness text appears.
  let ready = false;
  for (let i = 0; i < 80; i++) { // up to ~12s
    await sleep(150);
    const r = await send("Runtime.evaluate", {
      expression: "document.body ? document.body.innerText : ''",
      returnByValue: true,
    });
    const text = (r.result && r.result.result && r.result.result.value) || "";
    if (text.includes(readyText)) { ready = true; break; }
  }
  // Optional: click a selector after readiness (e.g. open a dialog), then
  // wait for a second readiness marker. Format: selector || markerText
  const clickSpec = process.env.CLICK_THEN || "";
  if (ready && clickSpec) {
    const parts = clickSpec.split("||");
    const selector = parts[0].trim();
    const marker = (parts[1] || "").trim();
    await send("Runtime.evaluate", {
      expression: `(function(){var el=document.querySelector(${JSON.stringify(selector)}); if(el) el.click(); return !!el;})()`,
      returnByValue: true,
    });
    if (marker) {
      let clicked = false;
      for (let i = 0; i < 40; i++) {
        await sleep(150);
        const r = await send("Runtime.evaluate", {
          expression: "document.body ? document.body.innerText : ''", returnByValue: true,
        });
        const text = (r.result && r.result.result && r.result.result.value) || "";
        if (text.includes(marker)) { clicked = true; break; }
      }
      if (!clicked) console.error(`CLICK MARKER TIMEOUT: "${marker}" not found after clicking ${selector}`);
    }
  }

  if (!ready) {
    console.error(`READINESS TIMEOUT: "${readyText}" not found in rendered page`);
    const r = await send("Runtime.evaluate", {
      expression: "document.body ? document.body.innerText.slice(0,500) : ''",
      returnByValue: true,
    });
    console.error("page text:", (r.result && r.result.result && r.result.result.value) || "");
    process.exitCode = 3;
  } else {
    const shot = await send("Page.captureScreenshot", { format: "png", captureBeyondViewport: false });
    const data = shot.result && shot.result.data;
    if (!data) throw new Error("screenshot returned no data");
    fs.writeFileSync(out, Buffer.from(data, "base64"));
    console.log(`captured ${out} (${fs.statSync(out).size} bytes) after "${readyText}" appeared`);
  }
  ws.close();
  chrome.kill("SIGKILL");
}

main().catch((e) => { console.error(e); chrome.kill("SIGKILL"); process.exit(1); });
