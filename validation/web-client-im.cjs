// Drive the actual React page in two isolated Chromium renderers. The page
// signs in, subscribes and sends via its normal controls. No test API is exposed.
const { app, BrowserWindow } = require("electron");
const assert = require("node:assert/strict");
const { randomBytes } = require("node:crypto");
const { setTimeout: delay } = require("node:timers/promises");

const url = "http://127.0.0.1:5173/";
const run = randomBytes(5).toString("hex");
const password = randomBytes(16).toString("hex");

class Page {
  constructor(mode) {
    this.mode = mode;
    this.username = mode + "_" + run;
    this.window = new BrowserWindow({
      show: false,
      webPreferences: {
        partition: mode + run,
        sandbox: true,
        contextIsolation: true,
        nodeIntegration: false,
        backgroundThrottling: false,
      },
    });
    this.contents = this.window.webContents;
  }

  async open() {
    await this.window.loadURL(url);
    await this.wait(".auth-card");
  }

  // Use only this test's local page, with JSON-encoded arguments.
  async run(fn, ...args) {
    assert.equal(this.contents.getURL(), url);
    return this.contents.executeJavaScript(
      `(${fn})(...${JSON.stringify(args)})`,
    );
  }

  async wait(selector, text = "") {
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
      const value = await this.run(
        (selector, text) => {
          const element = [...document.querySelectorAll(selector)].find(
            (node) => node.textContent.includes(text),
          );
          return element?.textContent ?? null;
        },
        selector,
        text,
      );
      if (value !== null) return value;
      await delay(40);
    }
    const reason = await this.run(
      () => document.querySelector(".notice.error, .toast.error")?.textContent,
    );
    throw new Error(
      `${this.mode} waiting for ${selector}: ${reason || "timeout"}`,
    );
  }

  async click(selector) {
    await this.run((selector) => {
      const button = document.querySelector(selector);
      if (!button || button.disabled)
        throw new Error("Unavailable " + selector);
      button.click();
    }, selector);
  }

  async fill(selector, value) {
    await this.run(
      (selector, value) => {
        const element = document.querySelector(selector);
        const prototype = Object.getPrototypeOf(element);
        Object.getOwnPropertyDescriptor(prototype, "value").set.call(
          element,
          value,
        );
        element.dispatchEvent(new Event("input", { bubbles: true }));
      },
      selector,
      value,
    );
  }

  async authenticate(action, secret = password) {
    const tab = action === "login" ? "last-child" : "first-child";
    const path = this.mode === "raw" ? "last-child" : "first-child";
    await this.click(".auth-card > .auth-tabs button:" + tab);
    await this.click(".auth-card form .auth-tabs button:" + path);
    await this.fill('[autocomplete="username"]', this.username);
    await this.fill('input[type="password"]', secret);
    await this.click(".auth-card button.primary");
    if (secret !== password) return this.wait(".notice.error");
    await this.wait(".identity-card", this.username);
    const protocol = this.mode === "raw" ? "lyune/2/QUIC" : "lyune.v2/WSS";
    await this.wait(".protocol-footer", protocol);
  }

  async send(text, receiver) {
    await this.fill(".composer textarea", text);
    await this.click(".composer button");
    await this.wait(".message.own p", text);
    await receiver.wait(".message:not(.own) p", text);
  }

  async logout() {
    await this.click(".logout");
    await this.wait(".auth-card");
  }
}

async function main() {
  const web = require("./web-client/config/web-client.json");
  const agent = require("./client-agent/config/client-agent.json");
  assert.equal(web.wss_url, "wss://localhost:8444/lyune/v2");
  assert.equal(web.client_agent_base_url, "");
  assert.equal(agent.gateway_address, "127.0.0.1:8443");

  const wss = new Page("wss");
  const raw = new Page("raw");
  try {
    await Promise.all([wss.open(), raw.open()]);
    await Promise.all([
      wss.authenticate("register"),
      raw.authenticate("register"),
    ]);
    await wss.click(".group-actions form:first-child button");
    const invite = await wss.wait(".invite-strip code");
    await raw.fill(".group-actions form:last-child input", invite);
    await raw.click(".group-actions form:last-child button");
    await raw.wait(".invite-strip code", invite);
    await wss.send("WSS to Raw " + run, raw);
    await raw.send("Raw to WSS " + run, wss);

    // A tab reload can reattach to its agent, while a fresh WSS needs admission.
    await raw.window.loadURL(url);
    await raw.wait(".identity-card", raw.username);
    await raw.wait(".group-list button");
    await raw.click(".group-list button");
    await raw.wait(".message:not(.own) p", "WSS to Raw " + run);
    await wss.logout();
    assert.match(await wss.authenticate("login", password + "x"), /认证失败/);
    await wss.authenticate("login");
    await wss.wait(".group-list button");
    await wss.click(".group-list button");
    await wss.wait(".message:not(.own) p", "Raw to WSS " + run);
    await raw.send("resumed " + run, wss);
    await Promise.all([raw.logout(), wss.logout()]);
    console.log(
      "React IM passed: registration, join, bidirectional push, reload, failed login, history and resumed push",
    );
  } finally {
    wss.window.destroy();
    raw.window.destroy();
  }
}

app.on("window-all-closed", () => {});
app
  .whenReady()
  .then(main)
  .then(
    () => app.exit(0),
    (error) => {
      console.error(error);
      app.exit(1);
    },
  );
