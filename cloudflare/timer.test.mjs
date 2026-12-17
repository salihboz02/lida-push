// node --test cloudflare/timer.test.mjs
import assert from "node:assert/strict";
import { test } from "node:test";
import timer from "./timer.mjs";

async function run(statuses, env = { GH_TOKEN: "deneme" }) {
  const calls = [];
  const original = globalThis.fetch;
  globalThis.fetch = async (url, options) => {
    calls.push({ url, ...options });
    return new Response(null, { status: statuses.shift() });
  };
  try {
    await timer.scheduled({}, env);
    return { calls };
  } catch (error) {
    return { calls, error };
  } finally {
    globalThis.fetch = original;
  }
}

test("işi auto ile bir kez başlatır", async () => {
  const { calls, error } = await run([204]);
  assert.equal(error, undefined);
  assert.equal(calls.length, 1);
  assert.match(calls[0].url, /lida-push\/actions\/workflows\/send\.yml\/dispatches$/);
  assert.deepEqual(JSON.parse(calls[0].body), { ref: "main", inputs: { mode: "auto" } });
});

test("kapatılmış işi açıp yeniden dener", async () => {
  const { calls, error } = await run([403, 204, 204]);
  assert.equal(error, undefined);
  assert.deepEqual(calls.map((call) => call.method), ["POST", "PUT", "POST"]);
});

test("geçersiz anahtarda hata verir, anahtarı yazmaz", async () => {
  const { calls, error } = await run([401]);
  assert.equal(calls.length, 1);
  assert.equal(error.message, "GitHub 401");
});

test("anahtar yoksa istek atmaz", async () => {
  const { calls, error } = await run([], {});
  assert.equal(calls.length, 0);
  assert.match(error.message, /GH_TOKEN/);
});

test("dışarıdan çağrılamaz", () => assert.equal(timer.fetch, undefined));
