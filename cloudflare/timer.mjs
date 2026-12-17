// Cloudflare Worker "lida-push-timer": 20 dakikada bir GitHub'daki "Günün sorusu" işini `auto` ile başlatır.
// GitHub'ın kendi zamanlayıcısı saatlerce gecikebiliyor. Göndermez, kullanıcı verisi görmez; tek sırrı GH_TOKEN
// (yalnız bu depoda "Actions: read and write"). `fetch` yok: dışarıdan çağrılamaz.
const WORKFLOW = "https://api.github.com/repos/salihboz02/lida-push/actions/workflows/send.yml";

async function github(env, method, path, body) {
  const response = await fetch(WORKFLOW + path, {
    method,
    headers: {
      Accept: "application/vnd.github+json",
      Authorization: `Bearer ${env.GH_TOKEN}`,
      "User-Agent": "lida-push-timer",
      "X-GitHub-Api-Version": "2022-11-28",
    },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(20_000),
  });
  await response.body?.cancel();
  return response;
}

const dispatch = (env) => github(env, "POST", "/dispatches", { ref: "main", inputs: { mode: "auto" } });

export default {
  async scheduled(_event, env) {
    if (!env.GH_TOKEN) throw new Error("GH_TOKEN eklenmemiş");
    let response = await dispatch(env);
    // 60 gün hareketsizlikte GitHub işi kapatır ve 403/422 döner: yeniden aç, bir kez daha dene.
    if (response.status === 403 || response.status === 422) {
      await github(env, "PUT", "/enable");
      response = await dispatch(env);
    }
    if (!response.ok) throw new Error(`GitHub ${response.status}`); // Cloudflare'de "hata" olarak görünür
  },
};
