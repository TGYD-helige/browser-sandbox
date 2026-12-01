import assert from "node:assert/strict";
import test from "node:test";
import { fixture } from "./e2e/fixture.mjs";

test("model handoff only accepts a submission from the original document", async (t) => {
  const site = await fixture({ requireOriginalPage: true });
  t.after(() => site.close());
  const load = async () => {
    const html = await (await fetch(site.url)).text();
    return {
      answer: /id="challenge">([^<]+)</.exec(html)[1],
      document: /name="document" value="([^"]+)"/.exec(html)[1],
    };
  };
  const submit = (fields) =>
    fetch(new URL("/complete", site.url), {
      method: "POST",
      body: new URLSearchParams(fields),
    });
  const original = await load();
  const replacement = await load();
  assert.notEqual(replacement.document, original.document);
  assert.equal((await submit(original)).status, 400);
  site.allowCompletion();
  assert.equal((await submit(replacement)).status, 400);
  assert.equal((await submit(original)).status, 200);
  await site.verify();
});
