import test from 'node:test';
import assert from 'node:assert/strict';
import { assistant, base, fixture, initial, json, meta, response, sse, url, user } from './fixtures/responses.mjs';

// 0050a38c, ad459efd, 203d39d9. A storage receipt is evidence only for a
// request on which the caller and the transport both permit negotiation.
test('storage opt-outs and unconfirmed receipts never omit context', async () => {
  for (const address of [url, 'https://local.invalid/nested/responses', 'https://chatgpt.com/backend-api/codex/responses']) {
    for (const scope of [{}, { storageForbidden: true }, { piResponsesURL: url + '-other' }]) {
      for (const store of [true, false, undefined]) for (const mode of [json, sse]) {
        const f = await fixture(() => mode(response('saved', undefined, { store })));
        const history = [...initial, assistant('OK'), user('more')];
        await f.call(base(initial), { ...meta, ...scope }, {}, address);
        await f.call(base(history), { ...meta, ...scope }, {}, address);
        const allowed = !scope.storageForbidden && !scope.piResponsesURL && !address.includes('/backend-api/codex/');
        const selected = allowed && store === true;
        assert.equal(f.calls.length, 2);
        assert.equal(f.calls[1].body.store, allowed);
        assert.equal(f.calls[1].body.previous_response_id, selected ? 'saved' : undefined);
        assert.deepEqual(f.calls[1].body.input, selected ? history.slice(-1) : history);
        await f.engine.close();
      }
    }
  }
});

// 7d8857b1, 5b315702, 95e6e545. A background turn shares neither the
// prefix nor the authority to revoke another shape's confirmed history.
test('interleaved histories choose the longest matching prefix of their own model, tool and session', async () => {
  for (const background of ['other', 'unstored', 'rejected']) for (const deferred of [false, true]) {
    const gate = Promise.withResolvers(), entered = Promise.withResolvers();
    const f = await fixture(async (body, n) => {
      if (body.input[0]?.content?.[0]?.text === 'background') {
        entered.resolve();
        if (deferred) await gate.promise;
        if (background === 'rejected' && body.store) return Response.json({ detail: 'store must be false' }, { status: 400 });
        return json(response('side', undefined, { store: background === 'other' }));
      }
      return json(response('id-' + n));
    });
    const roots = [initial];
    let sequence = initial;
    const saved = [];
    for (let i = 0; i < 9; i++) {
      const receipt = await f.call(base(sequence));
      if (i > 0) assert.deepEqual(f.calls.at(-1).body.input, sequence.slice(-1));
      sequence = [...sequence, ...receipt.output, user('next-' + i)];
      roots.push(sequence); saved.push(receipt.id);
    }
    const pending = f.call(base([user('background')]));
    await entered.promise;
    for (const index of [9, 1, 8, 3, 5, 2]) {
      const history = [...roots[index].slice(0, -1), user('different-' + index)];
      await f.call(base(history));
      const query = f.calls.findLast(({ body }) => body.input.at(-1)?.content?.[0]?.text === 'different-' + index);
      assert.equal(query.body.previous_response_id, saved[index - 1], background + ' ' + deferred);
      assert.deepEqual(query.body.input, history.slice(-1));
      if (index === 8) { gate.resolve(); await pending; }
    }
    for (const [changes, scope] of [[{ temperature: 0.3 }, meta], [{ model: 'other' }, { ...meta, model: 'other' }], [{}, { ...meta, sessionId: 'different' }]]) {
      const request = { ...base(sequence), ...changes };
      await f.call(request, scope);
      assert.deepEqual(f.calls.at(-1).body.input, sequence);
      assert.equal(f.calls.at(-1).body.previous_response_id, undefined);
    }
    await f.engine.close();
  }
});

test('changing any part of a history invalidates that prefix, including function namespaces', async () => {
  const command = { type: 'function_call', name: 'read', namespace: 'editor', call_id: 'c', arguments: '{"a":1,"b":2}' };
  const seed = [user('text'), command, { type: 'function_call_output', call_id: 'c', output: 'ready' }, ...initial];
  const history = [...seed, assistant('OK'), user('tail')];
  for (let index = 0; index < history.length; index++) {
    const f = await fixture();
    await f.call(base(seed));
    const changed = structuredClone(history);
    if (index === 1) changed[index].namespace = 'other';
    else changed[index] = user('changed-' + index);
    await f.call(base(changed));
    assert.equal(f.calls[1].body.previous_response_id, index === history.length - 1 ? 'r1' : undefined);
    assert.deepEqual(f.calls[1].body.input, index === history.length - 1 ? changed.slice(-1) : changed);
    await f.engine.close();
  }
});

// 356ec4d8, cc724587, 95e6e545. Retry one recognized failure at most.
test('replay sends the entire requested history once and retains the original controls', async () => {
  const history = [...initial, assistant('OK'), user('tail')];
  for (const [status, detail, retry] of [
    [400, 'Store must be set to false', false], [400, 'store_not_supported', false], [422, 'Unsupported parameter: store', false],
    [400, 'unknown_parameter: previous_response_id not supported', false],
    [404, 'previous_response_id expired', true], [409, 'previous response not found', true],
    [500, 'server', true], [503, 'unavailable', true], [429, 'store is not supported', null],
    [400, 'restore is not supported', null], [400, 'bookstore field is not allowed', null],
    [400, 'invalid cached_response_identifier', null], [400, 'unsupported file storehouse', null],
  ]) for (const ok of [false, true]) for (const nested of [false, true]) {
    const f = await fixture((_body, n) => n === 1 || n === 3 && ok ? json(response('r' + n)) :
      Response.json(nested ? { error: { detail } } : { detail }, { status }));
    const request = input => ({ ...base(input), temperature: 0.5, max_output_tokens: 20 });
    await f.call(request(initial));
    await f.call(request(history));
    assert.equal(f.calls[1].body.previous_response_id, 'r1');
    assert.equal(f.calls.length, retry === null ? 2 : 3, detail);
    if (retry !== null) assert.deepEqual(f.calls.at(-1).body, { ...request(history), store: retry });
    await f.engine.close();
  }
});

test('unexpected provider formats never break the original request or truncate its response', async () => {
  for (const value of [null, 1, { text: 'opaque' }]) {
    const f = await fixture(() => sse(response('r', [{ role: 'assistant', content: [value] }])));
    const body = await f.call(base([user('ask')]));
    assert.match(body, /response.completed/);
    assert.equal(f.engine.inspect().activeChains, 0);
    await f.engine.close();
  }
  for (const extra of [{ tools: {} }, { input: [{ role: 'user', content: [{} , null] }] }, { input: [{ role: 'user', content: 22 }] }]) {
    const f = await fixture();
    const body = { ...base([user('ask')]), ...extra };
    await f.call(body);
    assert.deepEqual(f.calls.map(c => c.body), [body]);
    await f.engine.close();
  }
});

test('text encoding aliases agree but embedded fields and block boundaries retain their meaning', async () => {
  for (const value of ['{}', 'x\ny', '😀', '\\n', '', 'a","b', 'e\u0301']) {
    const f = await fixture();
    const receipt = await f.call(base([{ role: 'user', content: value }]));
    const follow = [user(value), ...receipt.output, user('next')];
    await f.call(base(follow));
    assert.equal(f.calls.at(-1).body.previous_response_id, receipt.id);
    for (const field of ['annotations', 'language', 'format']) {
      const edited = structuredClone(follow);
      edited[0].content[0][field] = 'different';
      await f.call(base(edited));
      assert.deepEqual(f.calls.at(-1).body.input, edited, field);
    }
    await f.engine.close();
  }
  const thought = text => ({ type: 'reasoning', summary: text.map(text => ({ type: 'summary_text', text })) });
  for (const output of [[thought(['one', 'two'])], [thought(['one', 'two']), assistant('OK')]]) {
    const f = await fixture(() => json(response('r', output)));
    await f.call(base([user('ask')]));
    const changed = [user('ask'), thought(['onet', 'wo']), ...output.slice(1), user('now')];
    await f.call(base(changed));
    assert.deepEqual(f.calls.at(-1).body.input, changed);
    await f.engine.close();
  }
});

test('expiry at the boundary and eviction keep only exact, recent histories', async () => {
  let clock = 0;
  const f = await fixture(undefined, undefined, { now: () => clock });
  for (let i = 0; i < 263; i++) {
    await f.call(base([user('prefix-' + i)]));
    assert.equal(f.engine.inspect().activeChains, Math.min(i + 1, 256));
  }
  const ask = i => [user('prefix-' + i), assistant('OK'), user('more')];
  clock = 6 * 3600000 - 1;
  await f.call(base(ask(0)));
  assert.deepEqual(f.calls.at(-1).body.input, ask(0));
  await f.call(base(ask(251)));
  assert.equal(f.calls.at(-1).body.previous_response_id, 'r252');
  clock++;
  await f.call(base(ask(262)));
  assert.deepEqual(f.calls.at(-1).body.input, ask(262));
  await f.engine.close();
});
