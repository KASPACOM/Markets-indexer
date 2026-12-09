'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {getJson, collect} = require('./collect-token.cjs');
test('REST lookup retains the configured /rest base path', async () => {
  const original = global.fetch;
  try {
    global.fetch = async (url, options) => {
      assert.equal(url, 'https://example.invalid/rest/transactions/abc');
      assert.equal(options.redirect, 'error');
      return new Response('{"ok":true}');
    };
    assert.deepEqual(await getJson(new URL('https://example.invalid/rest/'), '/transactions/abc'), {ok:true});
  } finally { global.fetch = original; }
});
test('a missing transaction is distinct from a service error', async () => {
  const original = global.fetch;
  try {
    global.fetch = async () => new Response('', {status:404});
    assert.equal(await getJson(new URL('https://example.invalid/rest'), '/x'), null);
    global.fetch = async () => new Response('', {status:403});
    await assert.rejects(getJson(new URL('https://example.invalid/rest'), '/x'), /REST HTTP 403/);
  } finally { global.fetch = original; }
});
test('response bytes are bounded', async () => {
  const original = global.fetch;
  try {
    global.fetch = async () => new Response('x'.repeat(2*1024*1024+1));
    await assert.rejects(getJson(new URL('https://example.invalid'), '/x'), /byte budget/);
  } finally { global.fetch = original; }
});
test('invalid token is rejected before loading backend dependencies', async () => {
  await assert.rejects(collect('../token'), /token ID/);
});
