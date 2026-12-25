import test from 'node:test';
import assert from 'node:assert/strict';
import { parseBybitCandles } from '../index.js';

test('parseBybitCandles sorts Bybit reverse-ordered rows oldest first', () => {
  const payload = { result: { list: [
    ['1700000060000', '11', '13', '10', '12', '100', '1200'],
    ['1700000000000', '10', '12', '9', '11', '90', '990'],
  ] } };
  const candles = parseBybitCandles(payload, 60_000);
  assert.equal(candles.length, 2);
  assert.equal(candles[0].startTime, 1_700_000_000_000);
  assert.equal(candles[0].closeTime, 1_700_000_060_000);
  assert.equal(candles[0].open, 10);
  assert.equal(candles[1].close, 12);
});

test('parseBybitCandles rejects unexpected payloads', () => {
  assert.throws(() => parseBybitCandles({}, 60_000), /unexpected candle response/i);
});
