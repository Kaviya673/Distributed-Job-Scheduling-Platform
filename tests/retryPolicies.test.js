const { computeDelayMs, shouldRetry } = require('../src/retryPolicies');

test('fixed strategy always returns base_delay_ms', () => {
  const policy = { strategy: 'fixed', base_delay_ms: 5000, max_delay_ms: 60000 };
  expect(computeDelayMs(policy, 1)).toBe(5000);
  expect(computeDelayMs(policy, 4)).toBe(5000);
});

test('linear strategy scales delay by attempt number', () => {
  const policy = { strategy: 'linear', base_delay_ms: 1000, max_delay_ms: 60000 };
  expect(computeDelayMs(policy, 1)).toBe(1000);
  expect(computeDelayMs(policy, 3)).toBe(3000);
});

test('exponential strategy doubles delay each attempt', () => {
  const policy = { strategy: 'exponential', base_delay_ms: 1000, max_delay_ms: 60000 };
  expect(computeDelayMs(policy, 1)).toBe(1000);
  expect(computeDelayMs(policy, 2)).toBe(2000);
  expect(computeDelayMs(policy, 3)).toBe(4000);
  expect(computeDelayMs(policy, 4)).toBe(8000);
});

test('delay is capped at max_delay_ms', () => {
  const policy = { strategy: 'exponential', base_delay_ms: 1000, max_delay_ms: 5000 };
  expect(computeDelayMs(policy, 10)).toBe(5000);
});

test('shouldRetry respects max_retries', () => {
  const policy = { max_retries: 3 };
  expect(shouldRetry(policy, 2)).toBe(true);
  expect(shouldRetry(policy, 3)).toBe(false);
});
