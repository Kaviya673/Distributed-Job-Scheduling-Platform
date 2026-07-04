/**
 * Pure, unit-testable retry delay calculators.
 * attempt is 1-indexed (this is the attempt that just failed).
 */
function computeDelayMs(policy, attempt) {
  const { strategy, base_delay_ms, max_delay_ms } = policy;
  let delay;
  switch (strategy) {
    case 'fixed':
      delay = base_delay_ms;
      break;
    case 'linear':
      delay = base_delay_ms * attempt;
      break;
    case 'exponential':
      delay = base_delay_ms * Math.pow(2, attempt - 1);
      break;
    default:
      throw new Error(`Unknown retry strategy: ${strategy}`);
  }
  return Math.min(delay, max_delay_ms);
}

function shouldRetry(policy, attemptCount) {
  return attemptCount < policy.max_retries;
}

module.exports = { computeDelayMs, shouldRetry };
