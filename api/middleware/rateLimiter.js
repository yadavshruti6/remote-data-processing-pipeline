const { getRedisClient } = require('../../shared/awsClients');
const config = require('../../shared/config');

/**
 * Fixed-window counter rate limiter via Redis.
 *
 * Atomicity: INCR + EXPIRE + TTL run as a single Lua script, so a crash
 * between commands can never leave a key without a TTL (which would
 * rate-limit that client forever). One round-trip per request instead
 * of three.
 *
 * Client key: `req.ip`. Express only honours X-Forwarded-For when
 * `trust proxy` is enabled (see config.trustProxy), so without a trusted
 * proxy a client cannot mint fresh buckets by spoofing that header.
 *
 * Fail-open: if Redis is down, requests are allowed through (availability
 * over strict limiting) — but the failure is logged at ERROR level and
 * surfaced by /health, instead of silently disabling the only abuse
 * protection. See README "Known limitations".
 */
const RATE_LIMIT_LUA = `
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
  return {current, tonumber(ARGV[1])}
end
return {current, redis.call('TTL', KEYS[1])}
`;

function createRateLimiter(options = {}) {
  const windowSeconds = options.windowSeconds || config.rateLimit.windowSeconds;
  const maxRequests = options.maxRequests || config.rateLimit.maxRequests;
  const redis = getRedisClient();

  return async function rateLimiterMiddleware(req, res, next) {
    try {
      const clientIp = req.ip || req.socket.remoteAddress || '127.0.0.1';
      const key = `ratelimit:${clientIp}`;

      const [current, ttl] = await redis.eval(RATE_LIMIT_LUA, 1, key, windowSeconds);
      const remainingTtl = ttl > 0 ? ttl : windowSeconds;

      // Set rate limit headers for visibility
      res.setHeader('X-RateLimit-Limit', maxRequests);
      res.setHeader('X-RateLimit-Remaining', Math.max(0, maxRequests - current));
      res.setHeader('X-RateLimit-Reset', remainingTtl);

      if (current > maxRequests) {
        return res.status(429).json({
          success: false,
          error: 'TooManyRequests',
          message: `Rate limit of ${maxRequests} requests per ${windowSeconds}s exceeded. Please retry after ${remainingTtl} seconds.`,
          retryAfterSeconds: remainingTtl,
        });
      }

      return next();
    } catch (err) {
      // Fail-open so healthy API traffic isn't blocked by a Redis blip —
      // but loud about it: this means rate limiting is currently OFF.
      console.error(`[RateLimiter] Redis check failed: ${err.message}. Failing open (rate limiting disabled).`);
      return next();
    }
  };
}

module.exports = {
  createRateLimiter,
};
