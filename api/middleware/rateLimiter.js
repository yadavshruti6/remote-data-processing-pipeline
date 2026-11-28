const { getRedisClient } = require('../../shared/awsClients');
const config = require('../../shared/config');

/**
 * Sliding/Fixed Window Counter Rate Limiter via Redis
 * Provides distributed rate limiting across API replicas.
 */
function createRateLimiter(options = {}) {
  const windowSeconds = options.windowSeconds || config.rateLimit.windowSeconds;
  const maxRequests = options.maxRequests || config.rateLimit.maxRequests;
  const redis = getRedisClient();

  return async function rateLimiterMiddleware(req, res, next) {
    try {
      // Determine client identifier (IP address or API key/header)
      const clientIp = req.headers['x-forwarded-for'] || req.socket.remoteAddress || '127.0.0.1';
      const key = `ratelimit:${clientIp}`;

      // Increment request count in Redis atomically
      const current = await redis.incr(key);

      // On first request, set the expiration window
      if (current === 1) {
        await redis.expire(key, windowSeconds);
      }

      const ttl = await redis.ttl(key);

      // Set rate limit headers for visibility
      res.setHeader('X-RateLimit-Limit', maxRequests);
      res.setHeader('X-RateLimit-Remaining', Math.max(0, maxRequests - current));
      res.setHeader('X-RateLimit-Reset', ttl > 0 ? ttl : windowSeconds);

      if (current > maxRequests) {
        return res.status(429).json({
          status: 'error',
          statusCode: 429,
          error: 'Too Many Requests',
          message: `Rate limit of ${maxRequests} requests per ${windowSeconds}s exceeded. Please retry after ${ttl} seconds.`,
          retryAfterSeconds: ttl
        });
      }

      next();
    } catch (err) {
      // Fail-open strategy if Redis encounters a temporary glitch so healthy API traffic isn't blocked
      console.warn(`[RateLimiter Warning] Redis check failed: ${err.message}. Failing open.`);
      next();
    }
  };
}

module.exports = {
  createRateLimiter,
};
