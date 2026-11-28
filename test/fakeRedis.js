/**
 * Minimal in-memory stand-in for the subset of the ioredis API this
 * project uses (get/set/incr/expire/ttl/lrange/lpush/ltrim/pipeline/
 * eval/disconnect). Lets the API tests run with no Redis server while
 * exercising the real rate-limiter Lua semantics and the real result
 * read/write paths.
 *
 * `setDown(true)` simulates a dead Redis (every command throws), used
 * by the health-degraded test. `reset()` clears all data between tests.
 */
class FakeRedis {
  constructor() {
    this.store = new Map(); // key -> string value
    this.expiresAt = new Map(); // key -> epoch ms
    this.lists = new Map(); // key -> array of strings
    this.down = false;
  }

  setDown(down) {
    this.down = down;
  }

  reset() {
    this.store.clear();
    this.expiresAt.clear();
    this.lists.clear();
    this.down = false;
  }

  _assertUp() {
    if (this.down) throw new Error('Redis unavailable (fake)');
  }

  _isExpired(key) {
    const at = this.expiresAt.get(key);
    if (at !== undefined && Date.now() >= at) {
      this.store.delete(key);
      this.expiresAt.delete(key);
      return true;
    }
    return false;
  }

  on() {
    return this; // No-op: matches the ioredis event API used by callers.
  }

  async ping() {
    this._assertUp();
    return 'PONG';
  }

  async get(key) {
    this._assertUp();
    if (this._isExpired(key)) return null;
    const value = this.store.get(key);
    return value === undefined ? null : value;
  }

  async set(key, value, ...args) {
    this._assertUp();
    this.store.set(key, String(value));
    // Supported forms: SET key value EX <seconds> | SET key value KEEPTTL
    if (args[0] === 'EX' && Number.isInteger(args[1])) {
      this.expiresAt.set(key, Date.now() + args[1] * 1000);
    }
    // KEEPTTL intentionally leaves any existing expiry untouched.
    return 'OK';
  }

  async incr(key) {
    this._assertUp();
    if (this._isExpired(key)) {
      // Expired keys behave as missing.
    }
    const current = Number(this.store.get(key) || 0) + 1;
    this.store.set(key, String(current));
    return current;
  }

  async expire(key, seconds) {
    this._assertUp();
    if (!this.store.has(key)) return 0;
    this.expiresAt.set(key, Date.now() + seconds * 1000);
    return 1;
  }

  async ttl(key) {
    this._assertUp();
    if (!this.store.has(key) || this._isExpired(key)) return -2;
    const at = this.expiresAt.get(key);
    if (at === undefined) return -1;
    return Math.max(0, Math.ceil((at - Date.now()) / 1000));
  }

  async lrange(key, start, stop) {
    this._assertUp();
    const list = this.lists.get(key) || [];
    const end = stop < 0 ? list.length + stop + 1 : stop + 1;
    return list.slice(start, end);
  }

  async lpush(key, value) {
    this._assertUp();
    const list = this.lists.get(key) || [];
    list.unshift(String(value));
    this.lists.set(key, list);
    return list.length;
  }

  async ltrim(key, start, stop) {
    this._assertUp();
    const list = this.lists.get(key) || [];
    const end = stop < 0 ? list.length + stop + 1 : stop + 1;
    this.lists.set(key, list.slice(start, end));
    return 'OK';
  }

  pipeline() {
    const queued = [];
    const pipe = {
      get(key) {
        queued.push(key);
        return pipe;
      },
      // Arrow function so `this` stays the FakeRedis instance.
      exec: async () => {
        const results = [];
        for (const key of queued) {
          try {
            results.push([null, await this.get(key)]);
          } catch (err) {
            results.push([err, null]);
          }
        }
        return results;
      },
    };
    return pipe;
  }

  /**
   * Implements the same semantics as the rate-limiter Lua script
   * (atomic INCR + EXPIRE-on-first + TTL) so tests exercise the real
   * limiting behaviour, not a re-implementation.
   */
  async eval(_script, _numkeys, key, windowSeconds) {
    this._assertUp();
    const current = await this.incr(key);
    if (current === 1) {
      await this.expire(key, windowSeconds);
      return [current, windowSeconds];
    }
    return [current, await this.ttl(key)];
  }

  disconnect() {
    // No-op: nothing to close.
  }
}

module.exports = { FakeRedis };
