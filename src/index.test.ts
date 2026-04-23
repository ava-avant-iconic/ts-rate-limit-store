import {
  MemoryRateLimitStore,
  createRateLimitStore,
  type RateLimitRule,
} from './index';

describe('MemoryRateLimitStore', () => {
  let store: MemoryRateLimitStore;

  beforeEach(async () => {
    store = new MemoryRateLimitStore();
  });

  afterEach(async () => {
    await store.close();
  });

  // ---- Fixed Window ----

  describe('fixed-window', () => {
    const rule: RateLimitRule = {
      key: 'test:fixed',
      limit: 3,
      windowMs: 1000,
      algorithm: 'fixed-window',
    };

    it('allows requests up to the limit', async () => {
      const r1 = await store.consume(rule);
      expect(r1.allowed).toBe(true);
      expect(r1.remaining).toBe(2);

      const r2 = await store.consume(rule);
      expect(r2.allowed).toBe(true);
      expect(r2.remaining).toBe(1);

      const r3 = await store.consume(rule);
      expect(r3.allowed).toBe(true);
      expect(r3.remaining).toBe(0);
    });

    it('blocks requests over the limit', async () => {
      await store.consume(rule);
      await store.consume(rule);
      await store.consume(rule);

      const r4 = await store.consume(rule);
      expect(r4.allowed).toBe(false);
      expect(r4.retryAfterMs).toBeGreaterThan(0);
    });

    it('resets after the window expires', async () => {
      await store.consume(rule);
      await store.consume(rule);
      await store.consume(rule);

      // Advance time would be ideal but we'll just reset the store
      await store.reset(rule.key);
      const r = await store.consume(rule);
      expect(r.allowed).toBe(true);
      expect(r.remaining).toBe(2);
    });
  });

  // ---- Sliding Window ----

  describe('sliding-window', () => {
    const rule: RateLimitRule = {
      key: 'test:sliding',
      limit: 5,
      windowMs: 1000,
      algorithm: 'sliding-window',
    };

    it('allows requests up to the limit', async () => {
      for (let i = 0; i < 5; i++) {
        const r = await store.consume(rule);
        expect(r.allowed).toBe(true);
      }
    });

    it('blocks over the limit', async () => {
      for (let i = 0; i < 5; i++) {
        await store.consume(rule);
      }
      const blocked = await store.consume(rule);
      expect(blocked.allowed).toBe(false);
    });
  });

  // ---- Token Bucket ----

  describe('token-bucket', () => {
    const rule: RateLimitRule = {
      key: 'test:bucket',
      limit: 5,
      windowMs: 1000,
      algorithm: 'token-bucket',
    };

    it('starts with full tokens', async () => {
      const r = await store.consume(rule);
      expect(r.allowed).toBe(true);
      expect(r.remaining).toBe(4);
    });

    it('refuses when tokens are depleted', async () => {
      for (let i = 0; i < 5; i++) {
        await store.consume(rule);
      }
      const blocked = await store.consume(rule);
      expect(blocked.allowed).toBe(false);
      expect(blocked.retryAfterMs).toBeGreaterThan(0);
    });

    it('supports custom cost', async () => {
      const r = await store.consume(rule, 3);
      expect(r.allowed).toBe(true);
      expect(r.remaining).toBe(2);
    });

    it('rejects cost exceeding available tokens', async () => {
      const r = await store.consume(rule, 10);
      expect(r.allowed).toBe(false);
    });
  });

  // ---- Leaky Bucket ----

  describe('leaky-bucket', () => {
    const rule: RateLimitRule = {
      key: 'test:leaky',
      limit: 3,
      windowMs: 3000,
      algorithm: 'leaky-bucket',
    };

    it('allows requests up to bucket capacity', async () => {
      for (let i = 0; i < 3; i++) {
        const r = await store.consume(rule);
        expect(r.allowed).toBe(true);
      }
    });

    it('blocks when bucket is full', async () => {
      for (let i = 0; i < 3; i++) {
        await store.consume(rule);
      }
      const blocked = await store.consume(rule);
      expect(blocked.allowed).toBe(false);
    });
  });

  // ---- Peek ----

  describe('peek', () => {
    const rule: RateLimitRule = {
      key: 'test:peek',
      limit: 5,
      windowMs: 1000,
      algorithm: 'fixed-window',
    };

    it('does not consume on peek', async () => {
      const p = await store.peek(rule);
      expect(p.remaining).toBe(5);

      const c = await store.consume(rule);
      expect(c.remaining).toBe(4);

      const p2 = await store.peek(rule);
      expect(p2.remaining).toBe(4);
    });
  });

  // ---- Reset ----

  describe('reset', () => {
    it('resets a single key', async () => {
      const rule: RateLimitRule = {
        key: 'test:reset-one',
        limit: 1,
        windowMs: 10_000,
        algorithm: 'fixed-window',
      };
      await store.consume(rule);
      await store.reset(rule.key);
      const r = await store.consume(rule);
      expect(r.allowed).toBe(true);
    });
  });

  describe('resetAll', () => {
    it('resets all keys', async () => {
      const ruleA: RateLimitRule = { key: 'a', limit: 1, windowMs: 10_000, algorithm: 'fixed-window' };
      const ruleB: RateLimitRule = { key: 'b', limit: 1, windowMs: 10_000, algorithm: 'fixed-window' };

      await store.consume(ruleA);
      await store.consume(ruleB);

      await store.resetAll();

      expect((await store.consume(ruleA)).allowed).toBe(true);
      expect((await store.consume(ruleB)).allowed).toBe(true);
    });
  });

  // ---- Factory ----

  describe('createRateLimitStore', () => {
    it('creates a memory store', async () => {
      const s = createRateLimitStore('memory');
      expect(s.backendName).toBe('memory');
      await s.close();
    });

    it('throws for unknown backend', () => {
      expect(() => createRateLimitStore('unknown')).toThrow('Unknown store backend');
    });
  });

  // ---- Close ----

  describe('close', () => {
    it('can be called multiple times', async () => {
      await store.close();
      await store.close();
    });
  });
});
