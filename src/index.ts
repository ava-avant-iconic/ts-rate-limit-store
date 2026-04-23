// ts-rate-limit-store — Pluggable rate limit state store for TypeScript

// ---------------------------------------------------------------------------
// Core Types
// ---------------------------------------------------------------------------

/** Algorithm type that the store can track state for */
export type RateLimitAlgorithm = 'fixed-window' | 'sliding-window' | 'token-bucket' | 'leaky-bucket';

/** Result of a rate limit check */
export interface RateLimitResult {
  /** Whether the request is allowed */
  allowed: boolean;
  /** Number of remaining requests in the current window / tokens in bucket */
  remaining: number;
  /** When the limit will reset (ms since epoch), or -1 if N/A */
  resetAt: number;
  /** Retry-after hint in ms (0 if allowed) */
  retryAfterMs: number;
}

/** Configuration for a single rate limit rule */
export interface RateLimitRule {
  /** Unique key identifying this rule (e.g. "api:ip:1.2.3.4") */
  key: string;
  /** Maximum number of requests / tokens */
  limit: number;
  /** Window duration in ms (for windowed algorithms) */
  windowMs: number;
  /** Algorithm to use */
  algorithm: RateLimitAlgorithm;
}

/** Minimal store interface — implement this to add a new backend */
export interface RateLimitStore {
  /** Human-readable name of the store backend */
  readonly backendName: string;

  /**
   * Atomically increment the counter for a key and return the rate limit result.
   * The store MUST handle atomicity internally (e.g. via Redis MULTI, SQLite
   * transaction, or in-process lock).
   *
   * @param rule  - The rate limit rule to evaluate
   * @param cost  - Number of tokens / requests to consume (default 1)
   */
  consume(rule: RateLimitRule, cost?: number): Promise<RateLimitResult>;

  /**
   * Peek at the current state without consuming anything.
   * Useful for dashboard / health-check endpoints.
   */
  peek(rule: RateLimitRule): Promise<RateLimitResult>;

  /** Reset a specific key */
  reset(key: string): Promise<void>;

  /** Reset all keys */
  resetAll(): Promise<void>;

  /** Graceful shutdown — flush buffers, close connections */
  close(): Promise<void>;
}

// ---------------------------------------------------------------------------
// In-Memory Backend (built-in, zero dependencies)
// ---------------------------------------------------------------------------

interface WindowEntry {
  count: number;
  windowStart: number;
}

interface BucketEntry {
  tokens: number;
  lastRefill: number;
}

export class MemoryRateLimitStore implements RateLimitStore {
  public readonly backendName = 'memory';

  private readonly windows = new Map<string, WindowEntry>();
  private readonly buckets = new Map<string, BucketEntry>();
  private cleanupInterval: ReturnType<typeof setInterval> | null = null;

  constructor(cleanupIntervalMs: number = 60_000) {
    // Periodically evict expired entries
    this.cleanupInterval = setInterval(() => this.evict(), cleanupIntervalMs);
    // Allow the Node.js process to exit even if the interval is running
    if (this.cleanupInterval && typeof this.cleanupInterval === 'object' && 'unref' in this.cleanupInterval) {
      this.cleanupInterval.unref();
    }
  }

  async consume(rule: RateLimitRule, cost: number = 1): Promise<RateLimitResult> {
    switch (rule.algorithm) {
      case 'fixed-window':
        return this.consumeFixedWindow(rule, cost);
      case 'sliding-window':
        return this.consumeSlidingWindow(rule, cost);
      case 'token-bucket':
        return this.consumeTokenBucket(rule, cost);
      case 'leaky-bucket':
        return this.consumeLeakyBucket(rule, cost);
      default:
        throw new Error(`Unsupported algorithm: ${(rule as RateLimitRule).algorithm}`);
    }
  }

  async peek(rule: RateLimitRule): Promise<RateLimitResult> {
    const now = Date.now();
    switch (rule.algorithm) {
      case 'fixed-window':
      case 'sliding-window': {
        const entry = this.windows.get(rule.key);
        if (!entry) {
          return { allowed: true, remaining: rule.limit, resetAt: now + rule.windowMs, retryAfterMs: 0 };
        }
        const elapsed = now - entry.windowStart;
        if (elapsed >= rule.windowMs) {
          return { allowed: true, remaining: rule.limit, resetAt: now + rule.windowMs, retryAfterMs: 0 };
        }
        const remaining = Math.max(0, rule.limit - entry.count);
        const resetAt = entry.windowStart + rule.windowMs;
        return { allowed: remaining > 0, remaining, resetAt, retryAfterMs: remaining > 0 ? 0 : resetAt - now };
      }
      case 'token-bucket': {
        const entry = this.buckets.get(rule.key);
        if (!entry) {
          return { allowed: true, remaining: rule.limit, resetAt: -1, retryAfterMs: 0 };
        }
        const tokens = this.refillTokens(entry, rule, now);
        return { allowed: tokens > 0, remaining: tokens, resetAt: -1, retryAfterMs: tokens > 0 ? 0 : this.msPerToken(rule) };
      }
      case 'leaky-bucket': {
        const entry = this.windows.get(rule.key);
        if (!entry) {
          return { allowed: true, remaining: rule.limit, resetAt: -1, retryAfterMs: 0 };
        }
        const leaked = Math.floor((now - entry.windowStart) / this.msPerToken(rule));
        const current = Math.max(0, entry.count - leaked);
        const remaining = Math.max(0, rule.limit - current);
        return { allowed: remaining > 0, remaining, resetAt: -1, retryAfterMs: remaining > 0 ? 0 : this.msPerToken(rule) };
      }
    }
  }

  async reset(key: string): Promise<void> {
    this.windows.delete(key);
    this.buckets.delete(key);
  }

  async resetAll(): Promise<void> {
    this.windows.clear();
    this.buckets.clear();
  }

  async close(): Promise<void> {
    if (this.cleanupInterval) {
      clearInterval(this.cleanupInterval);
      this.cleanupInterval = null;
    }
    await this.resetAll();
  }

  // --- Private helpers ---

  private consumeFixedWindow(rule: RateLimitRule, cost: number): RateLimitResult {
    const now = Date.now();
    let entry = this.windows.get(rule.key);
    if (!entry || (now - entry.windowStart) >= rule.windowMs) {
      entry = { count: 0, windowStart: now };
      this.windows.set(rule.key, entry);
    }
    const remaining = Math.max(0, rule.limit - entry.count);
    if (remaining < cost) {
      const resetAt = entry.windowStart + rule.windowMs;
      return { allowed: false, remaining: 0, resetAt, retryAfterMs: resetAt - now };
    }
    entry.count += cost;
    return { allowed: true, remaining: rule.limit - entry.count, resetAt: entry.windowStart + rule.windowMs, retryAfterMs: 0 };
  }

  private consumeSlidingWindow(rule: RateLimitRule, cost: number): RateLimitResult {
    // Sliding window: weight the previous window's count proportionally
    const now = Date.now();
    let entry = this.windows.get(rule.key);
    if (!entry || (now - entry.windowStart) >= rule.windowMs * 2) {
      entry = { count: 0, windowStart: now };
      this.windows.set(rule.key, entry);
    }

    const elapsed = now - entry.windowStart;
    let effectiveCount = entry.count;

    // If we're in the second half of a previous window, blend
    if (elapsed > rule.windowMs && elapsed < rule.windowMs * 2) {
      const overlapFraction = 1 - (elapsed - rule.windowMs) / rule.windowMs;
      effectiveCount = Math.ceil(entry.count * overlapFraction);
      // Reset window
      entry = { count: effectiveCount, windowStart: now - rule.windowMs };
      this.windows.set(rule.key, entry);
    } else if (elapsed >= rule.windowMs) {
      entry = { count: 0, windowStart: now };
      this.windows.set(rule.key, entry);
      effectiveCount = 0;
    }

    const remaining = Math.max(0, rule.limit - effectiveCount);
    if (remaining < cost) {
      const resetAt = entry.windowStart + rule.windowMs;
      return { allowed: false, remaining: 0, resetAt, retryAfterMs: resetAt - now };
    }
    entry.count += cost;
    return { allowed: true, remaining: rule.limit - entry.count, resetAt: entry.windowStart + rule.windowMs, retryAfterMs: 0 };
  }

  private consumeTokenBucket(rule: RateLimitRule, cost: number): RateLimitResult {
    const now = Date.now();
    let entry = this.buckets.get(rule.key);
    if (!entry) {
      entry = { tokens: rule.limit, lastRefill: now };
      this.buckets.set(rule.key, entry);
    }
    const tokens = this.refillTokens(entry, rule, now);
    if (tokens < cost) {
      const deficit = cost - tokens;
      const waitMs = Math.ceil(deficit * this.msPerToken(rule));
      return { allowed: false, remaining: tokens, resetAt: -1, retryAfterMs: waitMs };
    }
    entry.tokens = tokens - cost;
    entry.lastRefill = now;
    return { allowed: true, remaining: entry.tokens, resetAt: -1, retryAfterMs: 0 };
  }

  private consumeLeakyBucket(rule: RateLimitRule, cost: number): RateLimitResult {
    const now = Date.now();
    let entry = this.windows.get(rule.key);
    if (!entry) {
      entry = { count: 0, windowStart: now };
      this.windows.set(rule.key, entry);
    }
    // Drain leaked tokens
    const leaked = Math.floor((now - entry.windowStart) / this.msPerToken(rule));
    entry.count = Math.max(0, entry.count - leaked);
    entry.windowStart += leaked * this.msPerToken(rule);

    const remaining = rule.limit - entry.count;
    if (remaining < cost) {
      return { allowed: false, remaining: 0, resetAt: -1, retryAfterMs: Math.ceil((cost - remaining) * this.msPerToken(rule)) };
    }
    entry.count += cost;
    return { allowed: true, remaining: rule.limit - entry.count, resetAt: -1, retryAfterMs: 0 };
  }

  private refillTokens(entry: BucketEntry, rule: RateLimitRule, now: number): number {
    const elapsed = now - entry.lastRefill;
    const refillRate = rule.limit / rule.windowMs; // tokens per ms
    const refilled = Math.floor(elapsed * refillRate);
    const maxTokens = rule.limit;
    const newTokens = Math.min(maxTokens, entry.tokens + refilled);
    return newTokens;
  }

  private msPerToken(rule: RateLimitRule): number {
    return Math.max(1, Math.floor(rule.windowMs / rule.limit));
  }

  private evict(): void {
    const now = Date.now();
    for (const [key, entry] of this.windows) {
      if (now - entry.windowStart > 3_600_000) {
        this.windows.delete(key);
      }
    }
    for (const [key, entry] of this.buckets) {
      if (now - entry.lastRefill > 3_600_000) {
        this.buckets.delete(key);
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Store Builder (fluent API)
// ---------------------------------------------------------------------------

export interface StoreOptions {
  cleanupIntervalMs?: number;
}

/**
 * Build a RateLimitStore with a fluent API.
 *
 * @example
 * ```ts
 * const store = createRateLimitStore('memory', { cleanupIntervalMs: 30_000 });
 * const result = await store.consume({
 *   key: 'api:user:123',
 *   limit: 100,
 *   windowMs: 60_000,
 *   algorithm: 'sliding-window',
 * });
 * ```
 */
export function createRateLimitStore(
  backend: 'memory',
  options?: StoreOptions,
): MemoryRateLimitStore;

export function createRateLimitStore(
  backend: string,
  options?: StoreOptions,
): RateLimitStore;

export function createRateLimitStore(
  backend: string,
  options: StoreOptions = {},
): RateLimitStore {
  switch (backend) {
    case 'memory':
      return new MemoryRateLimitStore(options.cleanupIntervalMs);
    default:
      throw new Error(`Unknown store backend: "${backend}". Supported: memory`);
  }
}
