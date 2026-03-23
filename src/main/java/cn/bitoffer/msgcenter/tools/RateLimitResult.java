package cn.bitoffer.msgcenter.tools;

public class RateLimitResult {
    private final boolean allowed;
    private final long retryAfterMillis;

    private RateLimitResult(boolean allowed, long retryAfterMillis) {
        this.allowed = allowed;
        this.retryAfterMillis = retryAfterMillis;
    }

    public static RateLimitResult allowed() {
        return new RateLimitResult(true, 0L);
    }

    public static RateLimitResult rejected(long retryAfterMillis) {
        return new RateLimitResult(false, Math.max(retryAfterMillis, 1L));
    }

    public boolean isAllowed() {
        return allowed;
    }

    public long getRetryAfterMillis() {
        return retryAfterMillis;
    }
}
