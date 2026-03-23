package cn.bitoffer.msgcenter.exception;

public class RateLimitException extends BusinessException {
    private final long retryAfterMillis;

    public RateLimitException(long retryAfterMillis) {
        super(ErrorCode.RateLimit_ERROR, "请求频繁，限流了，请稍后重试");
        this.retryAfterMillis = Math.max(retryAfterMillis, 1L);
    }

    public long getRetryAfterMillis() {
        return retryAfterMillis;
    }
}
