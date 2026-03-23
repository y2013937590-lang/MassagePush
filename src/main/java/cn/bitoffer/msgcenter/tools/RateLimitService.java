package cn.bitoffer.msgcenter.tools;

public interface RateLimitService {

    RateLimitResult tryAcquire(String sourceId, int channel, boolean isTimerMsg);
}
