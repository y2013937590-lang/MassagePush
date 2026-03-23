package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.exception.PushFailureType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class MessageMetrics {

    @Autowired
    private MeterRegistry meterRegistry;

    public void recordPushResult(int channel, boolean success) {
        Counter.builder("msgcenter_push_total")
                .description("Message push attempts by downstream channel")
                .tag("channel", String.valueOf(channel))
                .tag("result", success ? "success" : "failure")
                .register(meterRegistry)
                .increment();
    }

    public void recordRateLimited(int channel, boolean timerMsg) {
        Counter.builder("msgcenter_rate_limit_total")
                .description("Rate limit hits before downstream push")
                .tag("channel", String.valueOf(channel))
                .tag("timer", String.valueOf(timerMsg))
                .register(meterRegistry)
                .increment();
    }

    public void recordFailureDispatch(PushFailureType failureType, String action) {
        Counter.builder("msgcenter_failure_dispatch_total")
                .description("Failure dispatch actions after push failure")
                .tag("failure_type", failureType.name())
                .tag("action", action)
                .register(meterRegistry)
                .increment();
    }
}
