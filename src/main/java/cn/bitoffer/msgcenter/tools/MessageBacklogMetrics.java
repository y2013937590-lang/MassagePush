package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@Slf4j
public class MessageBacklogMetrics {
    private final AtomicInteger lowPending = new AtomicInteger();
    private final AtomicInteger middlePending = new AtomicInteger();
    private final AtomicInteger highPending = new AtomicInteger();
    private final AtomicInteger retryPending = new AtomicInteger();
    private final AtomicInteger timerPending = new AtomicInteger();
    private final AtomicInteger timerReady = new AtomicInteger();

    @Autowired
    private MsgQueueMapper msgQueueMapper;

    @Autowired
    private MsgQueueTimerMapper msgQueueTimerMapper;

    public MessageBacklogMetrics(MeterRegistry meterRegistry) {
        registerQueueGauge(meterRegistry, "low", lowPending);
        registerQueueGauge(meterRegistry, "middle", middlePending);
        registerQueueGauge(meterRegistry, "high", highPending);
        registerQueueGauge(meterRegistry, "retry", retryPending);
        registerQueueGauge(meterRegistry, "timer", timerPending);
        Gauge.builder("msgcenter_timer_ready_backlog", timerReady, AtomicInteger::get)
                .description("Timer messages already due but still pending dispatch")
                .register(meterRegistry);
    }

    @PostConstruct
    public void init() {
        refresh();
    }

    @Scheduled(fixedDelayString = "${management.metrics.msgcenter.refresh-interval-ms:15000}")
    public void refresh() {
        try {
            // 采样结果先落到内存，避免每次 Prometheus 抓取都直接打到业务库。
            lowPending.set(countQueuePending(PriorityEnum.PRIORITY_LOW.getPriorty()));
            middlePending.set(countQueuePending(PriorityEnum.PRIORITY_MIDDLE.getPriorty()));
            highPending.set(countQueuePending(PriorityEnum.PRIORITY_HIGH.getPriorty()));
            retryPending.set(countQueuePending(PriorityEnum.PRIORITY_RETRY.getPriorty()));
            timerPending.set(msgQueueTimerMapper.countByStatus(MsgStatus.Pending.getStatus()));
            timerReady.set(msgQueueTimerMapper.countReadyByStatus(MsgStatus.Pending.getStatus(), System.currentTimeMillis()));
        } catch (Exception e) {
            log.warn("刷新消息积压监控失败", e);
        }
    }

    private int countQueuePending(int priority) {
        String tableName = Constants.TableNamePre_MsgQueue + PriorityEnum.getPriorityStr(priority);
        return msgQueueMapper.countByStatus(tableName, MsgStatus.Pending.getStatus());
    }

    private void registerQueueGauge(MeterRegistry meterRegistry, String queue, AtomicInteger valueHolder) {
        Gauge.builder("msgcenter_queue_backlog", valueHolder, AtomicInteger::get)
                .description("Pending messages grouped by queue")
                .tag("queue", queue)
                .register(meterRegistry);
    }
}
