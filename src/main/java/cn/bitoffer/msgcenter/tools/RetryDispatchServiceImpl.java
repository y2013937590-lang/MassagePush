package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class RetryDispatchServiceImpl implements RetryDispatchService {
    private static final long[] RETRY_BACKOFF_MILLIS = {
            30_000L, 60_000L, 120_000L, 240_000L, 480_000L
    };

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired
    private MessageMetrics messageMetrics;

    @Override
    public void handleFailure(SendMsgReq sendMsgReq, PushFailureType failureType, String reason) {
        MsgRecordModel msgRecord = msgRecordMapper.getMsgById(sendMsgReq.getMsgID());
        if (msgRecord == null) {
            log.error("处理失败重试时消息记录缺失，msgId={}, failureType={}", sendMsgReq.getMsgID(), failureType);
            messageMetrics.recordFailureDispatch(failureType, "dlt");
            sendMsgManager.sendToDlt(sendMsgReq, failureType, reason, 0);
            return;
        }

        msgRecordMapper.setStatus(sendMsgReq.getMsgID(), MsgStatus.Failed.getStatus());
        if (!isRetryable(failureType)) {
            // 内容错误/地址错误这类问题不会被重试修复，直接沉到 DLT 留待回放排查。
            messageMetrics.recordFailureDispatch(failureType, "dlt");
            sendMsgManager.sendToDlt(sendMsgReq, failureType, reason, msgRecord.getRetryCount());
            return;
        }

        if (msgRecord.getRetryCount() >= sendMsgConf.getMaxRetryCount()) {
            log.info("消息{}已达到最大重试次数，failureType={}", sendMsgReq.getMsgID(), failureType);
            messageMetrics.recordFailureDispatch(failureType, "dlt");
            sendMsgManager.sendToDlt(sendMsgReq, failureType, reason, msgRecord.getRetryCount());
            messageMetrics.recordFailureDispatch(failureType, "dlt");
            return;
        }

        int newRetryCount = msgRecord.getRetryCount() + 1;
        msgRecordMapper.incrementRetryCount(sendMsgReq.getMsgID(), newRetryCount);

        // 重试统一进入定时队列，既保留原始优先级，也能做指数退避。
        sendMsgReq.setSendTimestamp(System.currentTimeMillis() + computeBackoffMillis(newRetryCount));
        messageMetrics.recordFailureDispatch(failureType, "retry");
        sendMsgManager.sendToTimer(sendMsgReq);
    }

    private boolean isRetryable(PushFailureType failureType) {
        return failureType == PushFailureType.RATE_LIMITED
                || failureType == PushFailureType.TRANSIENT_ERROR;
    }

    private long computeBackoffMillis(int retryCount) {
        int index = Math.max(0, Math.min(retryCount - 1, RETRY_BACKOFF_MILLIS.length - 1));
        return RETRY_BACKOFF_MILLIS[index];
    }
}
