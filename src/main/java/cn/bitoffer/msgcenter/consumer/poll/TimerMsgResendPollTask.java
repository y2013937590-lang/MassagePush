package cn.bitoffer.msgcenter.consumer.poll;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TimerMsgResendPollTask {

    @Autowired
    MsgQueueTimerMapper msgQueueTimerMapper;


    @Autowired
    SendMsgManager sendMsgManager;

    @Autowired
    SendMsgConf sendMsgConf;

    @Autowired
    MsgRecordService msgRecordService;

    @Autowired
    TemplateService templateService;

    @Async("timerMsgPoll")
    public void asyncHandleMsg(String  reqStr) {
        SendMsgReq sendMsgReq = JSONUtil.parseObject(reqStr,SendMsgReq.class);
        if (sendMsgReq == null){
            log.error("定时消息解析失败，req={}", reqStr);
            return;
        }

        MsgStatus timerMsgStatus = MsgStatus.Pending;
        MsgStatus recordStatus = null;

        TemplateModel tp = templateService.getTemplateWithCache(sendMsgReq.getTemplateId());
        if(tp == null || tp.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()){
            log.error("定时消息模板不可用，msgId={}, templateId={}", sendMsgReq.getMsgID(), sendMsgReq.getTemplateId());
            timerMsgStatus = MsgStatus.Failed;
            if (tp != null) {
                recordStatus = MsgStatus.Failed;
            }
        } else if (dispatchWithRetry(sendMsgReq)) {
            // 定时队列只负责“按时转发”，真正发信结果仍由后续 MQ/MySQL 消费链路更新。
            timerMsgStatus = MsgStatus.Succeed;
            recordStatus = MsgStatus.Pending;
        } else {
            // 这里保留 Pending，依赖后续对账和补偿重新拉起，避免错误地把失败转发标成成功。
            log.error("定时消息转发失败，msgId={}, 将恢复为Pending等待下次补偿", sendMsgReq.getMsgID());
        }

        if (recordStatus != null) {
            msgRecordService.createOrUpdateMsgRecord(sendMsgReq.getMsgID(),sendMsgReq,tp,recordStatus);
        }

        msgQueueTimerMapper.setStatus(sendMsgReq.getMsgID(), timerMsgStatus.getStatus());
    }

    private boolean dispatchWithRetry(SendMsgReq sendMsgReq) {
        try {
            dispatch(sendMsgReq);
            return true;
        } catch (Exception firstException) {
            // 这里仅做一次快速兜底，避免 Redis/DB/Kafka 的瞬时抖动直接吞掉定时触发。
            log.warn("定时消息首次转发失败，msgId={}, retrying once", sendMsgReq.getMsgID(), firstException);
            try {
                dispatch(sendMsgReq);
                return true;
            } catch (Exception secondException) {
                log.error("定时消息重试转发仍失败，msgId={}", sendMsgReq.getMsgID(), secondException);
                return false;
            }
        }
    }

    private void dispatch(SendMsgReq sendMsgReq) {
        if(sendMsgConf.isMysqlAsMq()){
            sendMsgManager.sendToMysql(sendMsgReq);
            return;
        }
        sendMsgManager.sendToMq(sendMsgReq);
    }
}
