package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.MsgQueueModel;
import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import cn.bitoffer.msgcenter.model.dto.DltMsgReq;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.redis.TimerMsgCache;
import cn.bitoffer.msgcenter.tools.DltMessageService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@Slf4j
public class SendMsgManagerImpl implements SendMsgManager{

    @Autowired
    MsgQueueMapper msgQueueMapper;

    @Autowired
    MsgQueueTimerMapper msgQueueTimerMapper;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    TimerMsgCache timerMsgCache;

    @Autowired
    DltMessageService dltMessageService;

    @Override
    public String sendToMysql(SendMsgReq sendMsgReq) {
        // 1. 生成消息 Id; msgId
        MsgQueueModel newMsgModel = new MsgQueueModel();
        if(StringUtils.isEmpty(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(UUID.randomUUID().toString());
        }

        // 2.构建 Mysql 中转消息模型 MsgQueueModel
        newMsgModel.setMsgId(sendMsgReq.getMsgID());
        newMsgModel.setSubject(sendMsgReq.getSubject());
        newMsgModel.setTo(sendMsgReq.getTo());
        newMsgModel.setPriority(sendMsgReq.getPriority());
        newMsgModel.setTemplateId(sendMsgReq.getTemplateId());
        newMsgModel.setTemplateData(JSONUtil.toJsonString(sendMsgReq.getTemplateData()));
        newMsgModel.setSendTimestamp(sendMsgReq.getSendTimestamp());
        newMsgModel.setStatus(MsgStatus.Pending.getStatus());

        // 3.根据优先级确定要存入的表的表名    low|middle|high|retry
        String tableName = Constants.TableNamePre_MsgQueue+ PriorityEnum.getPriorityStr(sendMsgReq.getPriority());

        MsgQueueModel existedMsg = msgQueueMapper.getMsgById(tableName, sendMsgReq.getMsgID());
        if (existedMsg != null) {
            if (existedMsg.getStatus() != MsgStatus.Succeed.getStatus()) {
                // 定时重试沿用原 msgId 时，直接复活原队列记录，避免唯一键冲突。
                msgQueueMapper.setStatus(tableName, sendMsgReq.getMsgID(), MsgStatus.Pending.getStatus());
            }
            return sendMsgReq.getMsgID();
        }

        // 4.存入数据库
        try{
            msgQueueMapper.save(tableName,newMsgModel);
        }catch (Exception e){
            log.error("存储优先级消息失败 msgid:"+newMsgModel.getMsgId());
        }

        // 返回消息 id
        return  sendMsgReq.getMsgID();
    }

    @Override
    public String sendToMq(SendMsgReq sendMsgReq) {
        // 1. 生成 MsgID
        if(StringUtils.isEmpty(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(UUID.randomUUID().toString());
        }

        // 2. 序列化请求为 一条 String 消息
        String mqData = JSONUtil.toJsonString(sendMsgReq);

        // 3.根据消息优先级，确定要投递的 Topic    low-topic|middel-topic|high-topic
        String topic =PriorityEnum.getPriorityStr(sendMsgReq.getPriority())+Constants.Topic_Tail_MsgQueue;

        //4. 发送消息到消息队列中转
        kafkaTemplate.send(topic,mqData);

        // 5. 返回消息Id
        return  sendMsgReq.getMsgID();
    }

    @Override
    public String sendToTimer(SendMsgReq sendMsgReq) {
        // 生成消息 ID
        String msgId = sendMsgReq.getMsgID();
        if (StringUtils.isEmpty(msgId)) {
            msgId = UUID.randomUUID().toString();
        }
        sendMsgReq.setMsgID(msgId);

        //序列化整个请求为 String
        String mqData = JSONUtil.toJsonString(sendMsgReq);

        // 构建MsgQueueTimerModel，数据库存入的参数模型
        MsgQueueTimerModel newMsgModel = new MsgQueueTimerModel();
        newMsgModel.setMsgId(msgId);
        newMsgModel.setReq(mqData);
        newMsgModel.setSendTimestamp(sendMsgReq.getSendTimestamp());
        newMsgModel.setStatus(MsgStatus.Pending.getStatus());

        MsgQueueTimerModel existedTimerMsg = msgQueueTimerMapper.getByMsgId(msgId);
        if (existedTimerMsg == null) {
            msgQueueTimerMapper.save(newMsgModel);
        } else {
            msgQueueTimerMapper.updateRetryInfo(
                    msgId,
                    mqData,
                    newMsgModel.getSendTimestamp(),
                    MsgStatus.Pending.getStatus()
            );
        }

        // 时间点，存入 ZSET；
        timerMsgCache.cacheSaveMsgTimePoint(newMsgModel.getSendTimestamp());

        return msgId;
    }

    @Override
    public void sendToDlt(SendMsgReq sendMsgReq, PushFailureType failureType, String reason, int retryCount) {
        DltMsgReq dltMsgReq = new DltMsgReq();
        dltMsgReq.setRequest(sendMsgReq);
        dltMsgReq.setFailureType(failureType);
        dltMsgReq.setReason(reason);
        dltMsgReq.setRetryCount(retryCount);
        dltMsgReq.setCreatedAt(System.currentTimeMillis());
        dltMessageService.save(dltMsgReq);
        kafkaTemplate.send("dlt-topic", JSONUtil.toJsonString(dltMsgReq));
    }

}
