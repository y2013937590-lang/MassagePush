package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.exception.PushException;
import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.exception.RateLimitException;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MessageMetrics;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.tools.RateLimitResult;
import cn.bitoffer.msgcenter.tools.RateLimitService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
public class DealMsgManagerImpl implements DealMsgManager{

    public static Map<Integer, MsgPushService> channelStrategyMap = new HashMap<>();

    @Autowired
    MsgPushService emailServiceImpl;
    @Autowired
    MsgPushService larkServiceImpl;
    @Autowired
    MsgPushService SMSServiceImpl;

    // 初始化各种推送策略服务 Email|Lark|SMS
    @PostConstruct
    public void initChannelStrategyMap() {
        channelStrategyMap.put(ChannelEnum.Channel_EMAIL.getChannel(), emailServiceImpl);
        channelStrategyMap.put(ChannelEnum.Channel_LARK.getChannel(), larkServiceImpl);
        channelStrategyMap.put(ChannelEnum.Channel_SMS.getChannel(), SMSServiceImpl);
    }
    @Autowired
    TemplateService templateService;

    @Autowired
    MsgRecordService msgRecordService;

    @Autowired
    RateLimitService rateLimitService;

    @Autowired
    MessageMetrics messageMetrics;

    @Override
    public void DealOneMsg(SendMsgReq sendMsgReq) {

        // 1. 查找模板
        TemplateModel tp = templateService.GetTemplateWithCache(sendMsgReq.getTemplateId());
        if (tp == null) {
            throw new PushException(PushFailureType.CONTENT_ERROR, "template not found");
        }
        MsgRecordModel msgRecord = msgRecordService.GetOrCreateMsgRecord(
                sendMsgReq.getMsgID(),
                sendMsgReq,
                tp,
                MsgStatus.Pending
        );
        if (msgRecord == null) {
            log.error("消息记录不存在且创建失败，msgId={}", sendMsgReq.getMsgID());
            return;
        }
        if (msgRecord.getStatus() == MsgStatus.Succeed.getStatus()) {
            log.info("消息已成功发送，跳过重复投递，msgId={}", sendMsgReq.getMsgID());
            return;
        }
        // 只有把记录从 Pending 抢成 Processing 的线程，才能真正调用下游渠道。
        if (!msgRecordService.TryUpdateStatus(sendMsgReq.getMsgID(), MsgStatus.Pending, MsgStatus.Processiong)) {
            MsgRecordModel latestRecord = msgRecordService.GetMsgRecord(sendMsgReq.getMsgID());
            log.info("消息已被其他线程接管或等待重试，msgId={}, status={}",
                    sendMsgReq.getMsgID(),
                    latestRecord == null ? null : latestRecord.getStatus());
            return;
        }

        // 2.替换模板中的变量
        String msgContent = replaceStr(tp.getContent(),sendMsgReq.getTemplateData());

        // 3. 构建推送消息的基本参数
        ChannelMsgBase base = new ChannelMsgBase();
        base.setTo(sendMsgReq.getTo());
        base.setSubject(sendMsgReq.getSubject());
        base.setContent(msgContent);
        base.setPriority(sendMsgReq.getPriority());
        base.setTemplateId(sendMsgReq.getTemplateId());
        base.setTemplateData(sendMsgReq.getTemplateData());

        // 4. 根据渠道，获取具体的推送策略 Email|Lark|SMS
        MsgPushService msgService = channelStrategyMap.get(tp.getChannel());
        if (msgService == null) {
            throw new PushException(PushFailureType.CONTENT_ERROR, "channel service not found");
        }

        // 5. 真正发送前再做限流，保证保护的是下游渠道而不是入站接口。
        RateLimitResult rateLimitResult = rateLimitService.tryAcquire(
                tp.getSourceId(),
                tp.getChannel(),
                sendMsgReq.getSendTimestamp() != null
        );
        if (!rateLimitResult.isAllowed()) {
            messageMetrics.recordRateLimited(tp.getChannel(), sendMsgReq.getSendTimestamp() != null);
            msgRecordService.UpdateStatus(sendMsgReq.getMsgID(), MsgStatus.Failed);
            throw new RateLimitException(rateLimitResult.getRetryAfterMillis());
        }

        try{
            // 6. 调用具体策略服务去推送消息
            msgService.pushMsg(base);
            msgRecordService.UpdateStatus(sendMsgReq.getMsgID(), MsgStatus.Succeed);
            messageMetrics.recordPushResult(tp.getChannel(), true);
        } catch (RuntimeException e) {
            // 这里记录的是“真正调用下游渠道”后的失败，不和模板/参数校验失败混在一起。
            msgRecordService.UpdateStatus(sendMsgReq.getMsgID(), MsgStatus.Failed);
            messageMetrics.recordPushResult(tp.getChannel(), false);
            throw e;
        }
    }

    private String replaceStr(String template,Map<String,String> paramsMap) {
        String remark = template;
        if (paramsMap == null || paramsMap.isEmpty()) {
            return remark;
        }
        for (Map.Entry<String, String> entry : paramsMap.entrySet()) {
            remark = StringUtils.replace(remark, "${" + entry.getKey() + "}", entry.getValue());
        }
        return remark;
    }
}
