package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.DltMsgReq;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.TemplateService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class DltReplayServiceImpl implements DltReplayService {

    @Autowired
    private DltMessageService dltMessageService;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private TemplateService templateService;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Override
    public DltMsgReq replay(String msgId, boolean immediate) {
        DltMsgReq dltMsgReq = dltMessageService.getByMsgId(msgId);
        if (dltMsgReq == null || dltMsgReq.getRequest() == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "死信消息不存在");
        }

        SendMsgReq replayReq = buildReplayRequest(dltMsgReq.getRequest(), immediate);
        TemplateModel templateModel = templateService.getTemplateWithCache(replayReq.getTemplateId());
        if (templateModel == null || templateModel.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不可用，无法回放死信");
        }

        MsgRecordModel existedRecord = msgRecordService.getMsgRecord(replayReq.getMsgID());
        if (existedRecord != null) {
            msgRecordService.resetForReplay(replayReq.getMsgID());
        }

        routeReplay(replayReq);
        if (existedRecord == null) {
            msgRecordService.createMsgRecord(replayReq.getMsgID(), replayReq, templateModel, MsgStatus.Pending);
        }
        return dltMessageService.markReplayed(msgId);
    }

    private SendMsgReq buildReplayRequest(SendMsgReq source, boolean immediate) {
        SendMsgReq replayReq = new SendMsgReq();
        replayReq.setMsgID(source.getMsgID());
        replayReq.setTo(source.getTo());
        replayReq.setSubject(source.getSubject());
        replayReq.setPriority(source.getPriority());
        replayReq.setTemplateId(source.getTemplateId());
        replayReq.setTemplateData(source.getTemplateData());
        replayReq.setSendTimestamp(immediate ? null : source.getSendTimestamp());
        return replayReq;
    }

    private void routeReplay(SendMsgReq replayReq) {
        if (replayReq.getSendTimestamp() != null) {
            sendMsgManager.sendToTimer(replayReq);
            return;
        }
        if (sendMsgConf.isMysqlAsMq()) {
            sendMsgManager.sendToMysql(replayReq);
            return;
        }
        sendMsgManager.sendToMq(replayReq);
    }
}
