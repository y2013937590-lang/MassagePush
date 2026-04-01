package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface MsgRecordService {

    MsgRecordModel getMsgRecordWithCache(String msgId);

    MsgRecordModel getMsgRecord(String msgId);

    void createMsgRecord(String msgId,SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    void createOrUpdateMsgRecord(String msgId,SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    MsgRecordModel getOrCreateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    boolean tryUpdateStatus(String msgId, MsgStatus currentStatus, MsgStatus targetStatus);

    void updateStatus(String msgId, MsgStatus status);

    void resetForReplay(String msgId);
}
