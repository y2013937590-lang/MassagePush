package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface MsgRecordService {

    MsgRecordModel GetMsgRecordWithCache(String msgId);

    MsgRecordModel GetMsgRecord(String msgId);

    void CreateMsgRecord(String msgId,SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    void CreateOrUpdateMsgRecord(String msgId,SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    MsgRecordModel GetOrCreateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    boolean TryUpdateStatus(String msgId, MsgStatus currentStatus, MsgStatus targetStatus);

    void UpdateStatus(String msgId, MsgStatus status);

    void ResetForReplay(String msgId);
}
