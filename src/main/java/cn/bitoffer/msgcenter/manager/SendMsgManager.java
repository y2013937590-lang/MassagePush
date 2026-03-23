package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface SendMsgManager{
    public String SendToMysql(SendMsgReq sendMsgReq);
    public String SendToMq(SendMsgReq sendMsgReq);

    public String SendToTimer(SendMsgReq sendMsgReq);

    public void SendToDlt(SendMsgReq sendMsgReq, PushFailureType failureType, String reason, int retryCount);
}
