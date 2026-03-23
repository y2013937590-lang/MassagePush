package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface SendMsgManager{
    String sendToMysql(SendMsgReq sendMsgReq);
    String sendToMq(SendMsgReq sendMsgReq);

    String sendToTimer(SendMsgReq sendMsgReq);

    void sendToDlt(SendMsgReq sendMsgReq, PushFailureType failureType, String reason, int retryCount);
}
