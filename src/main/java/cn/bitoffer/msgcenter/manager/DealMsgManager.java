package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface DealMsgManager {

    void dealOneMsg(SendMsgReq sendMsgReq);
}
