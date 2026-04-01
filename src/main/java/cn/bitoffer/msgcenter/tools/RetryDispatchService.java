package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface RetryDispatchService {
    void handleFailure(SendMsgReq sendMsgReq, PushFailureType failureType, String reason);
}
