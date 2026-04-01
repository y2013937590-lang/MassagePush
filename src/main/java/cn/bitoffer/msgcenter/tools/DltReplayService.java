package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.model.dto.DltMsgReq;

public interface DltReplayService {
    DltMsgReq replay(String msgId, boolean immediate);
}
