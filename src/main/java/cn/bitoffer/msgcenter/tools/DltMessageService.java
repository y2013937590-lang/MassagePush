package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.model.dto.DltMsgReq;

import java.util.List;

public interface DltMessageService {
    void save(DltMsgReq dltMsgReq);

    DltMsgReq getByMsgId(String msgId);

    List<DltMsgReq> listRecent(int limit);

    DltMsgReq markReplayed(String msgId);
}
