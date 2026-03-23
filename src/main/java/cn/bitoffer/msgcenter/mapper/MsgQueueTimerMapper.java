package cn.bitoffer.msgcenter.mapper;


import cn.bitoffer.msgcenter.model.MsgQueueModel;
import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface MsgQueueTimerMapper {

    void save(@Param("msgQueueTimerModel") MsgQueueTimerModel msgQueueTimerModel);

    MsgQueueTimerModel getByMsgId(@Param("msgId") String msgId);

    List<MsgQueueTimerModel> getOnTimeMsgsList(@Param("status") int status, @Param("nowTimestamp") long nowTimestamp);

    int countByStatus(@Param("status") int status);

    int countReadyByStatus(@Param("status") int status, @Param("nowTimestamp") long nowTimestamp);

    List<MsgQueueTimerModel> getMsgsByStatusAndRange(@Param("status") int status,
                                                     @Param("startTimestamp") long startTimestamp,
                                                     @Param("endTimestamp") long endTimestamp);

    void updateRetryInfo(@Param("msgId") String msgId,
                         @Param("req") String req,
                         @Param("sendTimestamp") long sendTimestamp,
                         @Param("status") int status);

    void batchSetStatus(@Param("msgIdList") String msgIdList,@Param("status") int status);

    void setStatus(@Param("msgId") String msgId,@Param("status") int status);
}
