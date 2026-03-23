package cn.bitoffer.msgcenter.mapper;


import cn.bitoffer.msgcenter.model.MsgRecordModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface MsgRecordMapper {

    void save(@Param("msgRecordModel") MsgRecordModel msgRecordModel);

    void setStatus(@Param("msgId") String msgId,@Param("status") int status);

    int updateStatusIfCurrent(@Param("msgId") String msgId,
                              @Param("currentStatus") int currentStatus,
                              @Param("newStatus") int newStatus);

    void incrementRetryCount(@Param("msgId") String msgId,@Param("newCount") int newCount);

    void resetForReplay(@Param("msgId") String msgId,
                        @Param("status") int status,
                        @Param("retryCount") int retryCount);

    MsgRecordModel getMsgById(@Param("msgId") String msgId);
}
