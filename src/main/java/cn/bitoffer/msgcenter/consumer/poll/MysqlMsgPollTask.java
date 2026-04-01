package cn.bitoffer.msgcenter.consumer.poll;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.PushException;
import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.exception.RateLimitException;
import cn.bitoffer.msgcenter.manager.DealMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.tools.RetryDispatchService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class MysqlMsgPollTask {
    @Autowired
    DealMsgManager dealMsgManager;

    @Autowired
    MsgQueueMapper msgQueueMapper;

    @Autowired
    RetryDispatchService retryDispatchService;

    @Async("mysqlMsgDealPoll")
    public void asyncHandleMsg(SendMsgReq req) {

        String tableName = Constants.TableNamePre_MsgQueue+ PriorityEnum.GetPriorityStr(req.getPriority());

        // 走消息发送逻辑
        try{
            dealMsgManager.DealOneMsg(req);
            // 发送成功
            msgQueueMapper.setStatus(tableName,req.getMsgID(),MsgStatus.Succeed.getStatus());
        }catch (RateLimitException e){
            msgQueueMapper.setStatus(tableName, req.getMsgID(), MsgStatus.Failed.getStatus());
            retryDispatchService.handleFailure(req, PushFailureType.RATE_LIMITED, e.getMessage());
        }catch (PushException e){
            msgQueueMapper.setStatus(tableName, req.getMsgID(), MsgStatus.Failed.getStatus());
            retryDispatchService.handleFailure(req, e.getFailureType(), e.getMessage());
        }catch (Exception e){
            msgQueueMapper.setStatus(tableName,req.getMsgID(),MsgStatus.Failed.getStatus());
            retryDispatchService.handleFailure(req, PushFailureType.TRANSIENT_ERROR, e.getMessage());
        }
    }
}
