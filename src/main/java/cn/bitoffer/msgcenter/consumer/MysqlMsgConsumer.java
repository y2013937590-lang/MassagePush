package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.common.redis.ReentrantDistributeLock;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.consumer.poll.MysqlMsgPollTask;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.model.MsgQueueModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import cn.bitoffer.msgcenter.utils.SQLUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Component
@Slf4j
public class MysqlMsgConsumer {

    @Autowired
    MsgQueueMapper msgQueueMapper;

    @Autowired
    MysqlMsgPollTask mysqlMsgPollTask;


    @Autowired
    ReentrantDistributeLock reentrantDistributeLock;

    private static final int LOCK_RETRY_INTERVAL_SECONDS = 10;
    private static final long LOCK_RETRY_INTERVAL_MILLIS = LOCK_RETRY_INTERVAL_SECONDS * 1000L;

    private final Map<PriorityEnum, Boolean> isLeaderMap = new EnumMap<>(PriorityEnum.class);
    private final Map<PriorityEnum, Long> nextLockAttemptTimeMap = new EnumMap<>(PriorityEnum.class);


    @Scheduled(fixedRate = 1000)
    public void consumeLow() {
        consumeMySQLMsgWithLeaderCheck(PriorityEnum.PRIORITY_LOW,10);
        consumeMySQLMsgWithLeaderCheck(PriorityEnum.PRIORITY_MIDDLE,30);
        consumeMySQLMsgWithLeaderCheck(PriorityEnum.PRIORITY_HIGH,60);
        consumeMySQLMsgWithLeaderCheck(PriorityEnum.PRIORITY_RETRY,10);
    }

    private void consumeMySQLMsgWithLeaderCheck(PriorityEnum priorityEnum,int pullNum) {
        if (Boolean.TRUE.equals(isLeaderMap.get(priorityEnum))){
            consumeMySQLMsg(priorityEnum,pullNum);
            return;
        }

        long now = System.currentTimeMillis();
        Long nextAttemptTime = nextLockAttemptTimeMap.get(priorityEnum);
        if (nextAttemptTime != null && now < nextAttemptTime) {
            return;
        }

        // 非 leader 节点快速返回，只在到达重试窗口时再抢锁，避免阻塞整个调度线程。
        log.info("{}消费者作为备用节点，等待成为主节点", PriorityEnum.getPriorityStr(priorityEnum.getPriorty()));
        boolean isLeader = tryBeLeader(priorityEnum);
        if (isLeader) {
            log.info("{}优先级消费者从备用节点升级为主节点", PriorityEnum.getPriorityStr(priorityEnum.getPriorty()));
            isLeaderMap.put(priorityEnum,true);
            nextLockAttemptTimeMap.remove(priorityEnum);
            return;
        }
        nextLockAttemptTimeMap.put(priorityEnum, now + LOCK_RETRY_INTERVAL_MILLIS);
    }

    private boolean tryBeLeader(PriorityEnum priorityEnum){
        String lockToken = System.currentTimeMillis()+Thread.currentThread().getName();
        boolean ok = reentrantDistributeLock.lockWithDog(PriorityEnum.getPriorityStr(priorityEnum.getPriorty())+"_MSG_LEADER_CONSUMER_JAVA",
                lockToken, LOCK_RETRY_INTERVAL_SECONDS);
        if(!ok){
            log.warn("timer consumer get lock failed！");
            return false;
        }
        return true;
    }
    
    private void consumeMySQLMsg(PriorityEnum priority,int pullNum){

        // 1. 根据有限级确定表明
        String tableName = Constants.TableNamePre_MsgQueue+ PriorityEnum.getPriorityStr(priority.getPriorty());

        // 2. 获取一批待处理消息
        List<MsgQueueModel> msgList = msgQueueMapper.getMsgsByStatus(tableName,MsgStatus.Pending.getStatus(),pullNum);

        // 如果消息为空，则退出
        if(msgList == null || msgList.size() == 0){
            return;
        }

        // 4. 批量将msgList全部变为处理中
        List<String> msgIdList = msgList.stream()
                .map(MsgQueueModel::getMsgId)
                .collect(Collectors.toList());
        String msgIdListStr = SQLUtil.convertListToSQLString(msgIdList);
        msgQueueMapper.batchSetStatus(tableName,msgIdListStr,MsgStatus.Processiong.getStatus());

        // 5. 遍历处理这一批消息
        for (MsgQueueModel dbModel:msgList) {
            SendMsgReq req = new SendMsgReq();
            req.setMsgID(dbModel.getMsgId());
            req.setPriority(dbModel.getPriority());
            req.setTo(dbModel.getTo());
            req.setSubject(dbModel.getSubject());
            req.setTemplateId(dbModel.getTemplateId());
            req.setSendTimestamp(dbModel.getSendTimestamp());

            Map<String,String> templateData = JSONUtil.parseMap(dbModel.getTemplateData(),String.class,String.class);
            req.setTemplateData(templateData);

            //线程池处理单个请求
            mysqlMsgPollTask.asyncHandleMsg(req);
        }

    }
}
