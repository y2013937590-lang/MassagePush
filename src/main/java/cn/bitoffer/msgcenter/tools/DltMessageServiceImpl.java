package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.model.dto.DltMsgReq;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import org.apache.commons.lang3.StringUtils;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Service
public class DltMessageServiceImpl implements DltMessageService {
    private static final Duration DLT_CACHE_TTL = Duration.ofDays(7);

    @Resource
    private RedisTemplate<String, String> redisTemplate;

    @Override
    public void save(DltMsgReq dltMsgReq) {
        if (dltMsgReq == null || dltMsgReq.getRequest() == null || StringUtils.isBlank(dltMsgReq.getRequest().getMsgID())) {
            return;
        }
        String msgId = dltMsgReq.getRequest().getMsgID();
        redisTemplate.opsForValue().set(buildDetailKey(msgId), JSONUtil.toJsonString(dltMsgReq), DLT_CACHE_TTL);
        redisTemplate.opsForZSet().add(Constants.REDIS_KEY_DLT_INDEX, msgId, dltMsgReq.getCreatedAt());
    }

    @Override
    public DltMsgReq getByMsgId(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            return null;
        }
        return JSONUtil.parseObject(redisTemplate.opsForValue().get(buildDetailKey(msgId)), DltMsgReq.class);
    }

    @Override
    public List<DltMsgReq> listRecent(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 100));
        Set<String> msgIds = redisTemplate.opsForZSet().reverseRange(Constants.REDIS_KEY_DLT_INDEX, 0, safeLimit - 1);
        List<DltMsgReq> dltMsgList = new ArrayList<>();
        if (msgIds == null || msgIds.isEmpty()) {
            return dltMsgList;
        }
        for (String msgId : msgIds) {
            DltMsgReq dltMsgReq = getByMsgId(msgId);
            if (dltMsgReq != null) {
                dltMsgList.add(dltMsgReq);
            }
        }
        return dltMsgList;
    }

    @Override
    public DltMsgReq markReplayed(String msgId) {
        DltMsgReq dltMsgReq = getByMsgId(msgId);
        if (dltMsgReq == null) {
            return null;
        }
        dltMsgReq.setReplayCount(dltMsgReq.getReplayCount() + 1);
        dltMsgReq.setReplayedAt(System.currentTimeMillis());
        save(dltMsgReq);
        return dltMsgReq;
    }

    private String buildDetailKey(String msgId) {
        return Constants.REDIS_KEY_DLT_DETAIL + msgId;
    }
}
