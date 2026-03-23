package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.mapper.GlobalQuotaMapper;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;

import static cn.bitoffer.msgcenter.constant.Constants.REDIS_KEY_RATE_LIMIT_COUNT;
import static cn.bitoffer.msgcenter.constant.Constants.REDIS_KEY_RATE_LIMIT_COUNT_TIMER;

@Service
@Slf4j
public class RateListServiceImpl implements RateLimitService {
    private static final DefaultRedisScript<List> RATE_LIMIT_SCRIPT = new DefaultRedisScript<>(
            "local current = redis.call('INCRBY', KEYS[1], 1) " +
                    "if current == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end " +
                    "local ttl = redis.call('PTTL', KEYS[1]) " +
                    "if ttl < 0 then ttl = tonumber(ARGV[1]) end " +
                    "if current > tonumber(ARGV[2]) then return {0, current, ttl} end " +
                    "return {1, current, ttl}",
            List.class
    );

    @Autowired
    private GlobalQuotaMapper globalQuotaMapper;

    @Autowired
    private SourceQuotaMapper sourceQuotaMapper;

    @Resource
    RedisTemplate<String, String> redisTemplate;

    @Autowired
    SendMsgConf sendMsgConf;

    @Override
    public RateLimitResult tryAcquire(String sourceId, int channel, boolean isTimerMsg) {
        QuotaConfig quotaConfig = getQuotaConfWithCache(channel, sourceId);
        if (quotaConfig == null || quotaConfig.getNumLimit() <= 0 || quotaConfig.getUnitMillis() <= 0) {
            return RateLimitResult.rejected(1000L);
        }
        String keyPrefix = buildCounterKeyPrefix(sourceId, channel, isTimerMsg, quotaConfig.isSourceQuota());
        return checkAllowed(keyPrefix, quotaConfig.getNumLimit(), quotaConfig.getUnitMillis());
    }

    private QuotaConfig getQuotaConfWithCache(int channel, String sourceId) {
        String quotaCacheKey = Constants.REDIS_KEY_SOURCE_QUOTA + sourceId + channel;
        String cacheQt = redisTemplate.opsForValue().get(quotaCacheKey);

        QuotaConfig quotaConfig = null;
        // 1. 开启缓存且有值，直接返回
        if (!StringUtils.isEmpty(cacheQt) && sendMsgConf.isOpenCache()) {
            quotaConfig = parseQuotaConfig(cacheQt);
            if (quotaConfig != null) {
                return quotaConfig;
            }
        }

        //2.从数据库获取配置
        SourceQuotaModel sourceQuota = sourceQuotaMapper.getSourceQuota(channel, sourceId);
        if (sourceQuota != null) {
            quotaConfig = new QuotaConfig(sourceQuota.getNum(), sourceQuota.getUnit(), true);
        } else {
            // 如果没有配置渠道限额，那就从全局限额获取配置
            GlobalQuotaModel globalQuota = globalQuotaMapper.getGlobalQuota(channel);
            if (globalQuota != null) {
                quotaConfig = new QuotaConfig(globalQuota.getNum(), globalQuota.getUnit(), false);
            }
        }

        // 缓存起来
        if (sendMsgConf.isOpenCache() && quotaConfig != null) {
            redisTemplate.opsForValue().set(quotaCacheKey, quotaConfig.toCacheValue(), Duration.ofSeconds(30));
        }

        return quotaConfig;
    }

    private String buildCounterKeyPrefix(String sourceId, int channel, boolean isTimerMsg, boolean sourceQuota) {
        String keyPrefix = isTimerMsg ? REDIS_KEY_RATE_LIMIT_COUNT_TIMER : REDIS_KEY_RATE_LIMIT_COUNT;
        if (sourceQuota) {
            return String.format("%s:%s:%d", keyPrefix, sourceId, channel);
        }
        return String.format("%s:global:%d", keyPrefix, channel);
    }

    private QuotaConfig parseQuotaConfig(String cacheValue) {
        String[] parts = cacheValue.split("_");
        if (parts.length != 3) {
            return null;
        }
        try {
            return new QuotaConfig(
                    Integer.parseInt(parts[0]),
                    Long.parseLong(parts[1]),
                    "1".equals(parts[2])
            );
        } catch (NumberFormatException e) {
            log.warn("配额缓存解析失败，value={}", cacheValue);
            return null;
        }
    }

    private RateLimitResult checkAllowed(String keyPrefix, int limit, long unitMillis) {
        long currentWindow = System.currentTimeMillis() / unitMillis;
        String key = String.format("%s:%d", keyPrefix, currentWindow);

        List result = redisTemplate.execute(
                RATE_LIMIT_SCRIPT,
                Collections.singletonList(key),
                String.valueOf(unitMillis),
                String.valueOf(limit)
        );
        if (result == null || result.size() < 3) {
            log.error("限流脚本执行失败，key={}", key);
            return RateLimitResult.rejected(unitMillis);
        }

        long allowed = ((Number) result.get(0)).longValue();
        long ttlMillis = ((Number) result.get(2)).longValue();
        if (allowed == 1L) {
            return RateLimitResult.allowed();
        }
        return RateLimitResult.rejected(ttlMillis);
    }

    private static class QuotaConfig {
        private final int numLimit;
        private final long unitMillis;
        private final boolean sourceQuota;

        private QuotaConfig(int numLimit, long unitMillis, boolean sourceQuota) {
            this.numLimit = numLimit;
            this.unitMillis = unitMillis;
            this.sourceQuota = sourceQuota;
        }

        public int getNumLimit() {
            return numLimit;
        }

        public long getUnitMillis() {
            return unitMillis;
        }

        public boolean isSourceQuota() {
            return sourceQuota;
        }

        public String toCacheValue() {
            return numLimit + "_" + unitMillis + "_" + (sourceQuota ? "1" : "0");
        }
    }
}
