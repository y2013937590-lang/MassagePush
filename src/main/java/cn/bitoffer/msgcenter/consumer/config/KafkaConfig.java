package cn.bitoffer.msgcenter.consumer.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import lombok.extern.slf4j.Slf4j;

import javax.annotation.PostConstruct;
import java.util.Map;
import java.util.Optional;

/**
 * kafka 模版：KafkaConfig
 * 配合消费者使用
 **/
@Configuration
@EnableKafka
@Slf4j
public class KafkaConfig {

    @Autowired
    private KafkaProperties properties;

    @Value("${send-msg-conf.kafka-cooperative-rebalance-enabled:false}")
    private boolean cooperativeRebalanceEnabled;

    @Value("${send-msg-conf.kafka-static-membership-enabled:false}")
    private boolean staticMembershipEnabled;

    @Value("${send-msg-conf.kafka-group-instance-id:}")
    private String configuredGroupInstanceId;

    /**
     * 创建一个新的消费者工厂
     * 创建多个工厂的时候 SpringBoot就不会自动帮忙创建工厂了；所以默认的还是自己创建一下
     * @return
     */
    @Bean
    public ConsumerFactory<Object, Object> kafkaConsumerFactory() {
        Map<String, Object> map = buildConsumerProperties(true);
        DefaultKafkaConsumerFactory<Object, Object> factory = new DefaultKafkaConsumerFactory<>( map);
        return factory;
    }

    /**
     * 创建一个新的消费者工厂
     * 但是修改为不自动提交
     *
     * @return
     */
    @Bean
    public ConsumerFactory<Object, Object> kafkaManualConsumerFactory() {
        Map<String, Object> map = buildConsumerProperties(false);
        DefaultKafkaConsumerFactory<Object, Object> factory = new DefaultKafkaConsumerFactory<>( map);
        return factory;
    }


    /**
     * 手动提交的监听器工厂 (使用的消费组工厂必须 kafka.consumer.enable-auto-commit = false)
     * @return
     */
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<Integer, String>> kafkaManualAckListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(kafkaManualConsumerFactory());
        //设置提交偏移量的方式 当Acknowledgment.acknowledge()侦听器调用该方法时，立即提交偏移量
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    /**
     * 监听器工厂 批量消费
     * @return
     */
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<Integer, String>> batchFactory() {
        ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(kafkaConsumerFactory());
        factory.setBatchListener(true);
        return factory;
    }

    @PostConstruct
    public void logRebalanceConfig() {
        if (!cooperativeRebalanceEnabled) {
            log.info("Kafka cooperative rebalance is disabled. Enable send-msg-conf.kafka-cooperative-rebalance-enabled after broker compatibility is confirmed.");
            return;
        }
        log.warn("Kafka cooperative rebalance is enabled. Make sure broker version is >= 2.4 and all consumers switch together or via blue-green deployment.");
        if (staticMembershipEnabled && !resolveGroupInstanceId().isPresent()) {
            log.warn("Kafka static membership is enabled but no group.instance.id was resolved. Set send-msg-conf.kafka-group-instance-id or MSGCENTER_INSTANCE_ID/POD_NAME/HOSTNAME.");
        }
    }

    private Map<String, Object> buildConsumerProperties(boolean autoCommit) {
        Map<String, Object> map = properties.buildConsumerProperties();
        map.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, autoCommit);
        // 控制单次 poll 的处理体量，避免慢渠道把 consumer 自己拖出 group。
        map.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);
        map.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 60000);
        if (cooperativeRebalanceEnabled) {
            // 只有显式开启时才切到 cooperative，避免部署时无感更换 rebalance 协议。
            map.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        }
        if (staticMembershipEnabled) {
            resolveGroupInstanceId().ifPresent(instanceId ->
                    map.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId)
            );
        }
        return map;
    }

    private Optional<String> resolveGroupInstanceId() {
        // 只在显式提供实例标识时开启 static membership，避免本地多实例共用 hostname 发生冲突。
        String instanceId = firstNonBlank(
                configuredGroupInstanceId,
                System.getenv("MSGCENTER_INSTANCE_ID"),
                System.getenv("POD_NAME"),
                System.getenv("HOSTNAME")
        );
        if (StringUtils.isBlank(instanceId)) {
            return Optional.empty();
        }
        return Optional.of(instanceId);
    }

    private String firstNonBlank(String... values) {
        for (String value : values) {
            if (StringUtils.isNotBlank(value)) {
                return value;
            }
        }
        return null;
    }
}
