package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.msgcenter.exception.PushException;
import cn.bitoffer.msgcenter.exception.PushFailureType;
import cn.bitoffer.msgcenter.exception.RateLimitException;
import cn.bitoffer.msgcenter.manager.DealMsgManager;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.tools.RetryDispatchService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * kafka 模版：消费者
 **/
@Component
@Slf4j
public class KafkaMsgConsumer {
    @Autowired
    DealMsgManager dealMsgManager;

    @Autowired
    RetryDispatchService retryDispatchService;

    @KafkaListener(topics = "low-topic", groupId = "TEST_GROUP",concurrency = "1", containerFactory = "kafkaManualAckListenerContainerFactory")
    public void consumeLow(ConsumerRecord<?, ?> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        handleMQMsg(record,ack,topic);
    }

    @KafkaListener(topics = "middle-topic", groupId = "TEST_GROUP",concurrency = "3", containerFactory = "kafkaManualAckListenerContainerFactory")
    public void consumeMiddle(ConsumerRecord<?, ?> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        handleMQMsg(record,ack,topic);
    }

    @KafkaListener(topics = "high-topic", groupId = "TEST_GROUP",concurrency = "6", containerFactory = "kafkaManualAckListenerContainerFactory")
    public void consumeHigh(ConsumerRecord<?, ?> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        handleMQMsg(record,ack,topic);
    }

    @KafkaListener(topics = "retry-topic", groupId = "TEST_GROUP",concurrency = "1", containerFactory = "kafkaManualAckListenerContainerFactory")
    public void consumeRetry(ConsumerRecord<?, ?> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        handleMQMsg(record,ack,topic);
    }

    private void handleMQMsg(ConsumerRecord<?, ?> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic){
        Optional message = Optional.ofNullable(record.value());
        if (message.isPresent()) {
            Object msg = message.get();
            SendMsgReq req = null;
            try {
                // 这里写你对接收到的消息的处理逻辑
                // 走消息发送逻辑
                req = JSONUtil.parseObject(msg.toString(),SendMsgReq.class);
                dealMsgManager.DealOneMsg(req);
                log.info("Kafka消费成功! Topic:" + topic + ",Message:" + msg);
            } catch (RateLimitException e) {
                if (req != null) {
                    retryDispatchService.handleFailure(req, PushFailureType.RATE_LIMITED, e.getMessage());
                }
                log.warn("Kafka消费触发限流，topic={}, msgId={}, retryAfter={}ms", topic, req == null ? null : req.getMsgID(), e.getRetryAfterMillis());
            } catch (PushException e) {
                if (req != null) {
                    retryDispatchService.handleFailure(req, e.getFailureType(), e.getMessage());
                }
                log.error("Kafka消费失败分类处理，topic={}, msgId={}, failureType={}", topic, req == null ? null : req.getMsgID(), e.getFailureType(), e);
            } catch (Exception e) {
                if(req != null){
                    retryDispatchService.handleFailure(req, PushFailureType.TRANSIENT_ERROR, e.getMessage());
                }
                e.printStackTrace();
                log.error("Kafka消费失败！Topic:" + topic + ",Message:" + msg, e);
            }finally {
                // 手动ACK
                ack.acknowledge();
            }
        }
    }
}

