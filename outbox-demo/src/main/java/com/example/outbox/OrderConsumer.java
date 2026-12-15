package com.example.outbox;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class OrderConsumer {

    @RabbitListener(queues = RabbitConfig.QUEUE)
    public void onMessage(String body, Message message) {
        // Real consumers should deduplicate on messageId (outbox row id)
        log.info("CONSUMED messageId={} body={}", message.getMessageProperties().getMessageId(), body);
    }
}