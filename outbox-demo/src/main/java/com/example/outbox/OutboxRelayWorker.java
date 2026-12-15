package com.example.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Slf4j
@RequiredArgsConstructor
public class OutboxRelayWorker {

    private final OutboxEventRepository outboxRepository;
    private final RabbitTemplate rabbitTemplate;

    // IDs of messages the broker returned as unroutable during the current run
    private final Set<String> returnedIds = ConcurrentHashMap.newKeySet();

    @PostConstruct
    void registerReturnsCallback() {
        rabbitTemplate.setReturnsCallback(returned -> {
            String id = returned.getMessage().getMessageProperties().getMessageId();
            log.error("Unroutable message {} (exchange={}, routingKey={}, reason={})",
                    id, returned.getExchange(), returned.getRoutingKey(), returned.getReplyText());
            if (id != null) {
                returnedIds.add(id);
            }
        });
    }

    @Scheduled(fixedDelay = 10000)
    @Transactional
    public void publishEventsinBulk() {
                List<OutboxEvent> batch = outboxRepository.lockNextBatch(50);
        if (batch.isEmpty()) {
            return;
        }

        returnedIds.clear();

        try {
            rabbitTemplate.invoke(ops -> {
                for (OutboxEvent event : batch) {
                    ops.convertAndSend(
                            event.getExchange(),
                            event.getRoutingKey(),
                            event.getPayload(),
                            msg -> {
                                msg.getMessageProperties().setMessageId(event.getId().toString());
                                return msg;
                            });
                }
                ops.waitForConfirmsOrDie(5_000); // throws on nack or timeout
                return null;
            });
        } catch (Exception ex) {
            // Nothing was modified, so the transaction commits with no changes
            // and every row in the batch stays PENDING for the next poll.
            log.error("Batch of {} not confirmed, all rows stay PENDING", batch.size(), ex);
            return;
        }

        Instant now = Instant.now();
        int processed = 0;
        for (OutboxEvent event : batch) {
            if (returnedIds.contains(event.getId().toString())) {
                continue; // acked but unroutable: stays PENDING
            }
            event.setStatus(OutboxStatus.PROCESSED);
            event.setProcessedAt(now);
            processed++;
        }
        log.info("Batch confirmed: {} processed, {} unroutable", processed, batch.size() - processed);
    
    }

    // @Scheduled(fixedDelay = 10000)
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> batch = outboxRepository.lockNextBatch(10);
        if (batch.isEmpty()) {
            return;
        }

        for (OutboxEvent event : batch) {
            CorrelationData correlation = new CorrelationData(event.getId().toString());
            try {
                rabbitTemplate.convertAndSend(
                        event.getExchange(),
                        event.getRoutingKey(),
                        event.getPayload(),
                        msg -> {
                            msg.getMessageProperties().setMessageId(event.getId().toString());
                            return msg;
                        },
                        correlation);

                CorrelationData.Confirm confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);

                if (confirm.isAck() && correlation.getReturned() == null) {
                    event.setStatus(OutboxStatus.PROCESSED);
                    event.setProcessedAt(Instant.now());
                    log.info("Event {} confirmed by broker, marked PROCESSED", event.getId());
                } else {
                    log.error("Event {} not confirmed or unroutable (ack={}, returned={}), stays PENDING",
                            event.getId(), confirm.isAck(), correlation.getReturned() != null);
                }
            } catch (Exception ex) {
                log.error("Publish failed for {}, stays PENDING. Stopping this run.", event.getId(), ex);
                break; // broker likely unhealthy: don't wait 5s for every remaining row
            }
        }
    }
}