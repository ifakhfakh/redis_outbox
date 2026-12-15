package com.example.outbox;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequiredArgsConstructor
public class OrderController {

    private final OutboxEventRepository outboxRepository;

    // In a real app, the business row (order) would be saved in this same transaction.
    @PostMapping("/orders")
    @Transactional
    public ResponseEntity<Map<String, Object>> createOrder(
            @RequestParam(defaultValue = "demo") String item,
            @RequestParam(defaultValue = "false") boolean unroutable) {

        String routingKey = unroutable ? "does.not.exist" : RabbitConfig.ROUTING_KEY;
        String payload = "{\"item\":\"" + item + "\"}";

        OutboxEvent event = new OutboxEvent(RabbitConfig.EXCHANGE, routingKey, payload);
        outboxRepository.save(event);

        return ResponseEntity.ok(Map.of("outboxId", event.getId(), "status", event.getStatus()));
    }
}