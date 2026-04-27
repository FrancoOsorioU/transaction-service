package emeal.nttdata.transactionservice.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.DebtCheckEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class DebtCheckProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.debt-check-request}")
    private String topicRequest;

    public Mono<Void> sendDebtCheckRequest(String correlationId, String customerId) {
        return Mono.defer(() -> {
            DebtCheckEvent event = new DebtCheckEvent(correlationId, customerId, null);
            String message = serialize(event);
            return Mono.fromFuture(kafkaTemplate.send(topicRequest, correlationId, message)).then();
        });
    }

    private String serialize(DebtCheckEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing DebtCheckEvent", e);
        }
    }
}
