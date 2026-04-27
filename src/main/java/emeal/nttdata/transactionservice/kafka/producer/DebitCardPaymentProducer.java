package emeal.nttdata.transactionservice.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.DebitCardPaymentEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class DebitCardPaymentProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.debit-card-payment-request}")
    private String topicRequest;

    public Mono<Void> sendPaymentRequest(String correlationId, String accountId, Double amount) {
        return Mono.defer(() -> {
            DebitCardPaymentEvent event = DebitCardPaymentEvent.builder()
                    .correlationId(correlationId)
                    .accountId(accountId)
                    .amount(amount)
                    .success(null)
                    .errorMessage(null)
                    .build();

            String message = serialize(event);
            return Mono.fromFuture(kafkaTemplate.send(topicRequest, correlationId, message)).then();
        });
    }

    private String serialize(DebitCardPaymentEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing DebitCardPaymentEvent", e);
        }
    }
}
