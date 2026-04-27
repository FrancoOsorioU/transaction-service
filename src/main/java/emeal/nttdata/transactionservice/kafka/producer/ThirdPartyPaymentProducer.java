package emeal.nttdata.transactionservice.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.ThirdPartyPaymentEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class ThirdPartyPaymentProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.third-party-payment-request}")
    private String topicRequest;

    public Mono<Void> sendPaymentRequest(String correlationId, String creditId, Double amount) {
        return Mono.defer(() -> {
            ThirdPartyPaymentEvent event = new ThirdPartyPaymentEvent(
                    correlationId, creditId, amount, null, null
            );
            String message = serialize(event);
            return Mono.fromFuture(kafkaTemplate.send(topicRequest, correlationId, message)).then();
        });
    }

    private String serialize(ThirdPartyPaymentEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing ThirdPartyPaymentEvent", e);
        }
    }
}
