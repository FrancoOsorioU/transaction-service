package emeal.nttdata.transactionservice.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.FindAccountByIdRequestEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class FindAccountRequestProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.account-find-request}")
    private String requestTopic;

    public Mono<Void> send(FindAccountByIdRequestEvent event) {
        return Mono.defer(() -> Mono.fromFuture(
                kafkaTemplate.send(requestTopic, event.getCorrelationId(), serialize(event))
        ).then());
    }

    private String serialize(FindAccountByIdRequestEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializing FindAccountConfigByProductIdEvent", e);
        }
    }
}
