package emeal.nttdata.transactionservice.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.TransferEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class TransferProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.transfer-request}")
    private String topicRequest;

    public Mono<Void> sendTransferRequest(String correlationId,
                                          String sourceAccount,
                                          String targetAccount,
                                          Double amount) {
        return Mono.defer(() -> {
            TransferEvent event = new TransferEvent(
                    correlationId, sourceAccount, targetAccount, amount, null, null
            );
            String message = serialize(event);
            return Mono.fromFuture(kafkaTemplate.send(topicRequest, correlationId, message)).then();
        });
    }

    private String serialize(TransferEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing TransferEvent", e);
        }
    }
}
