package emeal.nttdata.transactionservice.kafka.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.TransferEvent;
import emeal.nttdata.transactionservice.exception.ServiceUnavailableException;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@RequiredArgsConstructor
public class TransferConsumer {

    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(5);

    private final Map<String, Sinks.One<TransferEvent>> pendingRequests = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.transfer-response}",
            groupId = "transaction-transfer-group"
    )
    public void onTransferResponse(String message) throws JsonProcessingException {
        TransferEvent event = objectMapper.readValue(message, TransferEvent.class);

        Sinks.One<TransferEvent> sink = pendingRequests.remove(event.getCorrelationId());
        if (sink != null) {
            sink.tryEmitValue(event);
        }
    }

    public Mono<TransferEvent> registerPendingRequest(String correlationId) {
        Sinks.One<TransferEvent> sink = Sinks.one();
        Sinks.One<TransferEvent> previous = pendingRequests.putIfAbsent(correlationId, sink);
        if (previous != null) {
            return Mono.error(new ServiceUnavailableException("TransferCorrelation"));
        }

        return sink.asMono()
                .timeout(RESPONSE_TIMEOUT, Mono.error(new ServiceUnavailableException("TransferResponse")))
                .doFinally(signalType -> pendingRequests.remove(correlationId, sink));
    }
}
