package emeal.nttdata.transactionservice.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.FindAccountByIdResponseEvent;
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
public class FindAccountResponseConsumer {

    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(5);

    private final ObjectMapper objectMapper;

    private final Map<String, Sinks.One<FindAccountByIdResponseEvent>> pendingResponses =
            new ConcurrentHashMap<>();

    public Mono<FindAccountByIdResponseEvent> registerPendingResponse(String correlationId) {
        Sinks.One<FindAccountByIdResponseEvent> sink = Sinks.one();
        Sinks.One<FindAccountByIdResponseEvent> previous = pendingResponses.putIfAbsent(correlationId, sink);
        if (previous != null) {
            return Mono.error(new ServiceUnavailableException("FindAccountCorrelation"));
        }

        return sink.asMono()
                .timeout(RESPONSE_TIMEOUT, Mono.error(new ServiceUnavailableException("FindAccountResponse")))
                .doFinally(signalType -> pendingResponses.remove(correlationId, sink));
    }

    @KafkaListener(
            topics = "${kafka.topics.account-find-response}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void listen(String message) {
        try {
            FindAccountByIdResponseEvent response =
                    objectMapper.readValue(message, FindAccountByIdResponseEvent.class);

            Sinks.One<FindAccountByIdResponseEvent> sink =
                    pendingResponses.remove(response.getCorrelationId());

            if (sink != null) {
                sink.tryEmitValue(response);
            }
        } catch (Exception e) {
            throw new RuntimeException("Error processing FindAccountConfigResponseEvent", e);
        }
    }
}
