package emeal.nttdata.transactionservice.kafka.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.ThirdPartyPaymentEvent;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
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
public class ThirdPartyPaymentConsumer {
    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(5);

    private final Map<String, Sinks.One<Boolean>> pendingRequests = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.third-party-payment-response}",
            groupId = "transaction-third-party-payment-group"
    )
    public void onPaymentResponse(String message) throws JsonProcessingException {
        ThirdPartyPaymentEvent event = objectMapper.readValue(message, ThirdPartyPaymentEvent.class);

        Sinks.One<Boolean> sink = pendingRequests.remove(event.getCorrelationId());
        if (sink != null) {
            if (Boolean.TRUE.equals(event.getSuccess())) {
                sink.tryEmitValue(true);
            } else {
                sink.tryEmitError(new BusinessRuleException(event.getErrorMessage()));
            }
        }
    }

    public Mono<Boolean> registerPendingRequest(String correlationId) {
        Sinks.One<Boolean> sink = Sinks.one();
        Sinks.One<Boolean> previous = pendingRequests.putIfAbsent(correlationId, sink);
        if (previous != null) {
            return Mono.error(new ServiceUnavailableException("ThirdPartyPaymentCorrelation"));
        }

        return sink.asMono()
                .timeout(RESPONSE_TIMEOUT, Mono.error(new ServiceUnavailableException("ThirdPartyPaymentResponse")))
                .doFinally(signalType -> pendingRequests.remove(correlationId, sink));
    }
}
