package emeal.nttdata.transactionservice.adapter.out.messaging;

import emeal.nttdata.transactionservice.kafka.consumer.DebitCardPaymentConsumer;
import emeal.nttdata.transactionservice.kafka.producer.DebitCardPaymentProducer;
import emeal.nttdata.transactionservice.port.out.DebitCardPaymentPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class KafkaDebitCardPaymentAdapter implements DebitCardPaymentPort {

    private final DebitCardPaymentProducer debitCardPaymentProducer;
    private final DebitCardPaymentConsumer debitCardPaymentConsumer;

    @Override
    public Mono<Void> processPayment(String accountId, Double amount) {
        return Mono.defer(() -> {
            String correlationId = UUID.randomUUID().toString();
            Mono<Boolean> responseMono = debitCardPaymentConsumer.registerPendingRequest(correlationId);

            return debitCardPaymentProducer.sendPaymentRequest(correlationId, accountId, amount)
                    .then(responseMono)
                    .then();
        });
    }
}
