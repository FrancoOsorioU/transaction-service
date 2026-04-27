package emeal.nttdata.transactionservice.adapter.out.messaging;

import emeal.nttdata.transactionservice.kafka.consumer.ThirdPartyPaymentConsumer;
import emeal.nttdata.transactionservice.kafka.producer.ThirdPartyPaymentProducer;
import emeal.nttdata.transactionservice.port.out.ThirdPartyPaymentPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class KafkaThirdPartyPaymentAdapter implements ThirdPartyPaymentPort {

    private final ThirdPartyPaymentProducer thirdPartyPaymentProducer;
    private final ThirdPartyPaymentConsumer thirdPartyPaymentConsumer;

    @Override
    public Mono<Void> processPayment(String creditId, Double amount) {
        return Mono.defer(() -> {
            String correlationId = UUID.randomUUID().toString();
            Mono<Boolean> responseMono = thirdPartyPaymentConsumer.registerPendingRequest(correlationId);

            return thirdPartyPaymentProducer.sendPaymentRequest(correlationId, creditId, amount)
                    .then(responseMono)
                    .then();
        });
    }
}
