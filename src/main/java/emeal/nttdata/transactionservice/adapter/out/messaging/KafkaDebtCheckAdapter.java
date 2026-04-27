package emeal.nttdata.transactionservice.adapter.out.messaging;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.kafka.consumer.DebtCheckConsumer;
import emeal.nttdata.transactionservice.kafka.producer.DebtCheckProducer;
import emeal.nttdata.transactionservice.port.out.DebtCheckPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class KafkaDebtCheckAdapter implements DebtCheckPort {

    private final DebtCheckProducer debtCheckProducer;
    private final DebtCheckConsumer debtCheckConsumer;

    @Override
    public Mono<Void> ensureCustomerHasNoOverdueDebt(String customerId) {
        return Mono.defer(() -> {
            String correlationId = UUID.randomUUID().toString();
            Mono<Boolean> responseMono = debtCheckConsumer.registerPendingRequest(correlationId);

            return debtCheckProducer.sendDebtCheckRequest(correlationId, customerId)
                    .then(responseMono)
                    .flatMap(hasDebt -> hasDebt
                            ? Mono.error(new BusinessRuleException("Cliente tiene deuda vencida"))
                            : Mono.empty());
        });
    }
}
