package emeal.nttdata.transactionservice.adapter.out.messaging;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.kafka.consumer.TransferConsumer;
import emeal.nttdata.transactionservice.kafka.producer.TransferProducer;
import emeal.nttdata.transactionservice.port.out.TransferValidationPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class KafkaTransferValidationAdapter implements TransferValidationPort {

    private final TransferProducer transferProducer;
    private final TransferConsumer transferConsumer;

    @Override
    public Mono<Void> validateTransfer(String sourceAccountNumber, String targetAccountNumber, Double amount) {
        return Mono.defer(() -> {
            String correlationId = UUID.randomUUID().toString();
            Mono<emeal.nttdata.transactionservice.dto.TransferEvent> responseMono =
                    transferConsumer.registerPendingRequest(correlationId);

            return transferProducer.sendTransferRequest(correlationId, sourceAccountNumber, targetAccountNumber, amount)
                    .then(responseMono)
                    .flatMap(event -> Boolean.TRUE.equals(event.getSuccess())
                            ? Mono.empty()
                            : Mono.error(new BusinessRuleException(event.getErrorMessage())));
        });
    }
}
