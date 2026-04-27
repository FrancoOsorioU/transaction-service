package emeal.nttdata.transactionservice.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.TransactionEvent;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.service.TransactionService;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@AllArgsConstructor
public class SaveTransactionConsumer {

    private final TransactionService transactionService;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.account-transaction-deposit-request}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(String message) {
        log.info("Mensaje Kafka recibido en SaveTransactionConsumer: {}", message);
        try {
            TransactionEvent event = objectMapper.readValue(message, TransactionEvent.class);
            log.info("Evento parseado en SaveTransactionConsumer: {}", event);

            TransactionRequest request = toRequest(event);
            log.info("Request generado en SaveTransactionConsumer: {}", request);

            TransactionResponse response = transactionService.createTransaction(request).blockingGet();
            log.info("Transaccion creada correctamente desde Kafka: {}", response);
        } catch (Exception error) {
            log.error("Error processing account deposit event", error);
            throw new RuntimeException("Error processing account deposit event", error);
        }
    }

    private TransactionRequest toRequest(TransactionEvent event) {
        return new TransactionRequest()
                .correlativoId(event.getCorrelationId())
                .customerId(event.getCustomerId())
                .productId(event.getProductId())
                .productType(TransactionRequest.ProductTypeEnum.valueOf(event.getProductType()))
                .transactionType(TransactionRequest.TransactionTypeEnum.valueOf(event.getTransactionType()))
                .accountNumber(event.getAccountNumber())
                .amount(event.getAmount())
                .targetProductId(event.getTargetProductId())
                .targetAccountNumber(event.getTargetAccountNumber())
                .description(event.getDescription());
    }
}
