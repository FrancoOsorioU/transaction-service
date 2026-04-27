package emeal.nttdata.transactionservice.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import emeal.nttdata.transactionservice.dto.YankiPaymentCompletedEvent;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class YankiPaymentConsumer {

    private final ObjectMapper objectMapper;
    private final TransactionStorePort transactionStorePort;
    private final TransactionMapper mapper;

    @KafkaListener(
            topics = "${kafka.topics.yanki-payment-completed}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void listen(String message) {
        log.info("Mensaje Kafka recibido en YankiPaymentConsumer: {}", message);
        try {
            YankiPaymentCompletedEvent event = objectMapper.readValue(message, YankiPaymentCompletedEvent.class);
            log.info("Evento Yanki parseado en YankiPaymentConsumer: {}", event);

            transactionStorePort.save(mapper.toDocumentForYankiPayment(event)).block();
            log.info(
                    "Transaccion Yanki guardada correctamente: productId={}, targetProductId={}, amount={}, transactionType={}",
                    event.getProductId(),
                    event.getTargetProductId(),
                    event.getAmount(),
                    event.getTransactionType()
            );
        } catch (Exception error) {
            log.error("Error processing yanki payment event", error);
            throw new RuntimeException("Error processing yanki payment event", error);
        }
    }
}
