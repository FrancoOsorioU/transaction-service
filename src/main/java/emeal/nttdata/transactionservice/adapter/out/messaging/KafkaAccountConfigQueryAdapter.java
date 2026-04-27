package emeal.nttdata.transactionservice.adapter.out.messaging;

import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import emeal.nttdata.transactionservice.dto.FindAccountByIdRequestEvent;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.kafka.consumer.FindAccountResponseConsumer;
import emeal.nttdata.transactionservice.kafka.producer.FindAccountRequestProducer;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.port.out.AccountConfigQueryPort;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class KafkaAccountConfigQueryAdapter implements AccountConfigQueryPort {

    private static final String PREFIX = "account:config:";

    private final ReactiveRedisTemplate<String, AccountConfigCache> redisTemplate;
    private final FindAccountRequestProducer findAccountRequestProducer;
    private final FindAccountResponseConsumer findAccountResponseConsumer;
    private final TransactionMapper mapper;

    @Override
    public Mono<AccountConfigCache> getByProductId(String productId) {
        return redisTemplate.opsForValue()
                .get(PREFIX + productId)
                .switchIfEmpty(requestConfigByKafka(productId));
    }

    private Mono<AccountConfigCache> requestConfigByKafka(String productId) {
        return Mono.defer(() -> {
            String correlationId = UUID.randomUUID().toString();

            FindAccountByIdRequestEvent event = FindAccountByIdRequestEvent.builder()
                    .correlationId(correlationId)
                    .productId(productId)
                    .build();

            Mono<emeal.nttdata.transactionservice.dto.FindAccountByIdResponseEvent> responseMono =
                    findAccountResponseConsumer.registerPendingResponse(correlationId);

            return findAccountRequestProducer.send(event)
                    .then(responseMono)
                    .flatMap(response -> {
                        if (!Boolean.TRUE.equals(response.getSuccess())) {
                            return Mono.error(new BusinessRuleException(
                                    response.getMessage() != null ? response.getMessage() : "No se encontro la cuenta"
                            ));
                        }

                        AccountConfigCache cache = mapper.toAccountConfigCache(response);
                        return redisTemplate.opsForValue()
                                .set(PREFIX + productId, cache)
                                .flatMap(saved -> Boolean.TRUE.equals(saved)
                                        ? Mono.just(cache)
                                        : Mono.error(new BusinessRuleException("No se pudo guardar la configuracion de cuenta en Redis")));
                    });
        });
    }
}
