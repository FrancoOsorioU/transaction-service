package emeal.nttdata.transactionservice.adapter.out.persistence;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import emeal.nttdata.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Component
@RequiredArgsConstructor
public class MongoTransactionStoreAdapter implements TransactionStorePort {

    private final TransactionRepository repository;

    @Override
    public Mono<TransactionDocument> save(TransactionDocument document) {
        return repository.save(document);
    }

    @Override
    public Mono<TransactionDocument> findById(String id) {
        return repository.findById(id);
    }

    @Override
    public Flux<TransactionDocument> findAll() {
        return repository.findAll();
    }

    @Override
    public Flux<TransactionDocument> findByProductIdAndProductType(String productId, String productType) {
        return repository.findByProductIdAndProductType(productId, productType);
    }

    @Override
    public Flux<TransactionDocument> findByCustomerId(String customerId) {
        return repository.findByCustomerId(customerId);
    }

    @Override
    public Flux<TransactionDocument> findByCustomerIdAndProductTypeAndCreatedAtBetween(
            String customerId,
            String productType,
            Instant from,
            Instant to
    ) {
        return repository.findByCustomerIdAndProductTypeAndCreatedAtBetween(customerId, productType, from, to);
    }

    @Override
    public Flux<TransactionDocument> findByProductIdAndCreatedAtBetween(String productId, Instant from, Instant to) {
        return repository.findByProductIdAndCreatedAtBetween(productId, from, to);
    }

    @Override
    public Flux<TransactionDocument> findByCustomerIdAndProductTypeOrderByCreatedAtDesc(
            String customerId,
            String productType
    ) {
        return repository.findByCustomerIdAndProductTypeOrderByCreatedAtDesc(customerId, productType);
    }
}
