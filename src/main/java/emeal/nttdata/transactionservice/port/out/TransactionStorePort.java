package emeal.nttdata.transactionservice.port.out;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

public interface TransactionStorePort {
    Mono<TransactionDocument> save(TransactionDocument document);

    Mono<TransactionDocument> findById(String id);

    Flux<TransactionDocument> findAll();

    Flux<TransactionDocument> findByProductIdAndProductType(String productId, String productType);

    Flux<TransactionDocument> findByCustomerId(String customerId);

    Flux<TransactionDocument> findByCustomerIdAndProductTypeAndCreatedAtBetween(
            String customerId,
            String productType,
            Instant from,
            Instant to
    );

    Flux<TransactionDocument> findByProductIdAndCreatedAtBetween(
            String productId,
            Instant from,
            Instant to
    );

    Flux<TransactionDocument> findByCustomerIdAndProductTypeOrderByCreatedAtDesc(
            String customerId,
            String productType
    );
}
