package emeal.nttdata.transactionservice.repository;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

import java.time.Instant;

@Repository
public interface TransactionRepository extends ReactiveMongoRepository<TransactionDocument,String> {
    Flux<TransactionDocument> findByProductId(String productId);

    Flux<TransactionDocument> findByCustomerId(String customerId);

    Flux<TransactionDocument> findByProductIdAndProductType(String productId, String productType);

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
