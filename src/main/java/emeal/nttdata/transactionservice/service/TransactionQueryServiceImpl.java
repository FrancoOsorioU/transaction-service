package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.TransactionNotFoundException;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;

import static emeal.nttdata.transactionservice.utils.GlobalConstants.TYPE_PROD_ACOUNT;
import static emeal.nttdata.transactionservice.utils.GlobalConstants.TYPE_PROD_CREDIT;

@Service
@RequiredArgsConstructor
public class TransactionQueryServiceImpl implements TransactionQueryService {

    private final TransactionStorePort transactionStorePort;
    private final TransactionMapper mapper;

    @Override
    public Mono<TransactionResponse> findTransactionById(String id) {
        return transactionStorePort.findById(id)
                .switchIfEmpty(Mono.error(new TransactionNotFoundException(id)))
                .map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> findAllTransactions() {
        return transactionStorePort.findAll().map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> findTransactionsByAccountId(String accountId) {
        return transactionStorePort.findByProductIdAndProductType(accountId, TYPE_PROD_ACOUNT)
                .map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> findTransactionsByCreditId(String creditId) {
        return transactionStorePort.findByProductIdAndProductType(creditId, TYPE_PROD_CREDIT)
                .map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> findTransactionsByCustomerId(String customerId) {
        return transactionStorePort.findByCustomerId(customerId)
                .map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> getTransactionReport(
            String customerId,
            String productType,
            OffsetDateTime from,
            OffsetDateTime to
    ) {
        return transactionStorePort.findByCustomerIdAndProductTypeAndCreatedAtBetween(
                        customerId,
                        productType,
                        from.toInstant(),
                        to.toInstant()
                )
                .map(mapper::toResponse);
    }

    @Override
    public Flux<TransactionResponse> findLastTransactions(String customerId, String productType, Integer limit) {
        int resolvedLimit = (limit == null || limit < 1) ? 10 : limit;

        return transactionStorePort.findByCustomerIdAndProductTypeOrderByCreatedAtDesc(customerId, productType)
                .take(resolvedLimit)
                .map(mapper::toResponse);
    }
}
