package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.model.TransactionResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;

public interface TransactionQueryService {
    Mono<TransactionResponse> findTransactionById(String id);

    Flux<TransactionResponse> findAllTransactions();

    Flux<TransactionResponse> findTransactionsByAccountId(String accountId);

    Flux<TransactionResponse> findTransactionsByCreditId(String creditId);

    Flux<TransactionResponse> findTransactionsByCustomerId(String customerId);

    Flux<TransactionResponse> getTransactionReport(String customerId, String productType, OffsetDateTime from, OffsetDateTime to);

    Flux<TransactionResponse> findLastTransactions(String customerId, String productType, Integer limit);
}
