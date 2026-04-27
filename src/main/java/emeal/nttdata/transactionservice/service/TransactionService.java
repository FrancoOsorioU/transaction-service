package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Single;

import java.time.OffsetDateTime;

public interface TransactionService {
    Single<TransactionResponse> createTransaction(TransactionRequest request);

    Single<TransactionResponse> findTransactionById(String id);

    Observable<TransactionResponse> findAllTransactions();

    Observable<TransactionResponse> findTransactionsByAccountId(String accountId);

    Observable<TransactionResponse> findTransactionsByCreditId(String creditId);

    Observable<TransactionResponse> findTransactionsByCustomerId(String customerId);

    Observable<TransactionResponse> getTransactionReport(String customerId,String productId,
                                                         OffsetDateTime from,
                                                         OffsetDateTime to);

    Observable<TransactionResponse> findLastTransactions(String customerId,
                                                         String productType,
                                                         Integer limit);
}
