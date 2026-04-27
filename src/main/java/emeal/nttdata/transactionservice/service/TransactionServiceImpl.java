package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.ServiceUnavailableException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Single;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.adapter.rxjava.RxJava3Adapter;

import java.time.OffsetDateTime;

@Service
@AllArgsConstructor
public class TransactionServiceImpl implements TransactionService {

    private final CreateTransactionUseCase createTransactionUseCase;
    private final TransactionQueryService transactionQueryService;

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindLastTransactions")
    @Override
    public Observable<TransactionResponse> findLastTransactions(String customerId,
                                                                String productType,
                                                                Integer limit) {
        return RxJava3Adapter.fluxToObservable(
                transactionQueryService.findLastTransactions(customerId, productType, limit)
        );
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackCreate")
    @Override
    public Single<TransactionResponse> createTransaction(TransactionRequest request) {
        return RxJava3Adapter.monoToSingle(createTransactionUseCase.execute(request));
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindById")
    @Override
    public Single<TransactionResponse> findTransactionById(String id) {
        return RxJava3Adapter.monoToSingle(transactionQueryService.findTransactionById(id));
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindAll")
    @Override
    public Observable<TransactionResponse> findAllTransactions() {
        return RxJava3Adapter.fluxToObservable(transactionQueryService.findAllTransactions());
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindByAccountId")
    @Override
    public Observable<TransactionResponse> findTransactionsByAccountId(String accountId) {
        return RxJava3Adapter.fluxToObservable(transactionQueryService.findTransactionsByAccountId(accountId));
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindByCreditId")
    @Override
    public Observable<TransactionResponse> findTransactionsByCreditId(String creditId) {
        return RxJava3Adapter.fluxToObservable(transactionQueryService.findTransactionsByCreditId(creditId));
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackFindByCustomerId")
    @Override
    public Observable<TransactionResponse> findTransactionsByCustomerId(String customerId) {
        return RxJava3Adapter.fluxToObservable(transactionQueryService.findTransactionsByCustomerId(customerId));
    }

    @CircuitBreaker(name = "default", fallbackMethod = "fallbackGetReport")
    @Override
    public Observable<TransactionResponse> getTransactionReport(String customerId,
                                                                String productType,
                                                                OffsetDateTime from,
                                                                OffsetDateTime to) {
        return RxJava3Adapter.fluxToObservable(
                transactionQueryService.getTransactionReport(customerId, productType, from, to)
        );
    }

    public Single<TransactionResponse> fallbackCreate(TransactionRequest req, Exception e) {
        return Single.error(new ServiceUnavailableException("Create"));
    }

    public Single<TransactionResponse> fallbackFindById(String id, Exception e) {
        return Single.error(new ServiceUnavailableException("FindById"));
    }

    public Observable<TransactionResponse> fallbackFindAll(Exception e) {
        return Observable.error(new ServiceUnavailableException("FindAll"));
    }

    public Observable<TransactionResponse> fallbackFindByAccountId(String accountId, Exception e) {
        return Observable.error(new ServiceUnavailableException("FindByAccountId"));
    }

    public Observable<TransactionResponse> fallbackFindByCreditId(String creditId, Exception e) {
        return Observable.error(new ServiceUnavailableException("FindByCreditId"));
    }

    public Observable<TransactionResponse> fallbackFindByCustomerId(String customerId, Exception e) {
        return Observable.error(new ServiceUnavailableException("FindByCustomerId"));
    }

    public Observable<TransactionResponse> fallbackGetReport(String customerId,
                                                             String productType,
                                                             OffsetDateTime from,
                                                             OffsetDateTime to,
                                                             Exception e) {
        return Observable.error(new ServiceUnavailableException("GetReport"));
    }

    public Observable<TransactionResponse> fallbackFindLastTransactions(String customerId,
                                                                        String productType,
                                                                        Integer limit,
                                                                        Exception e) {
        return Observable.error(new ServiceUnavailableException("FindLastTransactions"));
    }
}
