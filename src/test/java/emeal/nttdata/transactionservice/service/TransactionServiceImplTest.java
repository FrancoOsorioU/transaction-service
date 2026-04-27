package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import io.reactivex.rxjava3.core.BackpressureStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.adapter.rxjava.RxJava3Adapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionServiceImplTest {

    @Mock
    private CreateTransactionUseCase createTransactionUseCase;

    @Mock
    private TransactionQueryService transactionQueryService;

    @InjectMocks
    private TransactionServiceImpl service;

    @Test
    void shouldExposeCreateTransactionAsSingleUsingRxJava3Adapter() {
        TransactionRequest request = new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1")
                .transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT);
        TransactionResponse response = new TransactionResponse().id("tx-1");

        when(createTransactionUseCase.execute(request)).thenReturn(Mono.just(response));

        StepVerifier.create(RxJava3Adapter.singleToMono(service.createTransaction(request)))
                .expectNext(response)
                .verifyComplete();

        verify(createTransactionUseCase).execute(request);
    }

    @Test
    void shouldExposeFindLastTransactionsAsObservable() {
        TransactionResponse first = new TransactionResponse().id("tx-1");
        TransactionResponse second = new TransactionResponse().id("tx-2");

        when(transactionQueryService.findLastTransactions("customer-1", "ACCOUNT", 5))
                .thenReturn(Flux.just(first, second));

        StepVerifier.create(RxJava3Adapter.observableToFlux(
                service.findLastTransactions("customer-1", "ACCOUNT", 5),
                BackpressureStrategy.BUFFER
        ))
                .expectNext(first, second)
                .verifyComplete();

        verify(transactionQueryService).findLastTransactions("customer-1", "ACCOUNT", 5);
    }
}
