package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.exception.TransactionNotFoundException;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionQueryServiceImplTest {

    @Mock
    private TransactionStorePort transactionStorePort;

    @Mock
    private TransactionMapper mapper;

    @InjectMocks
    private TransactionQueryServiceImpl service;

    @Test
    void shouldFindTransactionByIdSuccessfully() {
        TransactionDocument document = TransactionDocument.builder().id("tx-1").build();
        TransactionResponse response = new TransactionResponse().id("tx-1");

        when(transactionStorePort.findById("tx-1")).thenReturn(Mono.just(document));
        when(mapper.toResponse(document)).thenReturn(response);

        StepVerifier.create(service.findTransactionById("tx-1"))
                .expectNext(response)
                .verifyComplete();

        verify(transactionStorePort).findById("tx-1");
        verify(mapper).toResponse(document);
    }

    @Test
    void shouldFailWhenTransactionIsNotFound() {
        when(transactionStorePort.findById("missing")).thenReturn(Mono.empty());

        StepVerifier.create(service.findTransactionById("missing"))
                .expectError(TransactionNotFoundException.class)
                .verify();
    }

    @Test
    void shouldReturnAllTransactions() {
        TransactionDocument first = TransactionDocument.builder().id("tx-1").build();
        TransactionDocument second = TransactionDocument.builder().id("tx-2").build();

        when(transactionStorePort.findAll()).thenReturn(Flux.just(first, second));
        when(mapper.toResponse(any(TransactionDocument.class))).thenAnswer(invocation ->
                new TransactionResponse().id(((TransactionDocument) invocation.getArgument(0)).getId()));

        StepVerifier.create(service.findAllTransactions())
                .expectNextMatches(response -> "tx-1".equals(response.getId()))
                .expectNextMatches(response -> "tx-2".equals(response.getId()))
                .verifyComplete();
    }

    @Test
    void shouldReturnTransactionsByAccountAndCredit() {
        TransactionDocument accountDocument = TransactionDocument.builder().id("acc-tx").build();
        TransactionDocument creditDocument = TransactionDocument.builder().id("cred-tx").build();

        when(transactionStorePort.findByProductIdAndProductType("account-1", "ACCOUNT"))
                .thenReturn(Flux.just(accountDocument));
        when(transactionStorePort.findByProductIdAndProductType("credit-1", "CREDIT"))
                .thenReturn(Flux.just(creditDocument));
        when(mapper.toResponse(any(TransactionDocument.class))).thenAnswer(invocation ->
                new TransactionResponse().id(((TransactionDocument) invocation.getArgument(0)).getId()));

        StepVerifier.create(service.findTransactionsByAccountId("account-1"))
                .expectNextMatches(response -> "acc-tx".equals(response.getId()))
                .verifyComplete();

        StepVerifier.create(service.findTransactionsByCreditId("credit-1"))
                .expectNextMatches(response -> "cred-tx".equals(response.getId()))
                .verifyComplete();
    }

    @Test
    void shouldReturnTransactionsByCustomerAndReport() {
        TransactionDocument customerDocument = TransactionDocument.builder().id("cust-tx").build();
        OffsetDateTime from = OffsetDateTime.now().minusDays(2);
        OffsetDateTime to = OffsetDateTime.now();

        when(transactionStorePort.findByCustomerId("customer-1")).thenReturn(Flux.just(customerDocument));
        when(transactionStorePort.findByCustomerIdAndProductTypeAndCreatedAtBetween(
                eq("customer-1"), eq("ACCOUNT"), eq(from.toInstant()), eq(to.toInstant())
        )).thenReturn(Flux.just(customerDocument));
        when(mapper.toResponse(customerDocument)).thenReturn(new TransactionResponse().id("cust-tx"));

        StepVerifier.create(service.findTransactionsByCustomerId("customer-1"))
                .expectNextMatches(response -> "cust-tx".equals(response.getId()))
                .verifyComplete();

        StepVerifier.create(service.getTransactionReport("customer-1", "ACCOUNT", from, to))
                .expectNextMatches(response -> "cust-tx".equals(response.getId()))
                .verifyComplete();
    }

    @Test
    void shouldLimitLastTransactionsUsingDefaultLimitWhenInputIsInvalid() {
        List<TransactionDocument> documents = IntStream.rangeClosed(1, 12)
                .mapToObj(index -> TransactionDocument.builder().id("tx-" + index).build())
                .toList();

        when(transactionStorePort.findByCustomerIdAndProductTypeOrderByCreatedAtDesc("customer-1", "ACCOUNT"))
                .thenReturn(Flux.fromIterable(documents));
        when(mapper.toResponse(any(TransactionDocument.class))).thenAnswer(invocation ->
                new TransactionResponse().id(((TransactionDocument) invocation.getArgument(0)).getId()));

        StepVerifier.create(service.findLastTransactions("customer-1", "ACCOUNT", 0))
                .expectNextCount(10)
                .verifyComplete();

        verify(transactionStorePort).findByCustomerIdAndProductTypeOrderByCreatedAtDesc("customer-1", "ACCOUNT");
    }
}
