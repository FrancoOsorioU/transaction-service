package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.port.out.AccountConfigQueryPort;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CommissionCalculatorImplTest {

    @Mock
    private TransactionStorePort transactionStorePort;

    @Mock
    private AccountConfigQueryPort accountConfigQueryPort;

    @InjectMocks
    private CommissionCalculatorImpl calculator;

    @Test
    void shouldReturnCommissionWhenFreeTransactionsAreExceeded() {
        AccountConfigCache config = AccountConfigCache.builder()
                .maxFreeTransactions(1)
                .transactionFee(3.5)
                .build();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.just(config));
        when(transactionStorePort.findByProductIdAndCreatedAtBetween(eq("product-1"), any(), any()))
                .thenReturn(Flux.just(
                        TransactionDocument.builder().transactionType("DEPOSIT").build(),
                        TransactionDocument.builder().transactionType("CONSUMPTION").build(),
                        TransactionDocument.builder().transactionType("WITHDRAWAL").build()
                ));

        StepVerifier.create(calculator.calculate("product-1"))
                .expectNext(3.5)
                .verifyComplete();

        verify(accountConfigQueryPort).getByProductId("product-1");
        verify(transactionStorePort).findByProductIdAndCreatedAtBetween(eq("product-1"), any(), any());
    }

    @Test
    void shouldReturnZeroCommissionWhenFreeTransactionsRemain() {
        AccountConfigCache config = AccountConfigCache.builder()
                .maxFreeTransactions(5)
                .transactionFee(3.5)
                .build();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.just(config));
        when(transactionStorePort.findByProductIdAndCreatedAtBetween(eq("product-1"), any(), any()))
                .thenReturn(Flux.just(TransactionDocument.builder().transactionType("DEPOSIT").build()));

        StepVerifier.create(calculator.calculate("product-1"))
                .expectNext(0.0)
                .verifyComplete();
    }

    @Test
    void shouldFailWhenAccountConfigurationIsInvalid() {
        AccountConfigCache config = AccountConfigCache.builder()
                .maxFreeTransactions(-1)
                .transactionFee(3.5)
                .build();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.just(config));
        when(transactionStorePort.findByProductIdAndCreatedAtBetween(eq("product-1"), any(), any()))
                .thenReturn(Flux.empty());

        StepVerifier.create(calculator.calculate("product-1"))
                .expectError(BusinessRuleException.class)
                .verify();
    }
}
