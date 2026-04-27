package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.AccountConfigQueryPort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DebitCardPaymentValidatorTest {

    @Mock
    private AccountConfigQueryPort accountConfigQueryPort;

    @InjectMocks
    private DebitCardPaymentValidator validator;

    @Test
    void shouldValidateSuccessfulDebitCardPayment() {
        TransactionRequest request = request();
        AccountConfigCache config = AccountConfigCache.builder()
                .hasDebitCard(true)
                .debitCardStatus("ACTIVE")
                .build();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.just(config));

        assertTrue(validator.supports(request));
        assertFalse(validator.supports(request().transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT)));

        StepVerifier.create(validator.validate(request))
                .verifyComplete();

        verify(accountConfigQueryPort).getByProductId("product-1");
    }

    @Test
    void shouldFailWhenAccountConfigurationIsNotFound() {
        TransactionRequest request = request();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.empty());

        StepVerifier.create(validator.validate(request))
                .expectErrorSatisfies(error -> {
                    assertInstanceOf(BusinessRuleException.class, error);
                    assertEquals("Configuracion de cuenta no encontrada", error.getMessage());
                })
                .verify();
    }

    @Test
    void shouldFailWhenAccountDoesNotHaveAssociatedDebitCard() {
        TransactionRequest request = request();
        AccountConfigCache config = AccountConfigCache.builder()
                .hasDebitCard(false)
                .debitCardStatus("ACTIVE")
                .build();

        when(accountConfigQueryPort.getByProductId("product-1")).thenReturn(Mono.just(config));

        StepVerifier.create(validator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    private TransactionRequest request() {
        return new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1")
                .productType(TransactionRequest.ProductTypeEnum.DEBIT_CARD)
                .transactionType(TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT)
                .amount(90.0);
    }
}
