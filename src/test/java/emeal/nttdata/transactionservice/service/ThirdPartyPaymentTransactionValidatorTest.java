package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.DebtCheckPort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ThirdPartyPaymentTransactionValidatorTest {

    @Mock
    private DebtCheckPort debtCheckPort;

    @InjectMocks
    private ThirdPartyPaymentTransactionValidator validator;

    @Test
    void shouldValidateSuccessfulThirdPartyPayment() {
        TransactionRequest request = request();

        when(debtCheckPort.ensureCustomerHasNoOverdueDebt("customer-1")).thenReturn(Mono.empty());

        assertTrue(validator.supports(request));
        assertFalse(validator.supports(request().transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT)));

        StepVerifier.create(validator.validate(request))
                .verifyComplete();

        verify(debtCheckPort).ensureCustomerHasNoOverdueDebt("customer-1");
    }

    @Test
    void shouldRejectMissingTargetProductId() {
        TransactionRequest request = request().targetProductId(" ");

        StepVerifier.create(validator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    private TransactionRequest request() {
        return new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1")
                .transactionType(TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT)
                .targetProductId("credit-1")
                .amount(45.0);
    }
}
