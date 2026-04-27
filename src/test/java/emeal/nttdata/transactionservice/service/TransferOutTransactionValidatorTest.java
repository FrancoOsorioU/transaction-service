package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.TransferValidationPort;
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
class TransferOutTransactionValidatorTest {

    @Mock
    private TransferValidationPort transferValidationPort;

    @InjectMocks
    private TransferOutTransactionValidator validator;

    @Test
    void shouldValidateSuccessfulTransferOutFlow() {
        TransactionRequest request = request();

        when(transferValidationPort.validateTransfer("001-123", "001-456", 120.0)).thenReturn(Mono.empty());

        assertTrue(validator.supports(request));
        assertFalse(validator.supports(request().transactionType(TransactionRequest.TransactionTypeEnum.TRANSFER_IN)));

        StepVerifier.create(validator.validate(request))
                .verifyComplete();

        verify(transferValidationPort).validateTransfer("001-123", "001-456", 120.0);
    }

    @Test
    void shouldPropagateInsufficientBalanceError() {
        TransactionRequest request = request();
        BusinessRuleException error = new BusinessRuleException("Saldo insuficiente");

        when(transferValidationPort.validateTransfer("001-123", "001-456", 120.0))
                .thenReturn(Mono.error(error));

        StepVerifier.create(validator.validate(request))
                .expectErrorSatisfies(throwable -> {
                    assertInstanceOf(BusinessRuleException.class, throwable);
                    assertEquals("Saldo insuficiente", throwable.getMessage());
                })
                .verify();
    }

    @Test
    void shouldFailWhenSourceAccountNumberIsMissing() {
        TransactionRequest request = request().accountNumber(" ");

        StepVerifier.create(validator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    private TransactionRequest request() {
        return new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1")
                .transactionType(TransactionRequest.TransactionTypeEnum.TRANSFER_OUT)
                .accountNumber("001-123")
                .targetAccountNumber("001-456")
                .amount(120.0);
    }
}
