package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(MockitoExtension.class)
class BasicTransactionValidatorsTest {

    private final DepositTransactionValidator depositValidator = new DepositTransactionValidator();
    private final PaymentTransactionValidator paymentValidator = new PaymentTransactionValidator();
    private final ConsumptionTransactionValidator consumptionValidator = new ConsumptionTransactionValidator();
    private final WithdrawalTransactionValidator withdrawalValidator = new WithdrawalTransactionValidator();
    private final TransferInTransactionValidator transferInValidator = new TransferInTransactionValidator();

    @Test
    void depositValidatorShouldSupportDepositAndValidateSuccessfulFlow() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT)
                .productType(TransactionRequest.ProductTypeEnum.ACCOUNT)
                .amount(150.0);

        assertTrue(depositValidator.supports(request));
        assertFalse(depositValidator.supports(baseRequest().transactionType(TransactionRequest.TransactionTypeEnum.PAYMENT)));

        StepVerifier.create(depositValidator.validate(request))
                .verifyComplete();
    }

    @Test
    void depositValidatorShouldRejectNonPositiveAmount() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT)
                .productType(TransactionRequest.ProductTypeEnum.ACCOUNT)
                .amount(0.0);

        StepVerifier.create(depositValidator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    @Test
    void paymentValidatorShouldSupportPaymentAndRejectInvalidAmount() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.PAYMENT)
                .productType(TransactionRequest.ProductTypeEnum.CREDIT)
                .amount(-10.0);

        assertTrue(paymentValidator.supports(request));
        assertFalse(paymentValidator.supports(baseRequest().transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT)));

        StepVerifier.create(paymentValidator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    @Test
    void paymentValidatorShouldValidateSuccessfulFlow() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.PAYMENT)
                .productType(TransactionRequest.ProductTypeEnum.CREDIT_CARD)
                .amount(60.0);

        StepVerifier.create(paymentValidator.validate(request))
                .verifyComplete();
    }

    @Test
    void consumptionValidatorShouldSupportConsumptionAndValidateSuccessfulFlow() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.CONSUMPTION)
                .productType(TransactionRequest.ProductTypeEnum.CREDIT_CARD)
                .amount(75.0);

        assertTrue(consumptionValidator.supports(request));
        assertFalse(consumptionValidator.supports(baseRequest().transactionType(TransactionRequest.TransactionTypeEnum.WITHDRAWAL)));

        StepVerifier.create(consumptionValidator.validate(request))
                .verifyComplete();
    }

    @Test
    void withdrawalValidatorShouldRejectInvalidProductType() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.WITHDRAWAL)
                .productType(TransactionRequest.ProductTypeEnum.CREDIT)
                .amount(20.0);

        assertTrue(withdrawalValidator.supports(request));
        assertFalse(withdrawalValidator.supports(baseRequest().transactionType(TransactionRequest.TransactionTypeEnum.TRANSFER_IN)));

        StepVerifier.create(withdrawalValidator.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }

    @Test
    void withdrawalValidatorShouldValidateSuccessfulFlow() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.WITHDRAWAL)
                .productType(TransactionRequest.ProductTypeEnum.ACCOUNT)
                .amount(20.0);

        StepVerifier.create(withdrawalValidator.validate(request))
                .verifyComplete();
    }

    @Test
    void transferInValidatorShouldValidateSuccessfulFlow() {
        TransactionRequest request = baseRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.TRANSFER_IN)
                .accountNumber("001-123")
                .targetAccountNumber("001-456")
                .amount(55.0);

        assertTrue(transferInValidator.supports(request));
        assertFalse(transferInValidator.supports(
                baseRequest().transactionType(TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT)
        ));

        StepVerifier.create(transferInValidator.validate(request))
                .verifyComplete();
    }

    private TransactionRequest baseRequest() {
        return new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1");
    }
}
