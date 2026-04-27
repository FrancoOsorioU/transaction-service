package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.DebitCardPaymentPort;
import emeal.nttdata.transactionservice.port.out.ThirdPartyPaymentPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionCreationStrategiesTest {

    @Mock
    private CommissionCalculator commissionCalculator;

    @Mock
    private TransactionMapper mapper;

    @Mock
    private DebitCardPaymentPort debitCardPaymentPort;

    @Mock
    private ThirdPartyPaymentPort thirdPartyPaymentPort;

    private CommissionedTransactionCreationStrategy commissionedStrategy;
    private ConsumptionTransactionCreationStrategy consumptionStrategy;
    private DebitCardPaymentTransactionCreationStrategy debitCardPaymentStrategy;
    private ThirdPartyPaymentTransactionCreationStrategy thirdPartyPaymentStrategy;

    @BeforeEach
    void setUp() {
        commissionedStrategy = new CommissionedTransactionCreationStrategy(commissionCalculator, mapper);
        consumptionStrategy = new ConsumptionTransactionCreationStrategy(mapper);
        debitCardPaymentStrategy = new DebitCardPaymentTransactionCreationStrategy(debitCardPaymentPort, mapper);
        thirdPartyPaymentStrategy = new ThirdPartyPaymentTransactionCreationStrategy(thirdPartyPaymentPort, mapper);
    }

    @Test
    void commissionedStrategyShouldCalculateCommissionAndMapDocument() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.DEPOSIT);
        TransactionDocument document = TransactionDocument.builder().productId("product-1").build();

        when(commissionCalculator.calculate("product-1")).thenReturn(Mono.just(2.5));
        when(mapper.toDocumentForCreate(request, 2.5)).thenReturn(document);

        assertTrue(commissionedStrategy.supports(request));
        assertFalse(commissionedStrategy.supports(request(TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT)));

        StepVerifier.create(commissionedStrategy.create(request))
                .expectNext(document)
                .verifyComplete();

        verify(commissionCalculator).calculate("product-1");
        verify(mapper).toDocumentForCreate(request, 2.5);
    }

    @Test
    void consumptionStrategyShouldMapDocumentSuccessfully() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.CONSUMPTION);
        TransactionDocument document = TransactionDocument.builder().productId("product-1").build();

        when(mapper.toDocumentForCreate(request, 0.0)).thenReturn(document);

        assertTrue(consumptionStrategy.supports(request));
        assertFalse(consumptionStrategy.supports(request(TransactionRequest.TransactionTypeEnum.WITHDRAWAL)));

        StepVerifier.create(consumptionStrategy.create(request))
                .expectNext(document)
                .verifyComplete();
    }

    @Test
    void debitCardPaymentStrategyShouldProcessPaymentBeforeMapping() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT);
        TransactionDocument document = TransactionDocument.builder().productId("product-1").build();

        when(debitCardPaymentPort.processPayment("product-1", 80.0)).thenReturn(Mono.empty());
        when(mapper.toDocumentForCreate(request, 0.0)).thenReturn(document);

        assertTrue(debitCardPaymentStrategy.supports(request));
        assertFalse(debitCardPaymentStrategy.supports(request(TransactionRequest.TransactionTypeEnum.DEPOSIT)));

        StepVerifier.create(debitCardPaymentStrategy.create(request))
                .expectNext(document)
                .verifyComplete();

        verify(debitCardPaymentPort).processPayment("product-1", 80.0);
    }

    @Test
    void thirdPartyPaymentStrategyShouldProcessPaymentBeforeMapping() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT)
                .targetProductId("credit-1");
        TransactionDocument document = TransactionDocument.builder().productId("product-1").build();

        when(thirdPartyPaymentPort.processPayment("credit-1", 80.0)).thenReturn(Mono.empty());
        when(mapper.toDocumentForCreate(request, 0.0)).thenReturn(document);

        assertTrue(thirdPartyPaymentStrategy.supports(request));
        assertFalse(thirdPartyPaymentStrategy.supports(request(TransactionRequest.TransactionTypeEnum.CONSUMPTION)));

        StepVerifier.create(thirdPartyPaymentStrategy.create(request))
                .expectNext(document)
                .verifyComplete();

        verify(thirdPartyPaymentPort).processPayment("credit-1", 80.0);
    }

    private TransactionRequest request(TransactionRequest.TransactionTypeEnum transactionType) {
        return new TransactionRequest()
                .customerId("customer-1")
                .productId("product-1")
                .productType(TransactionRequest.ProductTypeEnum.ACCOUNT)
                .transactionType(transactionType)
                .amount(80.0);
    }
}
