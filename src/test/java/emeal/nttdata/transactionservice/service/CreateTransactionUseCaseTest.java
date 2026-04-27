package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CreateTransactionUseCaseTest {

    @Mock
    private TransactionValidationService validationService;

    @Mock
    private TransactionCreationStrategy strategy;

    @Mock
    private TransactionStorePort transactionStorePort;

    @Mock
    private TransactionMapper mapper;

    private CreateTransactionUseCase useCase;

    @BeforeEach
    void setUp() {
        useCase = new CreateTransactionUseCase(
                validationService,
                List.of(strategy),
                transactionStorePort,
                mapper
        );
    }

    @Test
    void shouldCreateTransactionSuccessfully() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.DEPOSIT);
        TransactionDocument createdDocument = TransactionDocument.builder().productId("product-1").build();
        TransactionDocument savedDocument = TransactionDocument.builder().id("tx-1").productId("product-1").build();
        TransactionResponse response = new TransactionResponse().id("tx-1");

        when(validationService.validate(request)).thenReturn(Mono.empty());
        when(strategy.supports(request)).thenReturn(true);
        when(strategy.create(request)).thenReturn(Mono.just(createdDocument));
        when(transactionStorePort.save(createdDocument)).thenReturn(Mono.just(savedDocument));
        when(mapper.toResponse(savedDocument)).thenReturn(response);

        StepVerifier.create(useCase.execute(request))
                .expectNext(response)
                .verifyComplete();

        verify(validationService).validate(request);
        verify(strategy).supports(request);
        verify(strategy).create(request);
        verify(transactionStorePort).save(createdDocument);
        verify(mapper).toResponse(savedDocument);
    }

    @Test
    void shouldFailWhenNoCreationStrategySupportsRequest() {
        TransactionRequest request = request(TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT);

        when(validationService.validate(request)).thenReturn(Mono.empty());
        when(strategy.supports(request)).thenReturn(false);

        StepVerifier.create(Mono.defer(() -> useCase.execute(request)))
                .expectError(BusinessRuleException.class)
                .verify();

        verify(validationService).validate(request);
        verify(strategy).supports(request);
        verifyNoInteractions(transactionStorePort, mapper);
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
