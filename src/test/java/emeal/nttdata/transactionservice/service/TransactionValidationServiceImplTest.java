package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionValidationServiceImplTest {

    @Mock
    private TransactionValidator firstValidator;

    @Mock
    private TransactionValidator secondValidator;

    private TransactionValidationServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new TransactionValidationServiceImpl(List.of(firstValidator, secondValidator));
    }

    @Test
    void shouldValidateUsingMatchingValidators() {
        TransactionRequest request = new TransactionRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.DEPOSIT);

        when(firstValidator.supports(request)).thenReturn(true);
        when(firstValidator.validate(request)).thenReturn(Mono.empty());
        when(secondValidator.supports(request)).thenReturn(false);

        StepVerifier.create(service.validate(request))
                .verifyComplete();

        verify(firstValidator).supports(request);
        verify(firstValidator).validate(request);
        verify(secondValidator).supports(request);
        verify(secondValidator, never()).validate(request);
    }

    @Test
    void shouldFailWhenNoValidatorSupportsTransactionType() {
        TransactionRequest request = new TransactionRequest()
                .transactionType(TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT);

        when(firstValidator.supports(request)).thenReturn(false);
        when(secondValidator.supports(request)).thenReturn(false);

        StepVerifier.create(service.validate(request))
                .expectError(BusinessRuleException.class)
                .verify();
    }
}
