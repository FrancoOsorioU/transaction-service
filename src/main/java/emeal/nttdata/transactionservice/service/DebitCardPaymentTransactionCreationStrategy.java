package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.DebitCardPaymentPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class DebitCardPaymentTransactionCreationStrategy implements TransactionCreationStrategy {

    private final DebitCardPaymentPort debitCardPaymentPort;
    private final TransactionMapper mapper;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT;
    }

    @Override
    public Mono<TransactionDocument> create(TransactionRequest request) {
        return debitCardPaymentPort.processPayment(request.getProductId(), request.getAmount())
                .thenReturn(mapper.toDocumentForCreate(request, 0.0));
    }
}
