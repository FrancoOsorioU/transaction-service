package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.ThirdPartyPaymentPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class ThirdPartyPaymentTransactionCreationStrategy implements TransactionCreationStrategy {

    private final ThirdPartyPaymentPort thirdPartyPaymentPort;
    private final TransactionMapper mapper;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT;
    }

    @Override
    public Mono<TransactionDocument> create(TransactionRequest request) {
        return thirdPartyPaymentPort.processPayment(request.getTargetProductId(), request.getAmount())
                .thenReturn(mapper.toDocumentForCreate(request, 0.0));
    }
}
