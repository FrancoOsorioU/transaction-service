package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class ConsumptionTransactionCreationStrategy implements TransactionCreationStrategy {

    private final TransactionMapper mapper;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.CONSUMPTION;
    }

    @Override
    public Mono<TransactionDocument> create(TransactionRequest request) {
        return Mono.just(mapper.toDocumentForCreate(request, 0.0));
    }
}
