package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import reactor.core.publisher.Mono;

public interface TransactionCreationStrategy {
    boolean supports(TransactionRequest request);

    Mono<TransactionDocument> create(TransactionRequest request);
}
