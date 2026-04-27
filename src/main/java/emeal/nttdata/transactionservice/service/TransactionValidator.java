package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.model.TransactionRequest;
import reactor.core.publisher.Mono;

public interface TransactionValidator {
    boolean supports(TransactionRequest request);

    Mono<Void> validate(TransactionRequest request);
}
