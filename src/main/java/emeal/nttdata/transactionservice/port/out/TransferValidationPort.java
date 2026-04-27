package emeal.nttdata.transactionservice.port.out;

import reactor.core.publisher.Mono;

public interface TransferValidationPort {
    Mono<Void> validateTransfer(String sourceAccountNumber, String targetAccountNumber, Double amount);
}
