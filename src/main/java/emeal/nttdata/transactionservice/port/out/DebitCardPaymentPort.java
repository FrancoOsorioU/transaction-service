package emeal.nttdata.transactionservice.port.out;

import reactor.core.publisher.Mono;

public interface DebitCardPaymentPort {
    Mono<Void> processPayment(String accountId, Double amount);
}
