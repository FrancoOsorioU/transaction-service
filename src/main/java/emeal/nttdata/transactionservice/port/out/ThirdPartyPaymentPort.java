package emeal.nttdata.transactionservice.port.out;

import reactor.core.publisher.Mono;

public interface ThirdPartyPaymentPort {
    Mono<Void> processPayment(String creditId, Double amount);
}
