package emeal.nttdata.transactionservice.port.out;

import reactor.core.publisher.Mono;

public interface DebtCheckPort {
    Mono<Void> ensureCustomerHasNoOverdueDebt(String customerId);
}
