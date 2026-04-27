package emeal.nttdata.transactionservice.port.out;

import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import reactor.core.publisher.Mono;

public interface AccountConfigQueryPort {
    Mono<AccountConfigCache> getByProductId(String productId);
}
