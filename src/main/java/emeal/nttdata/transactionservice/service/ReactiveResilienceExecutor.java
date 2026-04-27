package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.ServiceUnavailableException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.circuitbreaker.ReactiveCircuitBreaker;
import org.springframework.cloud.client.circuitbreaker.ReactiveCircuitBreakerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
@Slf4j
public class ReactiveResilienceExecutor {

    static final String DEFAULT_CIRCUIT_BREAKER = "default";

    private final ReactiveCircuitBreaker circuitBreaker;
    private final String serviceName;

    public ReactiveResilienceExecutor(
            ObjectProvider<ReactiveCircuitBreakerFactory<?, ?>> circuitBreakerFactoryProvider,
            @Value("${spring.application.name:account-service}") String serviceName) {
        this.serviceName = serviceName;
        ReactiveCircuitBreakerFactory<?, ?> circuitBreakerFactory = circuitBreakerFactoryProvider.getIfAvailable();
        if (circuitBreakerFactory != null) {
            this.circuitBreaker = circuitBreakerFactory.create(DEFAULT_CIRCUIT_BREAKER);
        } else {
            log.warn(
                    "No reactive circuit breaker factory available. "
                            + "ReactiveResilienceExecutor will run without circuit breaker protection."
            );
            this.circuitBreaker = null;
        }
    }

    public <T> Mono<T> runMono(Mono<T> publisher) {
        if (circuitBreaker == null) {
            return publisher;
        }
        return circuitBreaker.run(
                publisher,
                throwable -> Mono.error(new ServiceUnavailableException(serviceName))
        );
    }

    public <T> Flux<T> runFlux(Flux<T> publisher) {
        if (circuitBreaker == null) {
            return publisher;
        }
        return circuitBreaker.run(
                publisher,
                throwable -> Flux.error(new ServiceUnavailableException(serviceName))
        );
    }
}
