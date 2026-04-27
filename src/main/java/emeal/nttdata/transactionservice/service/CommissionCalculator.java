package emeal.nttdata.transactionservice.service;

import reactor.core.publisher.Mono;

public interface CommissionCalculator {
    Mono<Double> calculate(String productId);
}