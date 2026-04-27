package emeal.nttdata.transactionservice.adapterDelegate;

import emeal.nttdata.transactionservice.api.TransactionsApiDelegate;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.service.ReactiveResilienceExecutor;
import emeal.nttdata.transactionservice.service.TransactionService;
import io.reactivex.rxjava3.core.BackpressureStrategy;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.adapter.rxjava.RxJava3Adapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;

@Component
@RequiredArgsConstructor
public class TransactionApiDelegateImpl implements TransactionsApiDelegate {

    private final TransactionService service;
    private final ReactiveResilienceExecutor resilienceExecutor;

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> findLastTransactions(
            String customerId,
            String productType,
            Integer limit,
            ServerWebExchange exchange) {

        Flux<TransactionResponse> response =
                RxJava3Adapter.flowableToFlux(
                                service.findLastTransactions(customerId, productType, limit)
                                        .toFlowable(BackpressureStrategy.BUFFER)
                        )
                        .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(response));
    }

    @Override
    public Mono<ResponseEntity<TransactionResponse>> createTransaction(
            Mono<TransactionRequest> transactionRequest,
            ServerWebExchange exchange) {

        return transactionRequest
                .flatMap(request ->
                        Mono.fromCompletionStage(
                                service.createTransaction(request)
                                        .toCompletionStage()
                        )
                )
                .transform(resilienceExecutor::runMono)
                .map(response -> ResponseEntity.status(HttpStatus.CREATED).body(response));
    }

    @Override
    public Mono<ResponseEntity<TransactionResponse>> findTransactionById(
            String id,
            ServerWebExchange exchange) {

        return Mono.fromCompletionStage(
                        service.findTransactionById(id)
                                .toCompletionStage()
                )
                .transform(resilienceExecutor::runMono)
                .map(ResponseEntity::ok);
    }

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> findAllTransactions(
            ServerWebExchange exchange) {

        Flux<TransactionResponse> flux = RxJava3Adapter.observableToFlux(
                        service.findAllTransactions(),
                        BackpressureStrategy.BUFFER
                )
                .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(flux));
    }

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> findTransactionsByAccountId(
            String accountId,
            ServerWebExchange exchange) {

        Flux<TransactionResponse> flux = RxJava3Adapter.observableToFlux(
                        service.findTransactionsByAccountId(accountId),
                        BackpressureStrategy.BUFFER
                )
                .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(flux));
    }

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> findTransactionsByCreditId(
            String creditId,
            ServerWebExchange exchange) {

        Flux<TransactionResponse> flux = RxJava3Adapter.observableToFlux(
                        service.findTransactionsByCreditId(creditId),
                        BackpressureStrategy.BUFFER
                )
                .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(flux));
    }

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> findTransactionsByCustomerId(
            String customerId,
            ServerWebExchange exchange) {

        Flux<TransactionResponse> flux = RxJava3Adapter.observableToFlux(
                        service.findTransactionsByCustomerId(customerId),
                        BackpressureStrategy.BUFFER
                )
                .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(flux));
    }

    @Override
    public Mono<ResponseEntity<Flux<TransactionResponse>>> getTransactionReport(
            String customerId,
            String productType,
            OffsetDateTime from,
            OffsetDateTime to,
            ServerWebExchange exchange) {

        Flux<TransactionResponse> flux = RxJava3Adapter.observableToFlux(
                        service.getTransactionReport(customerId, productType, from, to),
                        BackpressureStrategy.BUFFER
                )
                .transform(resilienceExecutor::runFlux);

        return Mono.just(ResponseEntity.ok(flux));
    }

}
