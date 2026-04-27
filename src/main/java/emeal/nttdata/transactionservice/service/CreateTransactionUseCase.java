package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class CreateTransactionUseCase {

    private final TransactionValidationService validationService;
    private final List<TransactionCreationStrategy> creationStrategies;
    private final TransactionStorePort transactionStorePort;
    private final TransactionMapper mapper;

    public Mono<TransactionResponse> execute(TransactionRequest request) {
        log.info("Entrando a CreateTransactionUseCase.execute con request: {}", request);
        return validationService.validate(request)
                .then(Mono.defer(() -> {
                    TransactionCreationStrategy strategy = resolveStrategy(request);
                    log.info(
                            "Strategy seleccionada en CreateTransactionUseCase.execute: {}",
                            strategy.getClass().getSimpleName()
                    );
                    return strategy.create(request)
                            .doOnNext(document ->
                                    log.info("Documento generado por strategy {}: {}",
                                            strategy.getClass().getSimpleName(), document));
                }))
                .flatMap(transactionStorePort::save)
                .map(mapper::toResponse);
    }

    private TransactionCreationStrategy resolveStrategy(TransactionRequest request) {
        return creationStrategies.stream()
                .filter(strategy -> strategy.supports(request))
                .findFirst()
                .orElseThrow(() -> new BusinessRuleException(
                        "No existe estrategia de creacion para el tipo de transaccion: "
                                + request.getTransactionType().getValue()
                ));
    }
}
