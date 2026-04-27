package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

@Service
@RequiredArgsConstructor
public class TransactionValidationServiceImpl implements TransactionValidationService {

    private final List<TransactionValidator> validators;

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        List<TransactionValidator> matchingValidators = validators.stream()
                .filter(validator -> validator.supports(request))
                .toList();

        if (matchingValidators.isEmpty()) {
            String transactionType = request.getTransactionType() != null
                    ? request.getTransactionType().getValue()
                    : "null";
            return Mono.error(new BusinessRuleException("Tipo de transaccion no valido: " + transactionType));
        }

        return Flux.fromIterable(matchingValidators)
                .concatMap(validator -> validator.validate(request))
                .then();
    }
}
