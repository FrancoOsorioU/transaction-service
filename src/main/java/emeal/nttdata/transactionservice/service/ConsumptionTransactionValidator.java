package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class ConsumptionTransactionValidator implements TransactionValidator {

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.CONSUMPTION;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getProductType() != TransactionRequest.ProductTypeEnum.CREDIT_CARD) {
            return Mono.error(new BusinessRuleException("CONSUMPTION solo aplica a tarjetas de credito (CREDIT_CARD)"));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto del consumo debe ser mayor a 0"));
        }
        return Mono.empty();
    }
}
