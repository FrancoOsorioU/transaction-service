package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class WithdrawalTransactionValidator implements TransactionValidator {

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.WITHDRAWAL;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getProductType() != TransactionRequest.ProductTypeEnum.ACCOUNT) {
            return Mono.error(new BusinessRuleException("WITHDRAWAL solo aplica a cuentas bancarias (ACCOUNT)"));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto del retiro debe ser mayor a 0"));
        }
        return Mono.empty();
    }
}
