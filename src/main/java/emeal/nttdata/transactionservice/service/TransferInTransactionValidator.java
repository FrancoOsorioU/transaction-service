package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class TransferInTransactionValidator implements TransactionValidator {

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.TRANSFER_IN;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getAccountNumber() == null || request.getAccountNumber().isBlank()) {
            return Mono.error(new BusinessRuleException("TRANSFER_IN requiere accountNumber"));
        }
        if (request.getTargetAccountNumber() == null || request.getTargetAccountNumber().isBlank()) {
            return Mono.error(new BusinessRuleException("TRANSFER_IN requiere targetAccountNumber"));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto de la transferencia debe ser mayor a 0"));
        }
        return Mono.empty();
    }
}
