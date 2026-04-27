package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class PaymentTransactionValidator implements TransactionValidator {

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.PAYMENT;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getProductType() != TransactionRequest.ProductTypeEnum.CREDIT
                && request.getProductType() != TransactionRequest.ProductTypeEnum.CREDIT_CARD) {
            return Mono.error(new BusinessRuleException("PAYMENT solo aplica a creditos o tarjetas de credito"));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto del pago debe ser mayor a 0"));
        }
        return Mono.empty();
    }
}
