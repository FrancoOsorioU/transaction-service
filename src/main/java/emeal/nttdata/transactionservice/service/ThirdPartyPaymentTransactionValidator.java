package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.DebtCheckPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class ThirdPartyPaymentTransactionValidator implements TransactionValidator {

    private final DebtCheckPort debtCheckPort;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.THIRD_PARTY_PAYMENT;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getTargetProductId() == null || request.getTargetProductId().isBlank()) {
            return Mono.error(new BusinessRuleException(
                    "THIRD_PARTY_PAYMENT requiere targetProductId (ID del credito destino)"
            ));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto del pago debe ser mayor a 0"));
        }
        return debtCheckPort.ensureCustomerHasNoOverdueDebt(request.getCustomerId());
    }
}
