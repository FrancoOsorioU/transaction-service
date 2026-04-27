package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.AccountConfigQueryPort;
import emeal.nttdata.transactionservice.utils.GlobalConstants;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class DebitCardPaymentValidator implements TransactionValidator {

    private final AccountConfigQueryPort accountConfigQueryPort;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.DEBIT_CARD_PAYMENT;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getProductId() == null || request.getProductId().isBlank()) {
            return Mono.error(new BusinessRuleException("DEBIT_CARD_PAYMENT requiere productId"));
        }

        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto del pago con tarjeta de debito debe ser mayor a 0"));
        }

        if (request.getProductType() != TransactionRequest.ProductTypeEnum.DEBIT_CARD) {
            return Mono.error(new BusinessRuleException(
                    "DEBIT_CARD_PAYMENT solo aplica a cuentas bancarias asociadas a una tarjeta de debito"
            ));
        }

        return accountConfigQueryPort.getByProductId(request.getProductId())
                .switchIfEmpty(Mono.error(new BusinessRuleException("Configuracion de cuenta no encontrada")))
                .flatMap(config -> {
                    if (Boolean.FALSE.equals(config.getHasDebitCard())) {
                        return Mono.error(new BusinessRuleException(
                                "La cuenta no tiene una tarjeta de debito asociada"
                        ));
                    }

                    if (!GlobalConstants.STT_ACTIV.equals(config.getDebitCardStatus())) {
                        return Mono.error(new BusinessRuleException(
                                "La tarjeta de debito debe estar activa (ACTIVE)"
                        ));
                    }
                    return Mono.empty();
                });
    }
}
