package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.TransferValidationPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class TransferOutTransactionValidator implements TransactionValidator {

    private final TransferValidationPort transferValidationPort;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() == TransactionRequest.TransactionTypeEnum.TRANSFER_OUT;
    }

    @Override
    public Mono<Void> validate(TransactionRequest request) {
        if (request.getAccountNumber() == null || request.getAccountNumber().isBlank()) {
            return Mono.error(new BusinessRuleException("TRANSFER_OUT requiere accountNumber"));
        }
        if (request.getTargetAccountNumber() == null || request.getTargetAccountNumber().isBlank()) {
            return Mono.error(new BusinessRuleException("TRANSFER_OUT requiere targetAccountNumber"));
        }
        if (request.getAmount() == null || request.getAmount() <= 0) {
            return Mono.error(new BusinessRuleException("El monto de la transferencia debe ser mayor a 0"));
        }

        return transferValidationPort.validateTransfer(
                request.getAccountNumber(),
                request.getTargetAccountNumber(),
                request.getAmount()
        );
    }
}
