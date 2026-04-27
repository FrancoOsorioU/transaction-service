package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionRequest.TransactionTypeEnum;
import emeal.nttdata.transactionservice.mapper.TransactionMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.EnumSet;
import java.util.Set;

@Component
@RequiredArgsConstructor
public class CommissionedTransactionCreationStrategy implements TransactionCreationStrategy {

    private static final Set<TransactionTypeEnum> SUPPORTED_TYPES = EnumSet.of(
            TransactionTypeEnum.DEPOSIT,
            TransactionTypeEnum.WITHDRAWAL,
            TransactionTypeEnum.PAYMENT,
            TransactionTypeEnum.TRANSFER_OUT,
            TransactionTypeEnum.TRANSFER_IN
    );

    private final CommissionCalculator commissionCalculator;
    private final TransactionMapper mapper;

    @Override
    public boolean supports(TransactionRequest request) {
        return request.getTransactionType() != null && SUPPORTED_TYPES.contains(request.getTransactionType());
    }

    @Override
    public Mono<TransactionDocument> create(TransactionRequest request) {
        return commissionCalculator.calculate(request.getProductId())
                .map(commission -> mapper.toDocumentForCreate(request, commission));
    }
}
