package emeal.nttdata.transactionservice.mapper;

import emeal.nttdata.transactionservice.document.TransactionDocument;
import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import emeal.nttdata.transactionservice.dto.FindAccountByIdResponseEvent;
import emeal.nttdata.transactionservice.dto.YankiPaymentCompletedEvent;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.model.TransactionResponse;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

@Component
public class TransactionMapper {

    public TransactionDocument toDocumentForCreate(TransactionRequest request, Double commission) {
        return TransactionDocument.builder()
                .customerId(request.getCustomerId())
                .productId(request.getProductId())
                .productType(request.getProductType().getValue())
                .transactionType(request.getTransactionType().getValue())
                .amount(request.getAmount())
                .commission(commission != null ? commission : 0.0)
                .accountNumber(request.getAccountNumber())
                .targetAccountNumber(request.getTargetAccountNumber())
                .targetProductId(request.getTargetProductId())
                .description(request.getDescription() != null ? request.getDescription() : "")
                .correlativoId(request.getCorrelativoId())
                .createdAt(Instant.now())
                .build();
    }

    public TransactionResponse toResponse(TransactionDocument document) {
        return new TransactionResponse()
                .id(document.getId())
                .customerId(document.getCustomerId())
                .productId(document.getProductId())
                .productType(TransactionResponse.ProductTypeEnum.fromValue(document.getProductType()))
                .transactionType(TransactionResponse.TransactionTypeEnum.fromValue(document.getTransactionType()))
                .accountNumber(document.getAccountNumber())
                .targetAccountNumber(document.getTargetAccountNumber())
                .amount(document.getAmount())
                .commission(document.getCommission())
                .description(document.getDescription())
                .correlativoId(document.getCorrelativoId())
                .createdAt(document.getCreatedAt() != null
                        ? OffsetDateTime.ofInstant(document.getCreatedAt(), ZoneOffset.UTC)
                        : null);
    }

    public TransactionDocument toDocumentForYankiPayment(YankiPaymentCompletedEvent event) {
        return TransactionDocument.builder()
                .customerId(event.getCustomerId())
                .productId(event.getProductId())
                .productType(event.getProductType())
                .transactionType(event.getTransactionType())
                .amount(event.getAmount())
                .commission(0.0)
                .description(event.getDescription())
                .targetProductId(event.getTargetProductId())
                .createdAt(Instant.now())
                .build();
    }

    public AccountConfigCache toAccountConfigCache(FindAccountByIdResponseEvent response) {
        return AccountConfigCache.builder()
                .productId(response.getProductId())
                .accountId(response.getAccountId())
                .accountNumber(response.getAccountNumber())
                .maxFreeTransactions(response.getMaxFreeTransactions())
                .transactionFee(response.getTransactionFee())
                .allowedMovementDay(response.getAllowedMovementDay())
                .monthlyMovementLimit(response.getMonthlyMovementLimit())
                .currentMonthMovements(response.getCurrentMonthMovements())
                .status(response.getStatus())
                .hasDebitCard(response.getHasDebitCard())
                .debitCardStatus(response.getDebitCardStatus())
                .build();
    }
}
