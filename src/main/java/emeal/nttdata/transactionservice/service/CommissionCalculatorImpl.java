package emeal.nttdata.transactionservice.service;

import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import emeal.nttdata.transactionservice.exception.BusinessRuleException;
import emeal.nttdata.transactionservice.model.TransactionRequest;
import emeal.nttdata.transactionservice.port.out.AccountConfigQueryPort;
import emeal.nttdata.transactionservice.port.out.TransactionStorePort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;

@Component
@RequiredArgsConstructor
public class CommissionCalculatorImpl implements CommissionCalculator {

    private final TransactionStorePort transactionStorePort;
    private final AccountConfigQueryPort accountConfigQueryPort;

    @Override
    public Mono<Double> calculate(String productId) {
        ZoneId zone = ZoneId.systemDefault();

        Instant start = LocalDate.now(zone)
                .withDayOfMonth(1)
                .atStartOfDay(zone)
                .toInstant();

        Instant end = LocalDate.now(zone)
                .withDayOfMonth(LocalDate.now(zone).lengthOfMonth())
                .atTime(LocalTime.MAX)
                .atZone(zone)
                .toInstant();

        return accountConfigQueryPort.getByProductId(productId)
                .flatMap(config -> validateConfig(config)
                        .then(transactionStorePort.findByProductIdAndCreatedAtBetween(productId, start, end)
                                .filter(tx ->
                                        tx.getTransactionType().equals(TransactionRequest.TransactionTypeEnum.WITHDRAWAL.toString())
                                                || tx.getTransactionType().equals(TransactionRequest.TransactionTypeEnum.DEPOSIT.toString())
                                )
                                .count()
                                .map(count -> count >= config.getMaxFreeTransactions()
                                        ? config.getTransactionFee()
                                        : 0.0)));
    }

    private Mono<Void> validateConfig(AccountConfigCache config) {
        if (config.getMaxFreeTransactions() == null || config.getMaxFreeTransactions() < 0) {
            return Mono.error(new BusinessRuleException("maxFreeTransactions invalido en configuracion"));
        }

        if (config.getTransactionFee() == null || config.getTransactionFee() < 0) {
            return Mono.error(new BusinessRuleException("transactionFee invalido en configuracion"));
        }

        return Mono.empty();
    }
}
