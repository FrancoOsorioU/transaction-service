package emeal.nttdata.transactionservice.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransactionEvent {
    private String correlationId;
    private String customerId;
    private String productId;
    private String accountNumber;
    private Double amount;
    private String description;
    private String transactionType;
    private String targetProductId;
    private String productType;
    private Instant createdAt;
    private String targetAccountNumber;
}
