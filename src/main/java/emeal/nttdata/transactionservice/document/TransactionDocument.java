package emeal.nttdata.transactionservice.document;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Document(collection = "transactions")
@AllArgsConstructor
@NoArgsConstructor
@Setter
@Getter
@Builder
public class TransactionDocument {
    @Id
    private String id;
    private String customerId;
    private String productId;
    private String productType;
    private String transactionType;
    private Double amount;
    private Double commission;
    private String targetAccountNumber;
    private String accountNumber;
    private String description;
    private String targetProductId;
    private String correlativoId;
    private Instant createdAt;
}
