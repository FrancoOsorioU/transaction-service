package emeal.nttdata.transactionservice.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FindAccountByIdResponseEvent {
    private String correlationId;
    private Boolean success;
    private String message;
    private String productId;
    private Integer maxFreeTransactions;
    private Double transactionFee;
    private String accountId;
    private String accountNumber;
    private Integer allowedMovementDay;
    private Integer monthlyMovementLimit;
    private Integer currentMonthMovements;
    private String status;
    private Boolean hasDebitCard;
    private String debitCardStatus;
}
