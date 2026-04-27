package emeal.nttdata.transactionservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ThirdPartyPaymentEvent {
    private String correlationId;
    private String creditId;
    private Double amount;
    private Boolean success;
    private String errorMessage;
}
