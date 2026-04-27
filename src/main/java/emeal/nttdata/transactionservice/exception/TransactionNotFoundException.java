package emeal.nttdata.transactionservice.exception;

import emeal.nttdata.transactionservice.utils.GlobalConstants;
import org.springframework.http.HttpStatus;

public class TransactionNotFoundException extends BaseException {
    public TransactionNotFoundException(String id) {
        super(GlobalConstants.MSJ_NOEXISTE_CREDIT + id, HttpStatus.NOT_FOUND.value());
    }
}
