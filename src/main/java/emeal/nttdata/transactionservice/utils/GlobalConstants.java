package emeal.nttdata.transactionservice.utils;

public class GlobalConstants {
    public static final String MSJ_NOEXISTE_CREDIT = "Transaccion no encontrada con id: ";

    public static final String TYPE_TRANS_CON = "CONSUMPTION";
    public static final String TYPE_TRANS_DEP = "DEPOSIT";
    public static final String TYPE_TRANS_RET = "WITHDRAWAL";
    public static final String TYPE_TRANS_PAY = "PAYMENT";


    public static final String TYPE_PROD_CRED_CARD = "CREDIT_CARD";
    public static final String TYPE_PROD_ACOUNT = "ACCOUNT";
    public static final String TYPE_PROD_CREDIT = "CREDIT";


    public static final String MSJ_ERR_TRAN_01 = "El monto de la transacción debe ser mayor a 0";
    public static final String MSJ_ERR_TRAN_02 = "PAGO solo aplica a productos de tipo CREDITO o TARJETA CREDITO";
    public static final String MSJ_ERR_TRAN_03 = " solo aplica a productos de tipo CUENTA BANCARIA";
    public static final String MSJ_ERR_TRAN_04 = "CONSUMO solo aplica a productos de tipo TARJETA CREDITO";

    public static final String MSJ_SERV_UNAV = "Servicio temporalmente inhabilitado: ";
    public static final String STT_ACTIV = "ACTIVE";

}
