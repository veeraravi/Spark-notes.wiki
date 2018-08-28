import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.functions.{trim, length, when}
import org.apache.spark.sql.Column

val ardw_df = sqlContext.sql("select * from cstonedb3.ardw_trans_unbilled_keys");

val gms_merchant = sqlContext.sql("select * from cstonedb3.gms_merchant_char");
val triumph_demographics = sqlContext.sql("select * from cstonedb3.triumph_demographics"); 
val gstar_account_details = sqlContext.sql("select * from cstonedb3.gstar_account_details");
val gstar_card_details = sqlContext.sql("select * from cstonedb3.gstar_card_details"); 
val crt_currency = sqlContext.sql("select * from crt_currency");   
val crt_country = sqlContext.sql("select * from crt_country"); 
val gdr_se_characteristics = sqlContext.sql("select * from cstonedb3.gdr_se_characteristics");
val mns_demographics_ar = sqlContext.sql("select * from cstonedb3.mns_demographics_ar");
val apa_ar_demographic = sqlContext.sql("select * from cstonedb3.apa_ar_demographic");






val res =  ardw_df.select(ardw_df("trans_id").cast("int").as("pmd_ar_trans_id"),
   )




