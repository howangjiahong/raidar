//package com.fulan.ods.addition.sum;
//
//import com.fulan.core.base.constants.Constants;
//import com.fulan.core.base.util.PrintLogUtil;
//import com.fulan.hbase.dao.HbaseOperation;
//import com.fulan.hbase.util.PrintLogUtil_V2;
//import com.fulan.ods.addition.chain.AbstractChainHandler;
//import com.fulan.ods.exception.SourceErrorUtil;
//import com.fulan.ods.model.SourceRecord;
//import org.apache.hadoop.hbase.CompareOperator;
//import scala.Tuple2;
//
//import java.math.BigDecimal;
//import java.util.ArrayList;
//import java.util.HashMap;
//import java.util.List;
//import java.util.Map;
//
//public class CalculatePrplclaimlossMoneyHandler extends AbstractChainHandler {
//    public static String sourceSystemCode = "CLMBUSI";
//    public static String sourceTableName = "PRPLCLAIMLOSS_SUM";
//
//    @Override
//    protected void handler(Map<String, Object> context, Map<String, Object> result) {
//        List<SourceRecord> sourceRecordList = (List<SourceRecord>) context.get("sourceRecordList");
//        List<SourceRecord> reusltList=new ArrayList<SourceRecord>();
//        for (SourceRecord requestSource : sourceRecordList) {
//            try
//            {
//                if (requestSource.isStop()||requestSource.isExpire()) {
//                    continue;
//                }
//                if(!requestSource.getSourceSystem().equals(this.sourceSystemCode)){
//                    continue;
//                }
//                if(!requestSource.getTableName().equals(this.sourceTableName)){
//                    continue;
//                }
//                /**
//                 * 将在库的sourc表中的所有money执行sum操作,并保存到source
//                 */
//                String rowkey = requestSource.getRowkey();
//                Map<String, String> rowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + sourceSystemCode+Constants.SPLIC_TOPIC
//                        +sourceTableName, rowkey);
//                Map<String, String> moneyMap = new HashMap<>();
//                for (String columnName : rowMap.keySet()) {
//                    if (columnName.startsWith(Constants.SUM_SOURCE_CLAIM_MONEY)) {
//                        moneyMap.put(columnName,rowMap.get(columnName));
//                    }
//                }
//                BigDecimal finalMoney = new BigDecimal("0");
//                for (String money : moneyMap.values()) {
//                    BigDecimal bigDecimal = new BigDecimal(money);
//                    finalMoney = finalMoney.add(bigDecimal);
//                }
//                /**
//                 * 将在库的prplclaimloss的同一个报案号,立案号,标识类型下的流水数据的最大scn赋值给scn
//                 */
//                Map<String, String> prplcliamlossScnMap = new HashMap<>();
//                for (String columnName : rowMap.keySet()) {
//                    if (columnName.startsWith(Constants.SUM_SOURCE_SCN)) {
//                        String prplcliamlossScn = rowMap.get(columnName);
//                        prplcliamlossScnMap.put(columnName,prplcliamlossScn);
//                    }
//                }
//                String maxPrplclaimlossScn = Constants.DEFALUT_SCN;
//                for (String prplclaimlossScn : prplcliamlossScnMap.values()) {
//                    if (prplclaimlossScn.compareTo(maxPrplclaimlossScn)>=1) {
//                        maxPrplclaimlossScn = prplclaimlossScn;
//                    }
//                }
//
//                /**
//                 * 将scn和 汇总后的金额保存到hbase
//                 * 保存hbase时,使用etl_upd_tm进行check,防止在库数据发生变更
//                 */
//                String etl_upd_dttm = rowMap.get(Constants.ETL_UPD_TM);
//                Map<String, String> moneyMapForSave = new HashMap<>();
//                moneyMapForSave.put("sumclaim",finalMoney.toString());
//                moneyMapForSave.put("scn",maxPrplclaimlossScn);
//                boolean saveResult = HbaseOperation.checkAndPut4Update(Constants.SOURCE_PARTION + sourceSystemCode + Constants.SPLIC_TOPIC
//                        + sourceTableName, Constants.HBASE_TABLES_FAMILY, rowkey, moneyMapForSave, etl_upd_dttm, Constants.ETL_UPD_TM, CompareOperator.EQUAL);
//
//            }
//            catch(Exception ex){
////                SourceErrorUtil.setSourceErrorCode_continue(
////                        requestSource,
////                        "initSumSourceRecord",
////                        "SOURCE-ERROR-1042",
////                        new String[]{
////                                requestSource.getSourceSystem(),
////                                requestSource.getTableName(),
////                                requestSource.getRowkey(),
////                                sourceTableNameAfterSum
////                        },
////                        ex,
////                        "");
//                continue;
//            }
//        }
//        sourceRecordList.addAll(reusltList);
//    }
//
//    public static void main(String[] args) {
//        BigDecimal bigDecimal = new BigDecimal("1");
//        PrintLogUtil.printLog(bigDecimal.toString());
//
//        bigDecimal = bigDecimal.add(new BigDecimal("221231.123123132"));
//        PrintLogUtil.printLog(bigDecimal.toString());
//
//    }
//}
