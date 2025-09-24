//package com.fulan.ods.addition.sum;
//
//import com.fulan.core.base.constants.Constants;
//import com.fulan.core.base.util.DateUtil;
//import com.fulan.core.base.util.Md5Utils;
//import com.fulan.hbase.dao.HbaseOperation;
//import com.fulan.ods.constants.JsonParsingConstants;
//import com.fulan.ods.enumeration.MessageOperType;
//import com.fulan.ods.model.SourceRecord;
//import org.apache.commons.lang.StringUtils;
//import scala.Tuple2;
//
//import java.math.BigDecimal;
//import java.util.Map;
//
//public class SumClmbusiPrplclaimlossHandler extends AbstractSourceSumHandler{
//    public SumClmbusiPrplclaimlossHandler(){
//        this.sourceSystemCode="CLMBUSI";
//        this.sourceTableNameBeforeSum="PRPLCLAIMLOSS";
//        this.sourceTableNameAfterSum="PRPLCLAIMLOSS_SUM";
//
//    }
//    @Override
//    protected void handler(Map<String, Object> context, Map<String, Object> result) {
//        super.handler(context, result);
//    }
//
//    /**
//     * 操作类型为D的数据不执行金额汇总
//     * @param requestSource  prplclaimloss
//     * @return
//     */
//    @Override
//    public Boolean filterHandler(SourceRecord requestSource) {
//        MessageOperType operationType = requestSource.getOperationType();
//        if (operationType==null||operationType== MessageOperType.DELETE) {
//            return false;
//        }
//        String lossfeetype = requestSource.getColumnValue("lossfeetype");
//        if (lossfeetype.contains(".")) {
//            return false;
//        }
//        return true;
//    }
//
//    @Override
//    public Tuple2<String, String> createSumScn(SourceRecord requestPrplclaimlossSourceRecord) {
//        /**
//         * 获取在库的 prplclaimlossSum 的scn
//         */
//        String registno = requestPrplclaimlossSourceRecord.getColumnValue("registno");
//        String claimno = requestPrplclaimlossSourceRecord.getColumnValue("claimno");
//        String lossfeetype = requestPrplclaimlossSourceRecord.getColumnValue("lossfeetype");
//        String md5Pri = Md5Utils.getMd5Pri(new String[]{registno, claimno, lossfeetype});
//        String prplcliamlossSumKey = md5Pri+Constants.ROWKEY_DEMILITER+registno+Constants.ROWKEY_DEMILITER+claimno+Constants.ROWKEY_DEMILITER+lossfeetype;
//        Map<String, String> prplcliamlossSumRowMapInHbase = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + sourceSystemCode + Constants.SPLIC_TOPIC + sourceTableNameAfterSum, prplcliamlossSumKey);
//        String prplclaimlossSumscnInHbase = prplcliamlossSumRowMapInHbase.get("scn");
//
//        /**
//         * 当前请求的source数据prplclaimloss的scn
//         */
//        String requestPrplclaimlossRowkey = requestPrplclaimlossSourceRecord.getRowkey();
//        String priority=requestPrplclaimlossSourceRecord.getOriMessage().getPriority();
//        String requestPrplclaimlossScn = requestPrplclaimlossSourceRecord.getScn();
//
//        /**
//         * 带保存的prplclaimlossSum的scn赋值规则如下:
//         * 判断当前请求的prplclaimloss数据与prplclaimlossSum的流水数据中的某一条id是否相同
//         * id相同: 判断 当前请求的prplclaimloss数据与prplclaimlossSum中相同id的scn是否相同
//         *        当前请求的prplclaimloss数据scn大:  执行后续代码的prplclaimlossSum的scn赋值规则
//         *        当前请求的prplclaimloss数据scn小:  直接返回当前请求的的prplclaimloss数据的scn
//         *        两者scn相同 : 执行后续代码的prplclaimlossSum的scn赋值规则
//         * id不同:
//         * 执行后续代码的prplclaimlossSum的scn赋值规则
//         */
//        String prplclaimlossRowkeyInPrplclaimlossSum = prplcliamlossSumRowMapInHbase.get(Constants.SUM_SOURCE_KEY + Constants.SPLIC_TOPIC + requestPrplclaimlossRowkey);
//        if (prplcliamlossSumRowMapInHbase.containsKey(prplclaimlossRowkeyInPrplclaimlossSum)) {
//            /**
//             * 当前请求的prplclaimloss数据与prplclaimlossSum的流水数据中的某一条id相同
//             */
//            String prplclaimlossScnInPrplclaimlossSum = prplcliamlossSumRowMapInHbase.get(Constants.SUM_SOURCE_SCN + Constants.SPLIC_TOPIC + requestPrplclaimlossRowkey);
//            if (requestPrplclaimlossScn.equals(prplclaimlossScnInPrplclaimlossSum)) {
//                /**
//                 * 当前请求的prplclaimloss数据与prplclaimlossSum的流水数据中的某一条id相同 且scn相同
//                 * 不做特殊处理
//                 */
//            }else {
//                /**
//                 * 当前请求的prplclaimloss数据与prplclaimlossSum的流水数据中的某一条id相同 但是scn不同
//                 */
//                if (requestPrplclaimlossScn.compareTo(prplclaimlossScnInPrplclaimlossSum)>=0) {
//                    /**
//                     * 当前请求的prplclaimloss数据scn 大于 prplclaimlossSum中相同id的scn
//                     */
//                    //不做特殊处理
//                }else {
//                    /**
//                     * 当前请求的prplclaimloss数据scn 小于 prplclaimlossSum中相同id的scn
//                     */
//                    return new Tuple2(priority,requestPrplclaimlossScn);
//                }
//            }
//
//        }else {
//            /**
//             * 当前请求的prplclaimloss数据 不与 prplclaimlossSum 的流水数据中的某一条id相同
//             * 不做特殊处理
//             */
//        }
//
//        /**
//         * 取最大的scn
//         */
//        if (StringUtils.isNotBlank(prplclaimlossSumscnInHbase)&&prplclaimlossSumscnInHbase.compareTo(requestPrplclaimlossScn)>=1) {
//            requestPrplclaimlossScn = prplclaimlossSumscnInHbase;
//            priority = requestPrplclaimlossScn.substring(0,3);
//        }
//        return new Tuple2(priority,requestPrplclaimlossScn);
//    }
//
//    @Override
//    public void specialHandler(SourceRecord preparePersistPrplcliamlossSumSourceRecord,SourceRecord requestPrplclaimlossSourceRecord) {
//
//
//        String prplclaimlossSumRowkey = preparePersistPrplcliamlossSumSourceRecord.getRowkey();
//        Map<String, String> prplcliamlossSumRowMapInHbase = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + sourceSystemCode + Constants.SPLIC_TOPIC + sourceTableNameAfterSum, prplclaimlossSumRowkey);
//
//        /**
//         * 为 prplclaimlossSum 的 报案号和 立案号 赋值
//         */
//        String registno = requestPrplclaimlossSourceRecord.getColumnValue("registno");
//        String claimno = requestPrplclaimlossSourceRecord.getColumnValue("claimno");
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap("registno",registno);
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap("claimno",claimno);
//        /**
//         * 为 prplclaimlossSum 的 Lossfeetype 赋值
//         */
//        String lossfeetype = requestPrplclaimlossSourceRecord.getColumnValue("lossfeetype");
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap("lossfeetype",lossfeetype);
//
//        /**
//         * 为 prplclaimlossSum 中的prplclaimloss 的 lossfeetype_orignal 和 Lossfeetype  赋值
//         */
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(Constants.SUM_SOURCE_LOSSFEETYPE+Constants.SPLIC_TOPIC+requestPrplclaimlossSourceRecord.getRowkey(),lossfeetype);
//        String lossfeetype_orignal = requestPrplclaimlossSourceRecord.getColumnValue("lossfeetype_orignal");
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(Constants.SUM_SOURCE_ORIGINAL_LOSSFEETYPE+Constants.SPLIC_TOPIC+requestPrplclaimlossSourceRecord.getRowkey(),lossfeetype_orignal);
//
//        /**
//         * 为sumSourceRecord的sumclaim赋值
//         */
//        String sumclaim = Constants.EMPTY_STR;
//        String rowkey = preparePersistPrplcliamlossSumSourceRecord.getRowkey();
//        Map<String, String> prplcliamsumInHbase = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + sourceSystemCode + Constants.SPLIC_TOPIC + sourceTableNameAfterSum, rowkey);
//        String sumclaimInHbase = prplcliamsumInHbase.get("sumclaim");
//        String prplclaimlossKey = Constants.SUM_SOURCE_KEY + Constants.SPLIC_TOPIC + requestPrplclaimlossSourceRecord.getRowkey();
//        String prplclaimlossSumclaim = requestPrplclaimlossSourceRecord.getColumnValue("sumclaim");
//        String prplclaimlossSumclaimInHbase = prplcliamsumInHbase.get( Constants.SUM_SOURCE_CLAIM_MONEY + Constants.SPLIC_TOPIC + requestPrplclaimlossSourceRecord.getRowkey());
//
//        /**
//         *
//         * sum表在库的sumclaim存在
//         *   当前请求的prplclaimloss的金额未累加  --> 执行累加
//         *   当前请求的prplclaimloss的金额已累加  --  不执行累加
//         * sum表在库的sumclaim不存在
//         *   当前请求的prplclaimloss的金额未累加  --> 执行累加
//         *   当前请求的prplclaimloss的金额已累加  --> 执行累加
//         *
//         */
//        if (StringUtils.isBlank(sumclaimInHbase)) {
//            sumclaim = prplclaimlossSumclaim;
//        }else {
//            if (prplcliamsumInHbase.containsKey(prplclaimlossKey)) {
//                if (!prplclaimlossSumclaim.equals(prplclaimlossSumclaimInHbase)) {
//                    preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(Constants.SUM_SOURCE_CLAIM_MONEY + Constants.SPLIC_TOPIC + requestPrplclaimlossSourceRecord.getRowkey(),prplclaimlossSumclaim);
//                    sumclaim = new BigDecimal(sumclaimInHbase).subtract(new BigDecimal(prplclaimlossSumclaimInHbase)).add(new BigDecimal(prplclaimlossSumclaim)).toString();
//                }else {
//                    sumclaim = sumclaimInHbase;
//                }
//            }else {
//                sumclaim = new BigDecimal(sumclaimInHbase).add(new BigDecimal(prplclaimlossSumclaim)).toString();
//            }
//        }
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap("sumclaim",sumclaim);
//        /**
//         * 为sumSourceRecord的技术字段 etl_upd_dttm,operationType 赋值
//         */
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(JsonParsingConstants.ETL_UPD_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(Constants.OP_TYPE_DSG,MessageOperType.UPDATE.getValue());
//
//        preparePersistPrplcliamlossSumSourceRecord.setTransferColMap(Constants.SUM_SOURCE_CLAIM_MONEY+Constants.SPLIC_TOPIC+requestPrplclaimlossSourceRecord.getRowkey(), requestPrplclaimlossSourceRecord.getColumnValue("sumclaim"));
//
//        preparePersistPrplcliamlossSumSourceRecord.getPersistSourceRecord().getPrepareSaveColsMap().putAll(preparePersistPrplcliamlossSumSourceRecord.getTransferColMap());
//
//    }
//
//
//
//}
