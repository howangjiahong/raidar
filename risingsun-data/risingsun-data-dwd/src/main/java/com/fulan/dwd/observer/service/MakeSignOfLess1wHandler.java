package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.util.SourceTableNameUtil;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;

import java.math.BigDecimal;
import java.util.*;

/**
 * 根据每次请求的prplclaimloss数据,对同一个报案号,立案号的数据打标记,将所有的标记字段保存在source中间表PRPCLAIMLOSS_SIG，
 * 该表的字段清单如下:
 * registno 报案号
 * claimno 立案号
 * person_type 是否存在人伤 1存在 0不存在
 * person_money 人伤金额
 * car_type 是否存在车  1存在 0不存在
 * car_money 车金额
 * property_type  是否存在财 1存在 0不存在
 * property_money 财金额
 * claim_type 立案类型  1人  2财 3车
 * claim_money 立案金额
 * less1wType 是否万下 1万下  0不是万下
 * sign_prplclaimloss_prplclaimloss主键值_scn
 * sign_prplclaimloss_prplclaimloss主键值_lossfeetype
 * sign_prplclaimloss_prplclaimloss主键值_operation_type
 * sign_prplclaimloss_prplclaimloss主键值_sumclaim
 * scn
 * operationType 默认值U
 *
 * wz
 */
public class MakeSignOfLess1wHandler extends AbstractChainHandler {
    String SIGN_CLOLUMN_NAME_PREFIX = "sign_prplclaimloss_";
    String SOURCE_SYSTEM="CLMBUSI";
    String PRPLCLAIMLOSS_TABLE_NAME="PRPLCLAIMLOSS";
    String PRPLCLAIMLOSS_SIGN_TABLE_NAME = "PRPLCLAIMLOSS_SIGN";
    String PRPLCLAIMLOSS_HBASE_TABLE_NAME= SourceTableNameUtil.getSourceHBaseTableName(SOURCE_SYSTEM,PRPLCLAIMLOSS_TABLE_NAME);
    String PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME = SourceTableNameUtil.getSourceHBaseTableName(SOURCE_SYSTEM,PRPLCLAIMLOSS_SIGN_TABLE_NAME);


    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {
        List<SourceRecord> sourceRecordList=(List<SourceRecord>) context.get("sourceRecordList");
        List<SourceRecord> sourceRecords = new ArrayList<>();
        for (SourceRecord requestSource : sourceRecordList) {
            try
            {
                if (requestSource.isStop()||requestSource.isExpire()) {
                    continue;
                }
                if(!requestSource.getSourceSystem().toUpperCase().equals(this.SOURCE_SYSTEM)){
                    continue;
                }
                if(!requestSource.getTableName().toUpperCase().equals(this.PRPLCLAIMLOSS_TABLE_NAME)){
                    continue;
                }
                /**
                 * 过滤不需处理的prplclaimloss数据
                 */
                boolean filter=this.filterHandler(requestSource);
                if(filter==false){
                    continue;
                }
                /**
                 * 根据当前请求的PRPLCLAIMLOSS为中间表PRPLCLAIMLOSS_SIGN打标记
                 */
                makeSign(requestSource);
                /**
                 * 根据在库的最新的PRPLCLAIMLOSS_SIGN表的数据计算 立案类型 和 立案金额
                 */
                calculatePrplclaimlossSignLossfeetypeAndMoney(requestSource);
                /**
                 * 将在库最新的PRPLCLAIMLOSS_SIGN数据封装为sourceRecord往后流转
                 */
                SourceRecord prplclaimlossSignSourceRecord = createPrplclaimlossSignSourceRecord(requestSource);
                if (prplclaimlossSignSourceRecord!=null) {
                    sourceRecords.add(prplclaimlossSignSourceRecord);
                }
            }
            catch(Exception ex){
                SourceErrorUtil.setSourceErrorCode_continue(
                        requestSource,
                        "make prplclaimloss sign",
                        "SOURCE-ERROR-1041-3",
                        new String[]{
                                requestSource.getSourceSystem(),
                                requestSource.getTableName(),
                                requestSource.getRowkey()
                        },
                        ex,
                        "");
                continue;
            }
        }
        sourceRecordList.addAll(sourceRecords);

    }


    /**
     * 过滤不许处理的prplclaimloss数据
     * @param requestPrplclaimlossSource 当前请求的source数据
     * @return true --> 执行后续处理   false --> 不执行后续处理
     */
    public Boolean filterHandler(SourceRecord requestPrplclaimlossSource) {
        /**
         * 过滤掉 操作类型为D的prplclaimloss数据
         */
//        MessageOperType operationType = requestPrplclaimlossSource.getOperationType();
//        if (operationType==null||operationType== MessageOperType.DELETE) {
//            return false;
//        }
        String lossfeetype = requestPrplclaimlossSource.getColumnValue("lossfeetype");
        if (lossfeetype.contains(".")) {
            /**
             * 过滤掉 lossfeetype 枚举值溢出的prplclalimloss数据,枚举值溢出表示非人,非财,非车。
             */
            return false;
        }
        return true;
    }

    /**
     * 使用当前时间戳作为该表 PRPLCLAIMLOSS_SIGN 的scn的值
     * @param requestPrplclaimlossSourceRecord
     * @return scn的值
     */
    private String createScn(SourceRecord requestPrplclaimlossSourceRecord){
        long currentTime = new Date().getTime();
        String scn ="A00"+ StringUtil.maskNumString(String.valueOf(currentTime),25);
        return scn;

    }


    /**
     * 根据prplclaimloss数据为prplclaimlossSign表数据打标记
     * @param requestPrplclaimlossSourceRecord 当前请求的prplclaimloss数据
     */
    public void makeSign(SourceRecord requestPrplclaimlossSourceRecord){
        /**
         * 获取prplclaimloss在库的最新数据
         */
        String prplclaimlossRowkey = requestPrplclaimlossSourceRecord.getRowkey();
        Map<String, String> prplclaimlossRowMapInHbase = HbaseOperation.getRowMap(PRPLCLAIMLOSS_HBASE_TABLE_NAME, prplclaimlossRowkey);
        if (
//                prplclaimlossRowMapInHbase.get("operationType").equals("D") ||
                prplclaimlossRowMapInHbase.get("lossfeetype").contains(".")) {
            return;
        }
        /**
         * 获取prplclaimlossSign的rowkey
         */
        String registno = requestPrplclaimlossSourceRecord.getColumnValue("registno");
        String claimno = requestPrplclaimlossSourceRecord.getColumnValue("claimno");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{registno, claimno});
        String prplclaimlossSignRowkey = md5Pri+Constants.ROWKEY_DEMILITER+registno+Constants.ROWKEY_DEMILITER+claimno;
        /**
         * 获取prplclaimloss待保存的打标记字段集合
         */
        Map<String, String> PRPLCLAIMLOSSSignRowMapInHbase = HbaseOperation.getRowMap(PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME, prplclaimlossSignRowkey);
        HashMap<String, String> preparePersistPrplclaimlossSignRowMap = new HashMap<>();
        String scn = this.createScn(requestPrplclaimlossSourceRecord);
        preparePersistPrplclaimlossSignRowMap.put(JsonParsingConstants.SOURCESYSTEM,SOURCE_SYSTEM);
        preparePersistPrplclaimlossSignRowMap.put(JsonParsingConstants.TABLE,PRPLCLAIMLOSS_SIGN_TABLE_NAME);
        preparePersistPrplclaimlossSignRowMap.put(Constants.SIGN_PRPLCLAIMLOSS_REQUEST_SOURCE_KEY,prplclaimlossRowkey);
        preparePersistPrplclaimlossSignRowMap.put("scn",scn);
        preparePersistPrplclaimlossSignRowMap.put("operationType","U");
        preparePersistPrplclaimlossSignRowMap.put("registno",prplclaimlossRowMapInHbase.get("registno"));
        preparePersistPrplclaimlossSignRowMap.put("claimno",prplclaimlossRowMapInHbase.get("claimno"));

        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"scn"),prplclaimlossRowMapInHbase.get("scn"));
        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"operation_type"),prplclaimlossRowMapInHbase.get("operationType"));
        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"lossfeetype"),prplclaimlossRowMapInHbase.get("lossfeetype"));
        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"ori_lossfeetype"),prplclaimlossRowMapInHbase.get("lossfeetype_orignal"));
        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"money"),prplclaimlossRowMapInHbase.get("sumclaim"));
        if (StringUtils.isNotBlank(PRPLCLAIMLOSSSignRowMapInHbase.get(createSignColumnName(prplclaimlossRowkey,"create_time")))){
            preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"create_time"),PRPLCLAIMLOSSSignRowMapInHbase.get(createSignColumnName(prplclaimlossRowkey,"create_time")));
        }else {
            preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"create_time"), DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
        }
        preparePersistPrplclaimlossSignRowMap.put(createSignColumnName(prplclaimlossRowkey,"update_time"), DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
        /**
         * 保存prplclaimloss待保存的打标记字段集合
         */
        boolean signResult = HbaseOperation.checkAndPut(PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME,
                Constants.HBASE_TABLES_FAMILY,
                prplclaimlossSignRowkey,
                preparePersistPrplclaimlossSignRowMap,
                createSignColumnName(prplclaimlossRowkey,"scn"),
                prplclaimlossRowMapInHbase.get("scn"),
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);
        PrintLogUtil_V2.println_monitor("ods","makesign","meke prplclaimloss sign result "+signResult);
        if (signResult==false) {
            SourceErrorUtil.setSourceErrorCode_continue(requestPrplclaimlossSourceRecord,
                    "make prplclaimloss sign",
                    "SOURCE-ERROR-1041-1",
                    new String[]{SOURCE_SYSTEM,PRPLCLAIMLOSS_SIGN_TABLE_NAME,prplclaimlossSignRowkey,PRPLCLAIMLOSS_TABLE_NAME,prplclaimlossRowkey},
                    null,
                    null);
        }
    }

    /**
     * 根据在库的最新的PRPLCLAIMLOSS_SIGN表的数据计算 立案类型 和 立案金额
     * @param requestPrplclaimlossSourceRecord 当前请求的prplclaimloss数据
     */
    public void calculatePrplclaimlossSignLossfeetypeAndMoney(SourceRecord requestPrplclaimlossSourceRecord){
        /**
         * 获取prplclaimloss在库的最新数据
         */
        String prplclaimlossRowkey = requestPrplclaimlossSourceRecord.getRowkey();
        /**
         * 获取prplclaimlossSign的rowkey
         */
        String registno = requestPrplclaimlossSourceRecord.getColumnValue("registno");
        String claimno = requestPrplclaimlossSourceRecord.getColumnValue("claimno");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{registno, claimno});
        String prplclaimlossSignRowkey = md5Pri+Constants.ROWKEY_DEMILITER+registno+Constants.ROWKEY_DEMILITER+claimno;
        /**
         * 获取prplclaimlossSign在库的最新数据
         */
        Map<String, String> prplclaimlossSignInHbaseRowMap = HbaseOperation.getRowMap(PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME, prplclaimlossSignRowkey);
        if (prplclaimlossSignInHbaseRowMap==null||prplclaimlossSignInHbaseRowMap.isEmpty()) {
            return;
        }

        /**
         * 判断 人 财 车 是否存在, 过滤掉操作类型为D的数据
         */
        List<String> prplclaimLossfeetypeList = new ArrayList<>();
        for (String columnName : prplclaimlossSignInHbaseRowMap.keySet()) {
            if (columnName.startsWith(SIGN_CLOLUMN_NAME_PREFIX)&&columnName.contains("lossfeetype")&&!columnName.contains("ori_lossfeetype")) {
                String prplclaimlossLossfeetype = prplclaimlossSignInHbaseRowMap.get(columnName);
                String prplclaimlossOperationTypeCloumnName = columnName.replace("lossfeetype", "operation_type");
                String prplclaimlossOperationType = prplclaimlossSignInHbaseRowMap.get(prplclaimlossOperationTypeCloumnName);
                if (!prplclaimlossOperationType.equals("D")) {
                    prplclaimLossfeetypeList.add(prplclaimlossLossfeetype);
                }
            }
        }
        String person_type = "0";
        String property_type = "0";
        String car_type = "0";

        if (prplclaimLossfeetypeList.contains("1")) {
            person_type = "1";
        }

        if (prplclaimLossfeetypeList.contains("2")){
            property_type = "1";
        }
        if (prplclaimLossfeetypeList.contains("3")){
            car_type = "1";
        }


        /**
         * 计算人,财,车的金额,
         * 在求人的汇总金额时,过滤到操作类型为D的人的流水数据,车和财同理
         */
        List<String> personPrplclaimLossMoneyList = new ArrayList<>();
        List<String> propertyPrplclaimLossMoneyList = new ArrayList<>();
        List<String> carPrplclaimLossMoneyList = new ArrayList<>();
        for (String columnName : prplclaimlossSignInHbaseRowMap.keySet()) {
            if (columnName.startsWith(SIGN_CLOLUMN_NAME_PREFIX)&&columnName.contains("money")) {
                String prplclaimlossMoney = prplclaimlossSignInHbaseRowMap.get(columnName);
                String prplclaimlossLossfeetypeCloumnName = columnName.replace("money", "lossfeetype");
                String prplclaimlossLossfeetype = prplclaimlossSignInHbaseRowMap.get(prplclaimlossLossfeetypeCloumnName);
                String prplclaimlossOperationTypeCloumnName = columnName.replace("money", "operation_type");
                String prplclaimlossOperationType = prplclaimlossSignInHbaseRowMap.get(prplclaimlossOperationTypeCloumnName);
                if (prplclaimlossOperationType.equals("D")) {
                    continue;
                }
                switch (prplclaimlossLossfeetype){
                    case "1":
                        personPrplclaimLossMoneyList.add(prplclaimlossMoney);
                        break;
                    case "2":
                        propertyPrplclaimLossMoneyList.add(prplclaimlossMoney);
                        break;
                    case "3":
                        carPrplclaimLossMoneyList.add(prplclaimlossMoney);
                        break;
                    default:
                        break;
                }
            }
        }
        String person_money = "0";
        String property_money = "0";
        String car_money = "0";
        for (String personPrplclaimlossMoney : personPrplclaimLossMoneyList) {
            person_money = new BigDecimal(person_money).add(new BigDecimal(personPrplclaimlossMoney)).toString();
        }
        for (String propertyPrplclaimlossMoney : propertyPrplclaimLossMoneyList) {
            property_money = new BigDecimal(property_money).add(new BigDecimal(propertyPrplclaimlossMoney)).toString();
        }
        for (String carPrplclaimlossMoney : carPrplclaimLossMoneyList) {
            car_money = new BigDecimal(car_money).add(new BigDecimal(carPrplclaimlossMoney)).toString();
        }

        /**
         * 根据人财车是否存在,以及对应金额是否大于0 计算最终的立案类型 lossfeetype
         * 只要人存在,立案类型就是人
         * 人不存在,车存在,立案类型是车
         * 人不存在,车不存在,财存在,立案类型是财
         */


        //只要人存在
        String claim_type = "0";
        if (person_type.equals("1")){
            //人伤金额大于0 ，为人伤
            if (new BigDecimal(person_money).compareTo(new BigDecimal(0))>0){
                claim_type = "1";
            }
            //人伤金额小于0.但是车的金额大于0，属于车
            else if (new BigDecimal(car_money).compareTo(new BigDecimal(0))>0){
                claim_type = "3";
            }
            //人伤金额小于0.但是车的金额小于0，但是财的金额大于0，财
            else if(new BigDecimal(property_money).compareTo(new BigDecimal(0))>0){
                claim_type = "2";
            }else{
                claim_type = "0";
            }

        }
        //人不存在，只要车存在
        if (person_type.equals("0")&&car_type.equals("1")) {
            //车的金额大于0，属于车
            if (new BigDecimal(car_money).compareTo(new BigDecimal(0))>0){
                claim_type = "3";
            }
            //车的金额小于0，财的金额大于0，属于财
            else if (new BigDecimal(property_money).compareTo(new BigDecimal(0))>0){
                claim_type = "2";
            }else{
                claim_type = "0";
            }
        }
        //人车不存在，财存在
        if (person_type.equals("0")&&car_type.equals("0")&&property_type.equals("1")) {
            if(new BigDecimal(property_money).compareTo(new BigDecimal(0))>0){
                claim_type = "2";
            }else{
                claim_type = "0";
            }
        }

        /**
         * 根据人财车的金额和立案类型,确定最终的立案金额
         * 立案类型是人,取人的金额。
         * 立案类型是财,取财的金额
         * 立案类型是车,取车的金额
         */
        String claim_money = "0";
        switch (claim_type){
            case "1":
                claim_money = person_money;
                break;
            case "2":
                claim_money = property_money;
                break;
            case "3":
                claim_money = car_money;
                break;
            case "0":
                claim_money = "0";
            default:
                break;
        }

        String less1wType = "0";
        int more0 = new BigDecimal(claim_money).compareTo(new BigDecimal("0"));
        int less10000 = new BigDecimal(claim_money).compareTo(new BigDecimal("10000"));
        if (more0>0&&less10000<0) {
            less1wType = "1";
        }


        Map<String, String> preparePersistPrplclaimlossSignRowMap = new HashMap<>();
        String scn = this.createScn(requestPrplclaimlossSourceRecord);
        preparePersistPrplclaimlossSignRowMap.put(JsonParsingConstants.SOURCESYSTEM,SOURCE_SYSTEM);
        preparePersistPrplclaimlossSignRowMap.put(JsonParsingConstants.TABLE,PRPLCLAIMLOSS_SIGN_TABLE_NAME);
        preparePersistPrplclaimlossSignRowMap.put("scn",scn);
        preparePersistPrplclaimlossSignRowMap.put("operationType","U");
        preparePersistPrplclaimlossSignRowMap.put("person_type",person_type);
        preparePersistPrplclaimlossSignRowMap.put("person_money",person_money);
        preparePersistPrplclaimlossSignRowMap.put("property_type",property_type);
        preparePersistPrplclaimlossSignRowMap.put("property_money",property_money);
        preparePersistPrplclaimlossSignRowMap.put("car_type",car_type);
        preparePersistPrplclaimlossSignRowMap.put("car_money",car_money);
        preparePersistPrplclaimlossSignRowMap.put("claim_type",claim_type);
        preparePersistPrplclaimlossSignRowMap.put("claim_money",claim_money);
        preparePersistPrplclaimlossSignRowMap.put("less1wType",less1wType);

        boolean saveResult = HbaseOperation.checkAndPut(PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME,
                Constants.HBASE_TABLES_FAMILY,
                prplclaimlossSignRowkey,
                preparePersistPrplclaimlossSignRowMap,
                "scn",
                scn,
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);
        if (saveResult==false) {
            SourceErrorUtil.setSourceErrorCode_continue(requestPrplclaimlossSourceRecord,
                    "make prplclaimloss sign",
                    "SOURCE-ERROR-1041-2",
                    new String[]{SOURCE_SYSTEM,PRPLCLAIMLOSS_SIGN_TABLE_NAME,prplclaimlossSignRowkey,PRPLCLAIMLOSS_TABLE_NAME,prplclaimlossRowkey},
                    null,
                    null);
        }
    }

    public SourceRecord createPrplclaimlossSignSourceRecord(SourceRecord requestPrplclaimlossSourceRecord) {
        /**
         * 获取prplclaimlossSign的rowkey
         */
        String registno = requestPrplclaimlossSourceRecord.getColumnValue("registno");
        String claimno = requestPrplclaimlossSourceRecord.getColumnValue("claimno");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{registno, claimno});
        String prplclaimlossSignRowkey = md5Pri+Constants.ROWKEY_DEMILITER+registno+Constants.ROWKEY_DEMILITER+claimno;
        /**
         * 获取prplclaimlossSign在库的最新数据
         */
        Map<String, String> prplclaimlossSignInHbaseRowMap = HbaseOperation.getRowMap(PRPLCLAIMLOSS_SIGN_HBASE_TABLE_NAME, prplclaimlossSignRowkey);
        if (prplclaimlossSignInHbaseRowMap==null||prplclaimlossSignInHbaseRowMap.isEmpty()) {
            return null;
        }

        OriginalMessage originalMessage = new OriginalMessage(prplclaimlossSignInHbaseRowMap, requestPrplclaimlossSourceRecord.getOriMessageJson());
        PersistSourceRecord persistPrplclaimlossSign = new PersistSourceRecord(
                requestPrplclaimlossSourceRecord.getSourceSystem(),
                PRPLCLAIMLOSS_SIGN_TABLE_NAME,
                prplclaimlossSignRowkey,
                prplclaimlossSignInHbaseRowMap,
                TableTypeEnum.SOURCE);


        SourceRecord prplclaimlossSignSourceRecord = new SourceRecord();
        prplclaimlossSignSourceRecord.setPersistSourceRecord(persistPrplclaimlossSign);
        prplclaimlossSignSourceRecord.setTableName(PRPLCLAIMLOSS_SIGN_TABLE_NAME);
        prplclaimlossSignSourceRecord.setOriMessage(originalMessage);
        prplclaimlossSignSourceRecord.setRowkey(prplclaimlossSignRowkey);
        return prplclaimlossSignSourceRecord;

    }

    public String createSignColumnName(String prplclaimlossKey,String cloumnName){
        return SIGN_CLOLUMN_NAME_PREFIX +prplclaimlossKey+Constants.SPLIC_TOPIC+cloumnName ;
    }

}
