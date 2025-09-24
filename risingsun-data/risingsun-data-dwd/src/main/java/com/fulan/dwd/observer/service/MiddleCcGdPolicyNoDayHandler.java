package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.util.SourceTableNameUtil;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * @CLASSNAME MiddleCcGdPolicyNoDayHandler
 * @DESCRIPTION ODS-中间表: 保单号|工单创建时间 (过滤条件：保单号不为空)
 * 表名:omccdb_middle_cc_gd_policyno_day(保单号|工单创建时间(天))
 * 主键:保单号|工单创建时间(天)
 * 字段:
 * a_工单号,
 * a_类型,
 * a_报案号,
 * b_工单号,
 * b_报案号,
 * b_类型,
 * c_工单号,
 * c_保案号,
 * c_类型,
 * .........
 * 相关类型的报案号是否为空,
 * 是否催办,
 * 是否抱怨,
 * 是否投诉
 * <p>
 * 判定逻辑:
 * 将相同保单号,相同分公司代码,相同工单创建时间(天) 的所有工单数据保存到同一条记录中,
 * 只要存在报案号为空的催办工单数据,那么这个保单就算一个催办案件
 * 只要存在报案号为空的抱怨工单数据,那么这个保单就算一个抱怨案件
 * 只要存在报案号为空的投诉工单数据,那么这个保单就算一个投诉案件
 * <p>
 * 在同一个记录中保存三个标记字段,分别表明是否催办案件,是否抱怨案件,是否投诉案件
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/26 10:46
 * @VSERSION 1.0
 **/
public class MiddleCcGdPolicyNoDayHandler extends AbstractChainHandler {

    private String sourceTableName = "MIDDLE_CC_GD_POLICYNO_DAY";
    private String sourceSystem = "OMCC";
    private String TBALE_OMCC_MIDDLE_CC_GD_POLICYNO_DAY = SourceTableNameUtil.getSourceHBaseTableName(sourceSystem, sourceTableName);
    private SourceRecordServiceImpl sourceRecordService;

    public MiddleCcGdPolicyNoDayHandler(){
        sourceRecordService = new SourceRecordServiceImpl();
    }

    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {

        List<SourceRecord> sourceRecordList = (List<SourceRecord>) context.get("sourceRecordList");
        /**
         * 只获取指定表数据进行处理
         */
        List<SourceRecord> resultSourceRecordList = sourceRecordList.stream().filter(sourceRecord -> {
            if (sourceRecord.isStop()||sourceRecord.isExpire()) {
                return false;
            }
            if(!sourceRecord.getSourceSystem().toUpperCase().equals("OMCC")){
                return false;
            }
            String callRequest = sourceRecord.getColumnValue("call_request");
            String tableName = sourceRecord.getTableName();
            String businessType = sourceRecord.getColumnValue("business_type");
            String gd_no = sourceRecord.getColumnValue("gd_no");
            String[] callRequestType = {"CB", "TS", "BY"};
            boolean isNeedType = Arrays.stream(callRequestType).anyMatch(str -> str.equals(callRequest));
            if ("T_CCIC_GD_DOC".equals(tableName)
                    && StringUtils.isNotEmpty(gd_no)
                    && "02".equals(businessType)
                    && isNeedType) {
                return true;
            }
            return false;
        }).collect(Collectors.toList());

        resultSourceRecordList.stream().forEach(sourceRecord -> {
            try {
                /**
                 * 标记字段保存成功,使用在库数据生成sourceRecord,向后流转生成物理表
                 */
                SourceRecord sourceRecord1 = createMiddleCcGdPolicyNoDay(sourceRecord);

                if(sourceRecord1 != null){
                    sourceRecordService.saveSourceIndex(sourceRecord1);
                    sourceRecordList.add(sourceRecord1);
                }
            } catch (Exception e) {
                SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,
                        "create MiddleCcGdPolicyNoDay fail",
                        "SOURCE-ERROR-1042",
                        new String[]{sourceRecord.getSourceSystem(),
                                sourceRecord.getTableName(),
                                sourceRecord.getRowkey()
                                },
                        e,
                        null);
            }
        });
    }

    /***
     * @Author Yunxuan.Fan
     * @Description //保存同一个保单的所有工单数据数据
     * @Date 11:08 2021/1/26
     * @Param [sourceRecord]
     * @return void
     **/
    private SourceRecord createMiddleCcGdPolicyNoDay(SourceRecord sourceRecord) {
        String policyNo = sourceRecord.getColumnValue("policy_no");
        String subcomCode2 = sourceRecord.getColumnValue("subcomcode2");
        String gdInsertTime = sourceRecord.getColumnValue("gd_insert_time");
        String gdInsertDay = gdInsertTime.substring(0, 10);
        if (StringUtils.isEmpty(policyNo) || StringUtils.isEmpty(subcomCode2)) {
            return null;
        }
        String md5Key = Md5Utils.getMd5Pri(new String[]{policyNo});
        String sourceKey = md5Key + Constants.ROWKEY_DEMILITER + policyNo + Constants.ROWKEY_DEMILITER + gdInsertDay;

        String gdNo = sourceRecord.getColumnValue("gd_no");
        String registNo = sourceRecord.getColumnValue("regist_no");
        registNo = StringUtils.defaultIfEmpty(registNo, Constants.SPACE);
        String callRequest = sourceRecord.getColumnValue("call_request");
        String riskCode = sourceRecord.getColumnValue("risk_code");
        String operationType = sourceRecord.getOperationTypeValue();
        String scn = sourceRecord.getScn();

        String gdNoName = "gd_no_" + gdNo;
        String registNoName = "regist_no_" + gdNo;
        String callRequestName = "call_request_" + gdNo;
        String operationTypeName = "operationType_"+ gdNo;
        String riskCodeName = "risk_code_"+ gdNo;
        String subcomcode2Name = "subcomcode2_"+ gdNo;
        String gdInsertTimeName = "gd_insert_time_"+ gdNo;
        String scnName = "scn_" + gdNo;
        String gdInsertDayName = "gd_insert_day";


        Map<String, String> dataMap = new HashMap<>();
        dataMap.put(gdNoName, gdNo);
        dataMap.put(registNoName, registNo);
        dataMap.put(callRequestName, callRequest);
        dataMap.put(riskCodeName, riskCode);
        dataMap.put(subcomcode2Name,subcomCode2);
        dataMap.put(gdInsertTimeName,gdInsertTime);
        dataMap.put(operationTypeName, operationType);
        dataMap.put(scnName, scn);
        dataMap.put(gdInsertDayName, gdInsertDay);
        dataMap.put("policy_no", policyNo);

        boolean saveResult = HbaseOperation.checkAndPut(TBALE_OMCC_MIDDLE_CC_GD_POLICYNO_DAY,
                Constants.HBASE_TABLES_FAMILY,
                sourceKey,
                dataMap,
                scnName,
                scn,
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);
        if(saveResult == false){
            SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,
                    "t_ccic_gd_doc.policyno day sign",
                    "SOURCE-ERROR-1042-1",
                    new String[]{sourceRecord.getSourceSystem(),
                            sourceKey,sourceRecord.getTableName(),
                            sourceRecord.getRowkey()},
                    null,
                    null);
            return null;
        }

        /**
         * 遍历所有工单,计算并保存保单类型
         */
        boolean isCreateSuccess = createLabelField(sourceKey);
        if(isCreateSuccess == false){
            SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,
                    "t_ccic_gd_doc.policyno day createLabelField",
                    "SOURCE-ERROR-1042-2",
                    new String[]{sourceRecord.getSourceSystem(),
                            sourceKey,sourceRecord.getTableName(),
                            sourceRecord.getRowkey()},
                    null,
                    null);
            return null;
        }
        /**
         * 查询最新在库数据组装流转对象
         */
        String system = sourceRecord.getSourceSystem();
        String json = sourceRecord.getOriMessageJson();
        SourceRecord policyNoSourceRecord = createPreservedSourceRecord(system,sourceKey,json);

        if(policyNoSourceRecord == null){
            SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,
                    "t_ccic_gd_doc.policyno day createPreservedSourceRecord fail",
                    "SOURCE-ERROR-1042",
                    new String[]{sourceRecord.getSourceSystem(),
                            sourceKey,sourceRecord.getTableName(),
                            sourceRecord.getRowkey()},
                    null,
                    null);
        }
        return policyNoSourceRecord;
    }

    /***
     * @Author Yunxuan.Fan
     * @Description //将同一个保单的所有工单数据拉取出来,进行判定
     * @Date 14:43 2021/1/26
     * @Param [sourceRecord]
     * @return boolean
     **/
    private boolean createLabelField(String sourceKey) {
        Map<String, String> resultMap = HbaseOperation.getRowMap(TBALE_OMCC_MIDDLE_CC_GD_POLICYNO_DAY,
                sourceKey);
        if(resultMap.isEmpty()){
            return false;
        }

        /**
         * 将所有工单类型字段遍历，判定最后拼接的报案号是否为空,
         * 若为空,获取字段名对应的类型值,拼接类型标记字段名，并保存值为1,即标记为对应类型的案件
         */
        resultMap.entrySet().removeIf(map->
                !map.getKey().startsWith("gd_no_")
                && !map.getKey().startsWith("regist_no_")
                && !map.getKey().startsWith("call_request_"));

        Set<String> gdNoSet = new HashSet<>();
        resultMap.entrySet().stream().forEach(entry -> {
                    String name = entry.getKey();
                    String value = entry.getValue();
                    if (name.startsWith("gd_no_")) {
                        gdNoSet.add(value);
                    }
                }
        );
        Map<String, String> signMap = new HashMap<>();
        signMap.put("is_CB","0");
        signMap.put("is_BY","0");
        signMap.put("is_TS","0");

        gdNoSet.forEach(gdNo->{
            String registNoName = "regist_no_" + gdNo;
            String callRequestName = "call_request_" + gdNo;
            String registNo = resultMap.get(registNoName);
            String callRequest = resultMap.get(callRequestName);
            String signName = "is_" +callRequest;
            String callRequestType = callRequest+"_call_request";
            if(StringUtils.isEmpty(registNo)){
                signMap.put(signName,"1");
                signMap.put(callRequestType,callRequest);
            }
        });

        String scnValue = this.createScn();
        String scnName = "scn";
        signMap.put(scnName,scnValue);
        signMap.put("operationType","U");

        if (StringUtils.isNotBlank(resultMap.get("create_time"))){
            signMap.put("create_time",resultMap.get("create_time"));
        }else {
            signMap.put("create_time", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
        }
        signMap.put("update_time", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));

        boolean saveResult = HbaseOperation.checkAndPut(TBALE_OMCC_MIDDLE_CC_GD_POLICYNO_DAY,
                Constants.HBASE_TABLES_FAMILY,
                sourceKey,
                signMap,
                scnName,
                scnValue,
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);

        return saveResult;
    }
    /***
     * @Author Yunxuan.Fan
     * @Description //将最新在库数据创建流转对象
     * @Date 16:18 2021/1/26
     * @Param [system, sourceKey, json]
     * @return com.fulan.ods.model.SourceRecord
     **/
    public SourceRecord createPreservedSourceRecord(String system,String sourceKey,String json) {

        Map<String, String> resultMap = HbaseOperation.getRowMap(TBALE_OMCC_MIDDLE_CC_GD_POLICYNO_DAY,
                sourceKey);
        if(resultMap.isEmpty()){
            return null;
        }
        resultMap.put(JsonParsingConstants.SOURCESYSTEM,system);
        resultMap.put(JsonParsingConstants.TABLE,sourceTableName);

        OriginalMessage originalMessage = new OriginalMessage(resultMap, json);
        PersistSourceRecord persistSourceRecord = new PersistSourceRecord(
                system,
                sourceTableName,
                sourceKey,
                resultMap,
                TableTypeEnum.SOURCE);

        SourceRecord signSourceRecord = new SourceRecord();
        signSourceRecord.setPersistSourceRecord(persistSourceRecord);
        signSourceRecord.setTableName(sourceTableName);
        signSourceRecord.setOriMessage(originalMessage);
        signSourceRecord.setRowkey(sourceKey);
        signSourceRecord.setTransferColMap(resultMap);
        String scn = resultMap.get(Constants.SCN);
        signSourceRecord.setScn(scn);
        signSourceRecord.initIndex();
        return signSourceRecord;
    }


    /**
     * 使用当前时间戳作为中间表的scn的值
     *
     * @param
     * @return scn的值
     */
    private String createScn() {
        long currentTime = System.currentTimeMillis();
        return Long.toString(currentTime);
    }
}
