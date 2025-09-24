package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.util.PrintLogUtil_V2;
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
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 4.-------- 中间表： 保单号|分公司代码(将数据转换为对应字段,行转列)(条件:报案号不等于空)(多添加报案号)

 表名:omccdb_middle_cc_gd_policyno
 主键:保单号|分公司代码
 字段:
 a_工单号,
 a_报案号,
 b_工单号,
 b_报案号,
 c_工单号,
 c_保案号,
 ...........
 报案号是否为空,
 a_催办次数,
 b_催办次数,
 ...........
 总催办次数,
 总抱怨次数,
 总投诉次数，
 是否催办,
 是否抱怨,
 是否投诉,
 是否催办滞留,
 是否抱怨滞留,
 是否投诉滞留

 判定逻辑:
 将相同保单号,相同分公司代码,相同工单创建时间(天) 的所有工单数据保存到同一条记录中,
 只要存在类型为催办且报案号为空的工单数据,那么这个保单号就算一个催办案件
 只要存在类型为抱怨且报案号为空的工单数据,那么这个保单号就算一个抱怨案件
 只要存在类型为投诉且报案号为空的工单数据,那么这个保单号就算一个投诉案件
 在同一个记录中保存三个标记字段,分别表明是否催办,是否抱怨,是否投诉


 只要存在类型为催办且报案号为空的工单数据且这一工单未结案,那么这个保单号就算一个催办滞留案件
 只要存在类型为抱怨且报案号为空的工单数据且这一工单未结案,那么这个保单号就算一个抱怨滞留案件
 只要存在类型为投诉且报案号为空的工单数据且这一工单未结案,那么这个保单号就算一个投诉滞留案件
 在同一个记录中保存三个标记字段,分别表明是否催办滞留,是否抱怨滞留,是否投诉滞留

 */
public class CcMiddleGdPolicyNoHandler extends AbstractChainHandler {
    String SOURCE_SYSTEM="OMCC";
    String ORIGNAL_TABLE_NAME="T_CCIC_GD_DOC";
    String MIDDLE_TABLE_NAME = "MIDDLE_CC_GD_POLICYNO";
    String CCIC_GD_DOC_MIDDLE_HBASE_TABLE_NAME = SourceTableNameUtil.getSourceHBaseTableName(SOURCE_SYSTEM,MIDDLE_TABLE_NAME);
    List<String> call_request_list = Arrays.asList("CB","TS","BY");
    private SourceRecordServiceImpl sourceRecordService;

    public CcMiddleGdPolicyNoHandler(){
        sourceRecordService = new SourceRecordServiceImpl();
    }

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
                if(!requestSource.getTableName().toUpperCase().equals(this.ORIGNAL_TABLE_NAME)){
                    continue;
                }
                /**
                 * 过滤不需处理的工单数据
                 */
                boolean filter=this.filterHandler(requestSource);
                if(filter==false){
                    continue;
                }
                /**
                 * 根据当前请求的T_CCIC_GD_DOC对中间表MIDDLE_CC_GD_POLICYNO进行字段铺平
                 */
                spreadFeilds(requestSource);
                /**
                 * 根据在库的最新的MIDDLE_CC_GD_POLICYNO表的数据计算 CB、TS、BY
                 */
                makeSignAndSave(requestSource);
                /**
                 * 将在库最新的MIDDLE_CC_GD_POLICYNO数据封装为sourceRecord往后流转
                 */
                SourceRecord policyDaySourceRecord = createPolicyDaySourceRecord(requestSource);
                if (policyDaySourceRecord!=null) {
                    sourceRecordService.saveSourceIndex(policyDaySourceRecord);
                    sourceRecords.add(policyDaySourceRecord);
                }
            }
            catch(Exception ex){
                SourceErrorUtil.setSourceErrorCode_continue(
                        requestSource,
                        "make MIDDLE_CC_GD_POLICY sign",
                        "SOURCE-ERROR-1042-5",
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

    public Boolean filterHandler(SourceRecord requestSourceRecode) {
        String call_request = requestSourceRecode.getColumnValue("call_request");
        String business_type = requestSourceRecode.getColumnValue("business_type");
        String policy_no = requestSourceRecode.getColumnValue("policy_no");
        String gd_no = requestSourceRecode.getColumnValue("gd_no");

        /**
         * 工单号为空的数据不处理
         */
        if(StringUtils.isEmpty(gd_no)){
            return false;
        }


        /**
         * 只保留报案号为空，保单号不为空，business_type="02',call_request in(CB、BY、TS)的数据
         */
        if (call_request_list.contains(call_request)
                &&business_type.equals("02")
                &&StringUtils.isNotEmpty(policy_no)) {
            return true;
        }
        return false;
    }

    /**
     * 使用当前时间戳作为中间表的scn的值
     * @param
     * @return scn的值
     */
    private String createScn(){
        long currentTime = System.currentTimeMillis();
        return Long.toString(currentTime);
    }


    /**
     * 按照保单号维度,将相关的工单数据保存在同一记录中
     * @param
     */
    public void spreadFeilds(SourceRecord ccGdSourceRecord){
        /**
         * 获取中间表主键字段
         */
        String ccGdRowkey = ccGdSourceRecord.getRowkey();
        String policyno = ccGdSourceRecord.getColumnValue("policy_no");
        String subcomcode2 = ccGdSourceRecord.getColumnValue("subcomcode2");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{policyno});
        String middleRowkey = md5Pri+Constants.ROWKEY_DEMILITER+policyno;
        /**
         *设置保单中间表的相关基本字段
         */
        HashMap<String, String> preparePersistmiddleRowMap = new HashMap<>();
        preparePersistmiddleRowMap.put(Constants.SIGN_PRPLCLAIMLOSS_REQUEST_SOURCE_KEY,ccGdRowkey);
        preparePersistmiddleRowMap.put("policy_no",policyno);
        /**
         * 保存工单的数据
         */
        String gd_no = ccGdSourceRecord.getColumnValue("gd_no");
        String regist_no = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("regist_no"),"");
        String call_request = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("call_request"),"");
        String cur_nodecode =  StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("cur_nodecode"),"");
        String remindtimes = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("remindtimes"),"0");
        String gd_insert_time = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("gd_insert_time"),"");
        String opration_type = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("operationType"),"");
        String riskCode = StringUtils.defaultIfEmpty(ccGdSourceRecord.getColumnValue("risk_code"),"");
        String scn = ccGdSourceRecord.getScn();
        String scnName = "scn_"+gd_no;
        /**
         * 将工单字段名称拼接工单号,进行区分不同工单数据
         */
        preparePersistmiddleRowMap.put("gd_no_"+gd_no, gd_no);
        preparePersistmiddleRowMap.put("regist_no_"+gd_no, regist_no);
        preparePersistmiddleRowMap.put("call_request_"+gd_no, call_request);
        preparePersistmiddleRowMap.put("cur_nodecode_"+gd_no, cur_nodecode);
        preparePersistmiddleRowMap.put("remindtimes_"+gd_no, remindtimes);
        preparePersistmiddleRowMap.put("gd_insert_time_"+gd_no, gd_insert_time);
        preparePersistmiddleRowMap.put("oprationType_"+gd_no, opration_type);
        preparePersistmiddleRowMap.put("risk_code_"+gd_no,riskCode);
        preparePersistmiddleRowMap.put("subcomcode2_"+gd_no,subcomcode2);
        preparePersistmiddleRowMap.put(scnName,scn);

        /**
         * 保存prplclaimloss待保存的打标记字段集合
         */
        boolean signResult = HbaseOperation.checkAndPut(CCIC_GD_DOC_MIDDLE_HBASE_TABLE_NAME,
                Constants.HBASE_TABLES_FAMILY,
                middleRowkey,
                preparePersistmiddleRowMap,
                scnName,
                scn,
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);
        PrintLogUtil_V2.println_monitor("ods","SpreadFeilds","MIDDLE_CC_GD_POLICY SpreadFeilds result "+signResult);
        if (signResult==false) {
            SourceErrorUtil.setSourceErrorCode_continue(ccGdSourceRecord,
                    "MIDDLE_CC_GD_POLICY SpreadFeilds",
                    "SOURCE-ERROR-1042-3",
                    new String[]{SOURCE_SYSTEM,MIDDLE_TABLE_NAME,ccGdRowkey,ORIGNAL_TABLE_NAME,ccGdRowkey},
                    null,
                    null);
        }
    }

    /**
     * 根据在库的最新的middle表的数据判断is_CB、is_BY、is_TS标志
     * @param requestSourceRecord 当前请求的数据
     */
    public void makeSignAndSave(SourceRecord requestSourceRecord){
        /**
         * 获取中间表主键字段
         */
        String ccGdRowkey = requestSourceRecord.getRowkey();
        String policyno = requestSourceRecord.getColumnValue("policy_no");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{policyno});
        String middleRowkey = md5Pri+Constants.ROWKEY_DEMILITER+policyno;
        /**
         * 获取middle在库的最新数据
         */
        Map<String, String> middleInHbaseRowMap = HbaseOperation.getRowMap(CCIC_GD_DOC_MIDDLE_HBASE_TABLE_NAME, middleRowkey);
        if (middleInHbaseRowMap==null||middleInHbaseRowMap.isEmpty()) {
            return;
        }
        Set<String> gd_no_set = new HashSet();
        Map<String, String> preparePersistMiddleMap = new HashMap<>();
        /**
         *将所有的工单号提取出来,用于循环判断每个工单
         */
        middleInHbaseRowMap.keySet().forEach(columnName->{
            if (columnName.startsWith("gd_no_")) {
                gd_no_set.add(middleInHbaseRowMap.get(columnName));
            }
        });
        /**
         * 首先初始化标记字段,若数据在判定中无条件符合,对应的标记为0
         */
        preparePersistMiddleMap.put("is_CB_ZL","0");
        preparePersistMiddleMap.put("is_BY_ZL","0");
        preparePersistMiddleMap.put("is_TS_ZL","0");
        preparePersistMiddleMap.put("is_more_3_cb","0");
        preparePersistMiddleMap.put("is_CB","0");
        preparePersistMiddleMap.put("is_BY","0");
        preparePersistMiddleMap.put("is_TS","0");

        for(String gd_no:gd_no_set){
            String regist_no = StringUtils.defaultIfEmpty(middleInHbaseRowMap.get("regist_no_"+gd_no),"");
            String call_request = StringUtils.defaultIfEmpty(middleInHbaseRowMap.get("call_request_"+gd_no),"");
            String cur_nodecode = StringUtils.defaultIfEmpty(middleInHbaseRowMap.get("cur_nodecode_"+gd_no),"");
            String remindtimes = StringUtils.defaultIfEmpty(middleInHbaseRowMap.get("remindtimes_"+gd_no),"");
            String gd_insert_time = StringUtils.defaultIfEmpty(middleInHbaseRowMap.get("gd_insert_time_"+gd_no),"");

            //如果报案号不为空,都不参与数据计算
            if (StringUtils.isNotEmpty(regist_no) ){
                continue;
            }
            //催办,投诉,抱怨三种类型的数据统计及滞留案件的统计
            makeSign(call_request,cur_nodecode,remindtimes,gd_insert_time,preparePersistMiddleMap);
        }

        String scn = this.createScn();
        String scnName = "scn";
        preparePersistMiddleMap.put(scnName,scn);
        preparePersistMiddleMap.put("operationType","U");

        if (StringUtils.isNotBlank(middleInHbaseRowMap.get("create_time"))){
            preparePersistMiddleMap.put("create_time",middleInHbaseRowMap.get("create_time"));
        }else {
            preparePersistMiddleMap.put("create_time", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
        }
        preparePersistMiddleMap.put("update_time", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));

        boolean saveResult = HbaseOperation.checkAndPut(CCIC_GD_DOC_MIDDLE_HBASE_TABLE_NAME,
                Constants.HBASE_TABLES_FAMILY,
                middleRowkey,
                preparePersistMiddleMap,
                scnName,
                scn,
                CompareOperator.GREATER_OR_EQUAL,
                3,
                null);
        if (saveResult==false) {
            SourceErrorUtil.setSourceErrorCode_continue(requestSourceRecord,
                    "make MIDDLE_CC_GD_POLICY sign",
                    "SOURCE-ERROR-1042-4",
                    new String[]{SOURCE_SYSTEM,MIDDLE_TABLE_NAME,middleRowkey,ORIGNAL_TABLE_NAME,ccGdRowkey},
                    null,
                    null);
        }
    }

    private SourceRecord createPolicyDaySourceRecord(SourceRecord requestSourceRecord) {
        /**
         * 获取MIDDLE_CC_GD_POLICYNO的rowkey
         */
        String policyno = requestSourceRecord.getColumnValue("policy_no");
        String subcomcode2 = requestSourceRecord.getColumnValue("subcomcode2");
        String md5Pri = Md5Utils.getMd5Pri(new String[]{policyno});
        String middleRowkey = md5Pri+Constants.ROWKEY_DEMILITER+policyno;
        /**
         * 获取MIDDLE_CC_GD_POLICYNO在库的最新数据
         */
        Map<String, String> middleSignInHbaseRowMap = HbaseOperation.getRowMap(CCIC_GD_DOC_MIDDLE_HBASE_TABLE_NAME, middleRowkey);
        if (middleSignInHbaseRowMap==null||middleSignInHbaseRowMap.isEmpty()) {
            return null;
        }

        String sourceSystem = requestSourceRecord.getSourceSystem();
        String sourceTableName = requestSourceRecord.getTableName();
        middleSignInHbaseRowMap.put(JsonParsingConstants.SOURCESYSTEM,sourceSystem);
        middleSignInHbaseRowMap.put(JsonParsingConstants.TABLE,sourceTableName);

        OriginalMessage originalMessage = new OriginalMessage(middleSignInHbaseRowMap, requestSourceRecord.getOriMessageJson());
        PersistSourceRecord persistPrplclaimlossSign = new PersistSourceRecord(
                requestSourceRecord.getSourceSystem(),
                MIDDLE_TABLE_NAME,
                middleRowkey,
                middleSignInHbaseRowMap,
                TableTypeEnum.SOURCE);

        SourceRecord middleSourceRecord = new SourceRecord();
        middleSourceRecord.setPersistSourceRecord(persistPrplclaimlossSign);
        middleSourceRecord.setTableName(MIDDLE_TABLE_NAME);
        middleSourceRecord.setOriMessage(originalMessage);
        middleSourceRecord.setRowkey(middleRowkey);
        middleSourceRecord.setTransferColMap(middleSignInHbaseRowMap);
        String scn = middleSignInHbaseRowMap.get(Constants.SCN);
        middleSourceRecord.setScn(scn);
        middleSourceRecord.initIndex();
        return middleSourceRecord;

    }

    private void makeSign(String call_request,String cur_nodecode,String remindtimes,String gdInsertTime,Map<String,String> preparePersistMiddleMap){
        /**
         * 只要存在类型为催办且报案号为空的工单数据,那么这个保单号就算一个催办案件
         * 只要存在类型为抱怨且报案号为空的工单数据,那么这个保单号就算一个抱怨案件
         * 只要存在类型为投诉且报案号为空的工单数据,那么这个保单号就算一个投诉案件
         */
        if(("CB").equals(call_request)){
            preparePersistMiddleMap.put("is_CB","1");
            preparePersistMiddleMap.put("CB_call_request","CB");
            /**
             * 针对催办案件次数进行累加
             */
            String cb_times_num = "0";
            if(preparePersistMiddleMap.containsKey("cb_times_num")){
                cb_times_num = preparePersistMiddleMap.get("cb_times_num");
                cb_times_num = new BigDecimal(cb_times_num).add(new BigDecimal(remindtimes)).toString();
                preparePersistMiddleMap.put("cb_times_num",cb_times_num);
            }else{
                cb_times_num = new BigDecimal(remindtimes).toString();
                preparePersistMiddleMap.put("cb_times_num",cb_times_num);
            }
            /**
             * 跟新最大催办时间----该字段只在3次以上催办案件中使用
             */
            String max_cb_time = preparePersistMiddleMap.get("max_cb_time");
            max_cb_time = StringUtils.defaultIfEmpty(max_cb_time,"");
            if(gdInsertTime.compareTo(max_cb_time)>0){
                max_cb_time = gdInsertTime.substring(0,10);
            }
            preparePersistMiddleMap.put("max_cb_time",max_cb_time);
            /**
             *  催办次数统计过后判定是否超过或达到三次
             */

            boolean isMore3 = new BigDecimal(cb_times_num).compareTo(new BigDecimal("3"))>=0;
             if(isMore3){
                 preparePersistMiddleMap.put("is_more_3_cb","1");
             }

        }else if(("BY").equals(call_request)){
            preparePersistMiddleMap.put("is_BY","1");
            preparePersistMiddleMap.put("BY_call_request","BY");
        }else if(("TS").equals(call_request)){
            preparePersistMiddleMap.put("is_TS","1");
            preparePersistMiddleMap.put("TS_call_request","TS");
        }
        /**
         *
         *判定滞留案件类型
         */
        if(("CB").equals(call_request) && !("JA").equals(cur_nodecode)){
            preparePersistMiddleMap.put("is_CB_ZL","1");
        }else if(("BY").equals(call_request)&&!("JA").equals(cur_nodecode)){
            preparePersistMiddleMap.put("is_BY_ZL","1");
        }else if(("TS").equals(call_request)&&!("JA").equals(cur_nodecode)){
            preparePersistMiddleMap.put("is_TS_ZL","1");
        }
    }


}
