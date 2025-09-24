package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.*;

public class Test_CC_工单机构发生改变汇总表数据回退 extends TestBase {

    public static String systemCode="OMCC";


    @Test
    /**
     * 测试数据清空
     */
    public void delete(){
        System.setProperty("env", "local");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","dc5c79|001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","40281d|cc_gd_001|dc5c79|001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","dc5c79|001");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","93dd4d|002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","bbfdb3|cc_gd_002|93dd4d|002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","93dd4d|002");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","e88a49|003");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","318e50|cc_gd_003|e88a49|003");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","e88a49|003");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","113649|004");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","ef69dc|cc_gd_004|113649|004");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","113649|004");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","ce08be|005");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","d41018|cc_gd_005|ce08be|005");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","ce08be|005");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","568628|006");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","bbfdb3|cc_gd_006|568628|006");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","568628|006");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","9e94b1|007");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","ef69dc|cc_gd_007|9e94b1|007");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC","c9df94|0041");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","d41018|cc_gd_0041|c9df94|0041");


        HbaseOperation.deleteRow( "CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN","e88a49|003");
        HbaseOperation.deleteRow( "CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN","dc5c79|001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_COMPLAIN_INDEX_1","318e50|cc_gd_003|e88a49|003");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","688cbf|cc_policy_001|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","e85f9c|cc_policy_001|33010000|2021-01-26");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|CB|2021-01-26");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|TS|2021-01-26");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","b88651|cc_regist_001|TS|2021-01-26");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO","b88651|cc_regist_001");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO","206acc|cc_regist_001|TS");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","688cbf|cc_policy_001|33010000");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|CB|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|TS");



        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005");



        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","7eb042|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","7eb042|14010000|2021-01-26");



    }




    /**
     * * 002      cc_gd_002       cc_regist_001                       TS  1       OMCC        I
     * 报案号不为空，保单号为空的工单数据
     * 入 CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY，CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO
     */
    @Test
    public void ods_cc_gd_policyno_null(){
        System.setProperty("env", "local");
        delete();

        String system = "OMCC";
        String[] testDateFileName = {"CC_GD_POLICYNO_NULL.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        //        MAX表
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","b88651|cc_regist_001|TS|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "b88651|cc_regist_001|TS|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());

//      get  "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO","206acc|cc_regist_001|TS"
        String max_gd_regist_tablename="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO";
        String max_gd_regist_key = "206acc|cc_regist_001|TS";
        Map<String,String> max_gd_regist_Map = HbaseOperation.getRowMap(max_gd_regist_tablename,max_gd_regist_key);
        MatcherAssert.assertThat(max_gd_regist_Map, Matchers.notNullValue());

        //        中间表
//                       get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "b88651|cc_regist_001";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());


        //DWD
//        get 'CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO','bbfdb3|cc_gd_002'
        String dwd_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_key = "bbfdb3|cc_gd_002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_TableName,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|TS"

//       get "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        String rp_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String rp_key = "d2f5cf|33010000";
        Map<String,String> rp_Map = HbaseOperation.getRowMap(rp_TableName,rp_key);
        MatcherAssert.assertThat(rp_Map, Matchers.notNullValue());




        //DWS
//       get  'CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM','d2f5cf|33010000|2021-01-26'
        String dws_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String dws_key = "d2f5cf|33010000|2021-01-26";
        Map<String,String> dws_Map = HbaseOperation.getRowMap(dws_TableName,dws_key);
        MatcherAssert.assertThat(dws_Map, Matchers.notNullValue());

        MatcherAssert.assertThat(max_regist_Map.get("formdata_id"), Matchers.is("002"));
        MatcherAssert.assertThat(max_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(max_regist_Map.get("policy_no"), Matchers.is(""));
        MatcherAssert.assertThat(max_regist_Map.get("call_request"), Matchers.is("TS"));

        MatcherAssert.assertThat(middle_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS_ZL"), Matchers.is("1"));

        MatcherAssert.assertThat(max_gd_regist_Map.get("subcomcode2"), Matchers.is("33010000"));

        MatcherAssert.assertThat(middle_regist_Map.get("subcomcode2"), Matchers.nullValue());
        //DWD
        MatcherAssert.assertThat(dwd_Map.get("comcode"), Matchers.is("33010000"));
        //DWS
        MatcherAssert.assertThat(dws_Map.get("ts_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_Map.get("ts_regist_num"), Matchers.is("1"));


        MatcherAssert.assertThat(rp_Map.get("ts_retention_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(rp_Map.get("ts_retention_regist_num"), Matchers.is("1"));



    }



    @Test
    public void 工单数据机构变更数据入库(){
        System.setProperty("env", "local");
        ods_cc_gd_policyno_null();

        String system = "OMCC";
        String[] testDateFileName = {"CC_GD_POLICYNO_NULL_AND_COMCODE_CHANGE.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());



        //        MAX表
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","b88651|cc_regist_001|TS|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "b88651|cc_regist_001|TS|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());

//      get  "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO","b88651|cc_regist_001"
        String max_gd_regist_tablename="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO";
        String max_gd_regist_key = "b88651|cc_regist_001";
        Map<String,String> max_gd_regist_Map = HbaseOperation.getRowMap(max_gd_regist_tablename,max_gd_regist_key);
        MatcherAssert.assertThat(max_gd_regist_Map, Matchers.notNullValue());

        //        中间表
//                       get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "b88651|cc_regist_001";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());


        //DWD
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        String dwd_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_key = "bbfdb3|cc_gd_002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_TableName,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());

//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|TS"
        String dwd_regist_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO";
        String dwd_regist_key = "b88651|cc_regist_001|TS";
        Map<String,String> dwd_regist_Map = HbaseOperation.getRowMap(dwd_regist_TableName,dwd_regist_key);
        MatcherAssert.assertThat(dwd_regist_Map, Matchers.notNullValue());

//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|2021-01-26"


//        //被回退DWS
//       get  'CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM','d2f5cf|33010000|2021-01-26'
        String dws_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String dws_key = "d2f5cf|33010000|2021-01-26";
        Map<String,String> dws_Map = HbaseOperation.getRowMap(dws_TableName,dws_key);
        MatcherAssert.assertThat(dws_Map, Matchers.notNullValue());

//       get "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        String rp_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String rp_key = "d2f5cf|33010000";
        Map<String,String> rp_Map = HbaseOperation.getRowMap(rp_TableName,rp_key);
        MatcherAssert.assertThat(rp_Map, Matchers.notNullValue());


        //新入库DWS
//        get 'CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM','7eb042|14010000|2021-01-26'
        String newdws_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String newdws_key = "7eb042|14010000|2021-01-26";
        Map<String,String> newdws_Map = HbaseOperation.getRowMap(newdws_TableName,newdws_key);
        MatcherAssert.assertThat(newdws_Map, Matchers.notNullValue());

//        7eb042|14010000
        //       get "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","7eb042|14010000"
        String newrp_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String newrp_key = "7eb042|14010000";
        Map<String,String> newrp_Map = HbaseOperation.getRowMap(newrp_TableName,newrp_key);
        MatcherAssert.assertThat(newrp_Map, Matchers.notNullValue());



        MatcherAssert.assertThat(max_gd_regist_Map.get("subcomcode2"), Matchers.nullValue());


        MatcherAssert.assertThat(middle_regist_Map.get("subcomcode2"), Matchers.nullValue());


        //DWD
        MatcherAssert.assertThat(dwd_Map.get("comcode"), Matchers.is("14010000"));

//        MatcherAssert.assertThat(dwd_regist_Map.get("comcode"), Matchers.is("14010000"));
//        MatcherAssert.assertThat(dwd_regist_Map.get("is_TS"), Matchers.is("1"));
//        MatcherAssert.assertThat(dwd_regist_Map.get("is_TS_ZL"), Matchers.is("1"));





        //DWS
        MatcherAssert.assertThat(dws_Map.get("ts_gd_num"), Matchers.is("0"));
        MatcherAssert.assertThat(dws_Map.get("ts_regist_num"), Matchers.is("0"));
        MatcherAssert.assertThat(rp_Map.get("ts_retention_gd_num"), Matchers.is("0"));
        MatcherAssert.assertThat(rp_Map.get("ts_retention_regist_num"), Matchers.is("0"));


        //newDWS
        MatcherAssert.assertThat(newdws_Map.get("ts_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(newrp_Map.get("ts_retention_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(newrp_Map.get("ts_retention_regist_num"), Matchers.is("1"));

    }

}
