package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.*;

public class Test_CC_TS_BY_CB extends TestBase {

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


        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","688cbf|cc_policy_001|33010000");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|CB|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000");



        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005");



        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26");



    }


    /**
     * 工单号为空的数据,只入ODS
     *  001      ""       cc_regist_001       cc_policy_001   CB  6       OMCC       U
     */
    @Test
    public void gd_no_isnull(){
        System.setProperty("env", "local");
        delete();

        String system = "OMCC";
        String[] testDateFileName = {"CC_GD_NO_ISNULL.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

//        ODS工单表入：get "CB_ZJC:OMCC_T_CCIC_GD_DOC","dc5c79|001"
        String gd_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd_key = "dc5c79|001";
        Map<String,String> gd_Map = HbaseOperation.getRowMap(gd_TableName,gd_key);
        MatcherAssert.assertThat(gd_Map, Matchers.notNullValue());
        MatcherAssert.assertThat(gd_Map.get("formdata_id"),Matchers.is("001"));

        List physicalList = new ArrayList();
        physicalList = (List) cl_messageProcessService.getProcessResultMap().get("physicalList");
        //source和physical数据不保存
        MatcherAssert.assertThat(physicalList.isEmpty(),Matchers.is(true));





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
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|TS|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "cd6cf6|cc_regist_001|33010000|TS|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());
        //        中间表
        //               get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "cd6cf6|cc_regist_001|33010000";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());

        MatcherAssert.assertThat(max_regist_Map.get("formdata_id"), Matchers.is("002"));
        MatcherAssert.assertThat(max_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(max_regist_Map.get("policy_no"), Matchers.is(""));
        MatcherAssert.assertThat(max_regist_Map.get("call_request"), Matchers.is("TS"));

        MatcherAssert.assertThat(middle_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS_ZL"), Matchers.is("1"));



    }


    /**
     * * 009      cc_gd_009                              TS  1       OMCC        I
     * 报案号为空且保单号为空的工单数据，只入ODS
     *
     */
    @Test
    public void ods_cc_only_gd(){
        System.setProperty("env", "local");
        delete();

        String system = "OMCC";
        String[] testDateFileName = {"CC_GD_ONLY_NULL.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());



    }


    /**
     * * 003      cc_gd_003                           cc_policy_001   BY  1       OMCC        I
     * 报案号为空，保单号不为空的工单数据
     * 入 CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO,CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY
     */
    @Test
    public void ods_cc_gd_regist_null(){
        System.setProperty("env", "local");
        delete();

        String system = "OMCC";
        String[] testDateFileName = {"CC_GD_REGISTNO_NULL.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        //               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","e85f9c|cc_policy_001|33010000"
        String middle_policy_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO";
        String middle_policy_key = "e85f9c|cc_policy_001|33010000";
        Map<String,String> middle_policy_Map = HbaseOperation.getRowMap(middle_policy_TableName,middle_policy_key);
        MatcherAssert.assertThat(middle_policy_Map, Matchers.notNullValue());

        //               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","e85f9c|cc_policy_001|33010000|2021-01-26"
        String policy_day_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY";
        String policy_day_key = "e85f9c|cc_policy_001|33010000|2021-01-26";
        Map<String,String> policy_day_Map = HbaseOperation.getRowMap(policy_day_TableName,policy_day_key);
        MatcherAssert.assertThat(policy_day_Map, Matchers.notNullValue());

//

        MatcherAssert.assertThat(middle_policy_Map.get("is_BY_ZL"), Matchers.is("1"));
//
        MatcherAssert.assertThat(policy_day_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("gd_insert_day"), Matchers.is("2021-01-26"));



    }


    /**
     * CC 正向入库，所有ODS，DWD，DWS表都触发
     * 001      cc_gd_001       cc_regist_001       cc_policy_001   CB  1       OMCC        I
     * 002      cc_gd_002       cc_regist_001                       TS  1       OMCC        I
     * 003      cc_gd_003                           cc_policy_001   BY  1       OMCC        I
     * 004      cc_gd_004                           cc_policy_001   TS  5       OMCC        I
     * 005      cc_gd_005                           cc_policy_001   CB  5       OMCC        I
     *
     */
    @Test
    public void CC() {
        System.setProperty("env", "local");
        delete();

        String system = "OMCC";
        String[] testDateFileName = {"CC_CB_BY_TS.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());


        /**
         * source 字段验证
         */
//        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","dc5c79|001"
        String gd1_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd1_key = "dc5c79|001";
        Map<String,String> gd1_Map = HbaseOperation.getRowMap(gd1_TableName,gd1_key);
        MatcherAssert.assertThat(gd1_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","93dd4d|002"
        String gd2_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd2_key = "93dd4d|002";
        Map<String,String> gd2_Map = HbaseOperation.getRowMap(gd2_TableName,gd2_key);
        MatcherAssert.assertThat(gd2_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","e88a49|003"
        String gd3_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd3_key = "e88a49|003";
        Map<String,String> gd3_Map = HbaseOperation.getRowMap(gd3_TableName,gd3_key);
        MatcherAssert.assertThat(gd3_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","113649|004"
        String gd4_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd4_key = "113649|004";
        Map<String,String> gd4_Map = HbaseOperation.getRowMap(gd4_TableName,gd4_key);
        MatcherAssert.assertThat(gd4_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","ce08be|005"
        String gd5_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd5_key = "ce08be|005";
        Map<String,String> gd5_Map = HbaseOperation.getRowMap(gd5_TableName,gd5_key);
        MatcherAssert.assertThat(gd5_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN","dc5c79|001"
        String com_TableName="CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN";
        String com_key = "dc5c79|001";
        Map<String,String> com_Map = HbaseOperation.getRowMap(com_TableName,com_key);
        MatcherAssert.assertThat(com_Map, Matchers.notNullValue());

//        MAX表
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|CB|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "cd6cf6|cc_regist_001|33010000|CB|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());


//        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|TS|2021-01-26"
        String max_regist_TsName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_Tskey = "cd6cf6|cc_regist_001|33010000|TS|2021-01-26";
        Map<String,String> max_regist_TsMap = HbaseOperation.getRowMap(max_regist_TsName,max_regist_Tskey);
        MatcherAssert.assertThat(max_regist_TsMap, Matchers.notNullValue());

        //中间表：
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","688cbf|cc_policy_001|33010000|2021-01-26"
        String policy_day_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY";
        String policy_day_key = "e85f9c|cc_policy_001|33010000|2021-01-26";
        Map<String,String> policy_day_Map = HbaseOperation.getRowMap(policy_day_TableName,policy_day_key);
        MatcherAssert.assertThat(policy_day_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "cd6cf6|cc_regist_001|33010000";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","e85f9c|cc_policy_001|33010000"
        String middle_policy_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO";
        String middle_policy_key = "e85f9c|cc_policy_001|33010000";
        Map<String,String> middle_policy_Map = HbaseOperation.getRowMap(middle_policy_TableName,middle_policy_key);
        MatcherAssert.assertThat(middle_policy_Map, Matchers.notNullValue());





        //物理表：
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26"
        String dwd_regist_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_key = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_Map = HbaseOperation.getRowMap(dwd_regist_day_TableName,dwd_regist_day_key);
        MatcherAssert.assertThat(dwd_regist_day_Map, Matchers.notNullValue());

        //        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|CB|33010000|2021-01-26"
        String dwd_regist_day_CBTableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_CBkey = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_CBMap = HbaseOperation.getRowMap(dwd_regist_day_CBTableName,dwd_regist_day_CBkey);
        MatcherAssert.assertThat(dwd_regist_day_CBMap, Matchers.notNullValue());



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        String dwd_policy_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO";
        String dwd_policy_day_key = "688cbf|cc_policy_001|33010000|2021-01-26";
        Map<String,String> dwd_policy_day_Map = HbaseOperation.getRowMap(dwd_policy_day_TableName,dwd_policy_day_key);
        MatcherAssert.assertThat(dwd_policy_day_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        String dwd_regist_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO";
        String dwd_regist_info_key = "b88651|cc_regist_001|33010000";
        Map<String,String> dwd_regist_info_Map = HbaseOperation.getRowMap(dwd_regist_info_TableName,dwd_regist_info_key);
        MatcherAssert.assertThat(dwd_regist_info_Map, Matchers.notNullValue());
//               get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        String dwd_policy_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO";
        String dwd_policy_info_key = "688cbf|cc_policy_001|33010000";
        Map<String,String> dwd_policy_info_Map = HbaseOperation.getRowMap(dwd_policy_info_TableName,dwd_policy_info_key);
        MatcherAssert.assertThat(dwd_policy_info_Map, Matchers.notNullValue());


//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        String dwd_gd1_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd1_key = "40281d|cc_gd_001";
        Map<String,String> dwd_gd1_Map = HbaseOperation.getRowMap(dwd_gd1_TableName,dwd_gd1_key);
        MatcherAssert.assertThat(dwd_gd1_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        String dwd_gd2_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd2_key = "bbfdb3|cc_gd_002";
        Map<String,String> dwd_gd2_Map = HbaseOperation.getRowMap(dwd_gd2_TableName,dwd_gd2_key);
        MatcherAssert.assertThat(dwd_gd2_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        String dwd_gd3_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd3_key = "318e50|cc_gd_003";
        Map<String,String> dwd_gd3_Map = HbaseOperation.getRowMap(dwd_gd3_TableName,dwd_gd3_key);
        MatcherAssert.assertThat(dwd_gd3_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        String dwd_gd4_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd4_key = "ef69dc|cc_gd_004";
        Map<String,String> dwd_gd4_Map = HbaseOperation.getRowMap(dwd_gd4_TableName,dwd_gd4_key);
        MatcherAssert.assertThat(dwd_gd4_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        String dwd_gd5_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd5_key = "103924|cc_gd_005";
        Map<String,String> dwd_gd5_Map = HbaseOperation.getRowMap(dwd_gd5_TableName,dwd_gd5_key);
        MatcherAssert.assertThat(dwd_gd5_Map, Matchers.notNullValue());

        //DWS
//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        String dws_cc_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String dws_cc_num_key = "d2f5cf|33010000";
        Map<String,String> dws_cc_num_Map = HbaseOperation.getRowMap(dws_cc_num_TableName,dws_cc_num_key);
        MatcherAssert.assertThat(dws_cc_num_Map, Matchers.notNullValue());

//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        String dws_day_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String dws_day_num_key = "d2f5cf|33010000|2021-01-26";
        Map<String,String> dws_day_num_Map = HbaseOperation.getRowMap(dws_day_num_TableName,dws_day_num_key);
        MatcherAssert.assertThat(dws_day_num_Map, Matchers.notNullValue());



        //中间表
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","e85f9c|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_TS"), Matchers.is("1"));
//         get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(middle_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY_ZL"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("cb_times_num"), Matchers.is("2"));
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(middle_policy_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("cb_times_num"), Matchers.is("6"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_more_3_cb"), Matchers.is("1"));


        //物理表
        //        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("call_request"), Matchers.is("CB"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("fact_reason"), Matchers.is("wating times too long"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("remindtimes"), Matchers.is("2"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("proces_jigou"), Matchers.is("33010000"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("detail_type"), Matchers.is("理赔_ZHLP_CC"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        MatcherAssert.assertThat(dwd_gd2_Map.get("gd_no"), Matchers.is("cc_gd_002"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("call_request"), Matchers.is("TS"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("remindtimes"), Matchers.is("2"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        MatcherAssert.assertThat(dwd_gd3_Map.get("gd_no"), Matchers.is("cc_gd_003"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("call_request"), Matchers.is("BY"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        MatcherAssert.assertThat(dwd_gd4_Map.get("gd_no"), Matchers.is("cc_gd_004"));
        MatcherAssert.assertThat(dwd_gd4_Map.get("call_request"), Matchers.is("TS"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        MatcherAssert.assertThat(dwd_gd5_Map.get("gd_no"), Matchers.is("cc_gd_005"));
        MatcherAssert.assertThat(dwd_gd5_Map.get("call_request"), Matchers.is("CB"));



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_regist_day_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_day_Map.get("call_request"), Matchers.is("TS"));
//        get"CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_policy_day_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_TS"), Matchers.is("1"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(dwd_regist_info_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY_ZL"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_more_3_cb"), Matchers.is(""));
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(dwd_policy_info_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_more_3_cb"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("max_cb_time"), Matchers.is("2021-01-26"));


        //DWS
//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_gd_num"), Matchers.is("2"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_regist_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("by_retention_policy_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_regist_num"), Matchers.is("1"));


//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        MatcherAssert.assertThat(dws_day_num_Map.get("cb_gd_num"), Matchers.is("2"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_gd_num"), Matchers.is("2"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_policy_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_regist_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_regist_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_day_num_Map.get("cb_3_policy_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_day_num_Map.get("more_3_cb_gd_num"), Matchers.is("1"));

    }

    /**
     * 数据跟新（工单1的催办次数跟新），标志位修改
     * 001      cc_gd_001       cc_regist_001       cc_policy_001   CB  6       OMCC       U
     * 002      cc_gd_002       cc_regist_001                       TS  1       OMCC
     * 003      cc_gd_003                           cc_policy_001   BY  1       OMCC
     * 004      cc_gd_004                           cc_policy_001   TS  5       OMCC
     * 005      cc_gd_005                           cc_policy_001   CB  5       OMCC
     */
    @Test
    public void updateInComming(){
        System.setProperty("env", "local");
        String system = "OMCC";
        CC();
        String[] testDateFileName = {"CC_UPDATE.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        /**
         * source 字段验证
         */
//        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","dc5c79|001"
        String gd1_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd1_key = "dc5c79|001";
        Map<String,String> gd1_Map = HbaseOperation.getRowMap(gd1_TableName,gd1_key);
        MatcherAssert.assertThat(gd1_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","93dd4d|002"
        String gd2_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd2_key = "93dd4d|002";
        Map<String,String> gd2_Map = HbaseOperation.getRowMap(gd2_TableName,gd2_key);
        MatcherAssert.assertThat(gd2_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","e88a49|003"
        String gd3_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd3_key = "e88a49|003";
        Map<String,String> gd3_Map = HbaseOperation.getRowMap(gd3_TableName,gd3_key);
        MatcherAssert.assertThat(gd3_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","113649|004"
        String gd4_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd4_key = "113649|004";
        Map<String,String> gd4_Map = HbaseOperation.getRowMap(gd4_TableName,gd4_key);
        MatcherAssert.assertThat(gd4_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","ce08be|005"
        String gd5_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd5_key = "ce08be|005";
        Map<String,String> gd5_Map = HbaseOperation.getRowMap(gd5_TableName,gd5_key);
        MatcherAssert.assertThat(gd5_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN","dc5c79|001"
        String com_TableName="CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN";
        String com_key = "dc5c79|001";
        Map<String,String> com_Map = HbaseOperation.getRowMap(com_TableName,com_key);
        MatcherAssert.assertThat(com_Map, Matchers.notNullValue());

//        MAX表
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|CB|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "cd6cf6|cc_regist_001|33010000|CB|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());


//        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|TS|2021-01-26"
        String max_regist_TsName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_Tskey = "cd6cf6|cc_regist_001|33010000|TS|2021-01-26";
        Map<String,String> max_regist_TsMap = HbaseOperation.getRowMap(max_regist_TsName,max_regist_Tskey);
        MatcherAssert.assertThat(max_regist_TsMap, Matchers.notNullValue());

        //中间表：
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","688cbf|cc_policy_001|33010000|2021-01-26"
        String policy_day_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY";
        String policy_day_key = "e85f9c|cc_policy_001|33010000|2021-01-26";
        Map<String,String> policy_day_Map = HbaseOperation.getRowMap(policy_day_TableName,policy_day_key);
        MatcherAssert.assertThat(policy_day_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "cd6cf6|cc_regist_001|33010000";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","e85f9c|cc_policy_001|33010000"
        String middle_policy_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO";
        String middle_policy_key = "e85f9c|cc_policy_001|33010000";
        Map<String,String> middle_policy_Map = HbaseOperation.getRowMap(middle_policy_TableName,middle_policy_key);
        MatcherAssert.assertThat(middle_policy_Map, Matchers.notNullValue());





        //物理表：
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26"
        String dwd_regist_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_key = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_Map = HbaseOperation.getRowMap(dwd_regist_day_TableName,dwd_regist_day_key);
        MatcherAssert.assertThat(dwd_regist_day_Map, Matchers.notNullValue());

        //        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|CB|33010000|2021-01-26"
        String dwd_regist_day_CBTableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_CBkey = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_CBMap = HbaseOperation.getRowMap(dwd_regist_day_CBTableName,dwd_regist_day_CBkey);
        MatcherAssert.assertThat(dwd_regist_day_CBMap, Matchers.notNullValue());



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        String dwd_policy_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO";
        String dwd_policy_day_key = "688cbf|cc_policy_001|33010000|2021-01-26";
        Map<String,String> dwd_policy_day_Map = HbaseOperation.getRowMap(dwd_policy_day_TableName,dwd_policy_day_key);
        MatcherAssert.assertThat(dwd_policy_day_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        String dwd_regist_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO";
        String dwd_regist_info_key = "b88651|cc_regist_001|33010000";
        Map<String,String> dwd_regist_info_Map = HbaseOperation.getRowMap(dwd_regist_info_TableName,dwd_regist_info_key);
        MatcherAssert.assertThat(dwd_regist_info_Map, Matchers.notNullValue());
//               get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        String dwd_policy_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO";
        String dwd_policy_info_key = "688cbf|cc_policy_001|33010000";
        Map<String,String> dwd_policy_info_Map = HbaseOperation.getRowMap(dwd_policy_info_TableName,dwd_policy_info_key);
        MatcherAssert.assertThat(dwd_policy_info_Map, Matchers.notNullValue());


//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        String dwd_gd1_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd1_key = "40281d|cc_gd_001";
        Map<String,String> dwd_gd1_Map = HbaseOperation.getRowMap(dwd_gd1_TableName,dwd_gd1_key);
        MatcherAssert.assertThat(dwd_gd1_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        String dwd_gd2_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd2_key = "bbfdb3|cc_gd_002";
        Map<String,String> dwd_gd2_Map = HbaseOperation.getRowMap(dwd_gd2_TableName,dwd_gd2_key);
        MatcherAssert.assertThat(dwd_gd2_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        String dwd_gd3_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd3_key = "318e50|cc_gd_003";
        Map<String,String> dwd_gd3_Map = HbaseOperation.getRowMap(dwd_gd3_TableName,dwd_gd3_key);
        MatcherAssert.assertThat(dwd_gd3_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        String dwd_gd4_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd4_key = "ef69dc|cc_gd_004";
        Map<String,String> dwd_gd4_Map = HbaseOperation.getRowMap(dwd_gd4_TableName,dwd_gd4_key);
        MatcherAssert.assertThat(dwd_gd4_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        String dwd_gd5_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd5_key = "103924|cc_gd_005";
        Map<String,String> dwd_gd5_Map = HbaseOperation.getRowMap(dwd_gd5_TableName,dwd_gd5_key);
        MatcherAssert.assertThat(dwd_gd5_Map, Matchers.notNullValue());

        //DWS
//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        String dws_cc_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String dws_cc_num_key = "d2f5cf|33010000";
        Map<String,String> dws_cc_num_Map = HbaseOperation.getRowMap(dws_cc_num_TableName,dws_cc_num_key);
        MatcherAssert.assertThat(dws_cc_num_Map, Matchers.notNullValue());

//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        String dws_day_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String dws_day_num_key = "d2f5cf|33010000|2021-01-26";
        Map<String,String> dws_day_num_Map = HbaseOperation.getRowMap(dws_day_num_TableName,dws_day_num_key);
        MatcherAssert.assertThat(dws_day_num_Map, Matchers.notNullValue());



        //中间表
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","e85f9c|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_TS"), Matchers.is("1"));
//         get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(middle_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY_ZL"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("cb_times_num"), Matchers.is("7"));
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(middle_policy_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("cb_times_num"), Matchers.is("6"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_more_3_cb"), Matchers.is("1"));


        //物理表
        //        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("call_request"), Matchers.is("CB"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("fact_reason"), Matchers.is("wating times too long"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("remindtimes"), Matchers.is("7"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("proces_jigou"), Matchers.is("33010000"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("detail_type"), Matchers.is("理赔_ZHLP_CC"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        MatcherAssert.assertThat(dwd_gd2_Map.get("gd_no"), Matchers.is("cc_gd_002"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("call_request"), Matchers.is("TS"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("remindtimes"), Matchers.is("2"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        MatcherAssert.assertThat(dwd_gd3_Map.get("gd_no"), Matchers.is("cc_gd_003"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("call_request"), Matchers.is("BY"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        MatcherAssert.assertThat(dwd_gd4_Map.get("gd_no"), Matchers.is("cc_gd_004"));
        MatcherAssert.assertThat(dwd_gd4_Map.get("call_request"), Matchers.is("TS"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        MatcherAssert.assertThat(dwd_gd5_Map.get("gd_no"), Matchers.is("cc_gd_005"));
        MatcherAssert.assertThat(dwd_gd5_Map.get("call_request"), Matchers.is("CB"));



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_regist_day_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_day_Map.get("call_request"), Matchers.is("TS"));
//        get"CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_policy_day_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_TS"), Matchers.is("1"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(dwd_regist_info_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY_ZL"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_more_3_cb"), Matchers.is("1"));
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(dwd_policy_info_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_more_3_cb"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("max_cb_time"), Matchers.is("2021-01-26"));


        //DWS
//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_gd_num"), Matchers.is("2"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_regist_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("by_retention_policy_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_regist_num"), Matchers.is("1"));


//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        MatcherAssert.assertThat(dws_day_num_Map.get("cb_gd_num"), Matchers.is("2"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_gd_num"), Matchers.is("2"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_policy_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_regist_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_regist_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_day_num_Map.get("cb_3_policy_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("more_3_cb_gd_num"), Matchers.is("2"));

    }

    /**
     * D操作类型的数据入库（工单2，工单5数据置为D操作类型），D类型的数据不参与标志位的判断
     * 001      cc_gd_001       cc_regist_001       cc_policy_001   CB  6       OMCC        U
     * 002      cc_gd_002       cc_regist_001                       TS  1       OMCC        D
     * 003      cc_gd_003                           cc_policy_001   BY  1       OMCC
     * 004      cc_gd_004                           cc_policy_001   TS  5       OMCC
     * 005      cc_gd_005                           cc_policy_001   CB  5       OMCC        D
     */
    @Test
    public void operationTypeIsDIncomming(){
        System.setProperty("env", "local");
        String system = "OMCC";
        updateInComming();

        String[] testDateFileName = {"CC_DELETE.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());


        /**
         * source 字段验证
         */
//        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","dc5c79|001"
        String gd1_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd1_key = "dc5c79|001";
        Map<String,String> gd1_Map = HbaseOperation.getRowMap(gd1_TableName,gd1_key);
        MatcherAssert.assertThat(gd1_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","93dd4d|002"
        String gd2_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd2_key = "93dd4d|002";
        Map<String,String> gd2_Map = HbaseOperation.getRowMap(gd2_TableName,gd2_key);
        MatcherAssert.assertThat(gd2_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","e88a49|003"
        String gd3_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd3_key = "e88a49|003";
        Map<String,String> gd3_Map = HbaseOperation.getRowMap(gd3_TableName,gd3_key);
        MatcherAssert.assertThat(gd3_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","113649|004"
        String gd4_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd4_key = "113649|004";
        Map<String,String> gd4_Map = HbaseOperation.getRowMap(gd4_TableName,gd4_key);
        MatcherAssert.assertThat(gd4_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_DOC","ce08be|005"
        String gd5_TableName="CB_ZJC:OMCC_T_CCIC_GD_DOC";
        String gd5_key = "ce08be|005";
        Map<String,String> gd5_Map = HbaseOperation.getRowMap(gd5_TableName,gd5_key);
        MatcherAssert.assertThat(gd5_Map, Matchers.notNullValue());
        //        get "CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN","dc5c79|001"
        String com_TableName="CB_ZJC:OMCC_T_CCIC_GD_COMPLAIN";
        String com_key = "dc5c79|001";
        Map<String,String> com_Map = HbaseOperation.getRowMap(com_TableName,com_key);
        MatcherAssert.assertThat(com_Map, Matchers.notNullValue());

//        MAX表
        //        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|CB|2021-01-26"
        String max_regist_TableName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_key = "cd6cf6|cc_regist_001|33010000|CB|2021-01-26";
        Map<String,String> max_regist_Map = HbaseOperation.getRowMap(max_regist_TableName,max_regist_key);
        MatcherAssert.assertThat(max_regist_Map, Matchers.notNullValue());


//        get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","cd6cf6|cc_regist_001|33010000|TS|2021-01-26"
        String max_regist_TsName="CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY";
        String max_regist_Tskey = "cd6cf6|cc_regist_001|33010000|TS|2021-01-26";
        Map<String,String> max_regist_TsMap = HbaseOperation.getRowMap(max_regist_TsName,max_regist_Tskey);
        MatcherAssert.assertThat(max_regist_TsMap, Matchers.notNullValue());

        //中间表：
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","688cbf|cc_policy_001|33010000|2021-01-26"
        String policy_day_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY";
        String policy_day_key = "e85f9c|cc_policy_001|33010000|2021-01-26";
        Map<String,String> policy_day_Map = HbaseOperation.getRowMap(policy_day_TableName,policy_day_key);
        MatcherAssert.assertThat(policy_day_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","cd6cf6|cc_regist_001|33010000"
        String middle_regist_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO";
        String middle_regist_key = "cd6cf6|cc_regist_001|33010000";
        Map<String,String> middle_regist_Map = HbaseOperation.getRowMap(middle_regist_TableName,middle_regist_key);
        MatcherAssert.assertThat(middle_regist_Map, Matchers.notNullValue());
//               get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","e85f9c|cc_policy_001|33010000"
        String middle_policy_TableName="CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO";
        String middle_policy_key = "e85f9c|cc_policy_001|33010000";
        Map<String,String> middle_policy_Map = HbaseOperation.getRowMap(middle_policy_TableName,middle_policy_key);
        MatcherAssert.assertThat(middle_policy_Map, Matchers.notNullValue());





        //物理表：
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|TS|33010000|2021-01-26"
        String dwd_regist_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_key = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_Map = HbaseOperation.getRowMap(dwd_regist_day_TableName,dwd_regist_day_key);
        MatcherAssert.assertThat(dwd_regist_day_Map, Matchers.notNullValue());

        //        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|CB|33010000|2021-01-26"
        String dwd_regist_day_CBTableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO";
        String dwd_regist_day_CBkey = "b88651|cc_regist_001|TS|33010000|2021-01-26";
        Map<String,String> dwd_regist_day_CBMap = HbaseOperation.getRowMap(dwd_regist_day_CBTableName,dwd_regist_day_CBkey);
        MatcherAssert.assertThat(dwd_regist_day_CBMap, Matchers.notNullValue());



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        String dwd_policy_day_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO";
        String dwd_policy_day_key = "688cbf|cc_policy_001|33010000|2021-01-26";
        Map<String,String> dwd_policy_day_Map = HbaseOperation.getRowMap(dwd_policy_day_TableName,dwd_policy_day_key);
        MatcherAssert.assertThat(dwd_policy_day_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        String dwd_regist_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO";
        String dwd_regist_info_key = "b88651|cc_regist_001|33010000";
        Map<String,String> dwd_regist_info_Map = HbaseOperation.getRowMap(dwd_regist_info_TableName,dwd_regist_info_key);
        MatcherAssert.assertThat(dwd_regist_info_Map, Matchers.notNullValue());
//               get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        String dwd_policy_info_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO";
        String dwd_policy_info_key = "688cbf|cc_policy_001|33010000";
        Map<String,String> dwd_policy_info_Map = HbaseOperation.getRowMap(dwd_policy_info_TableName,dwd_policy_info_key);
        MatcherAssert.assertThat(dwd_policy_info_Map, Matchers.notNullValue());


//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        String dwd_gd1_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd1_key = "40281d|cc_gd_001";
        Map<String,String> dwd_gd1_Map = HbaseOperation.getRowMap(dwd_gd1_TableName,dwd_gd1_key);
        MatcherAssert.assertThat(dwd_gd1_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        String dwd_gd2_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd2_key = "bbfdb3|cc_gd_002";
        Map<String,String> dwd_gd2_Map = HbaseOperation.getRowMap(dwd_gd2_TableName,dwd_gd2_key);
        MatcherAssert.assertThat(dwd_gd2_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        String dwd_gd3_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd3_key = "318e50|cc_gd_003";
        Map<String,String> dwd_gd3_Map = HbaseOperation.getRowMap(dwd_gd3_TableName,dwd_gd3_key);
        MatcherAssert.assertThat(dwd_gd3_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        String dwd_gd4_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd4_key = "ef69dc|cc_gd_004";
        Map<String,String> dwd_gd4_Map = HbaseOperation.getRowMap(dwd_gd4_TableName,dwd_gd4_key);
        MatcherAssert.assertThat(dwd_gd4_Map, Matchers.notNullValue());
//                get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        String dwd_gd5_TableName="CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO";
        String dwd_gd5_key = "103924|cc_gd_005";
        Map<String,String> dwd_gd5_Map = HbaseOperation.getRowMap(dwd_gd5_TableName,dwd_gd5_key);
        MatcherAssert.assertThat(dwd_gd5_Map, Matchers.notNullValue());

        //DWS
//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        String dws_cc_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM";
        String dws_cc_num_key = "d2f5cf|33010000";
        Map<String,String> dws_cc_num_Map = HbaseOperation.getRowMap(dws_cc_num_TableName,dws_cc_num_key);
        MatcherAssert.assertThat(dws_cc_num_Map, Matchers.notNullValue());

//                get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        String dws_day_num_TableName="CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM";
        String dws_day_num_key = "d2f5cf|33010000|2021-01-26";
        Map<String,String> dws_day_num_Map = HbaseOperation.getRowMap(dws_day_num_TableName,dws_day_num_key);
        MatcherAssert.assertThat(dws_day_num_Map, Matchers.notNullValue());




        //中间表
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","e85f9c|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(policy_day_Map.get("is_TS"), Matchers.is("1"));
//         get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(middle_regist_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_BY_ZL"), Matchers.nullValue());
        MatcherAssert.assertThat(middle_regist_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_regist_Map.get("cb_times_num"), Matchers.is("7"));
//        get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(middle_policy_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(middle_policy_Map.get("cb_times_num"), Matchers.is("6"));
        MatcherAssert.assertThat(middle_policy_Map.get("is_more_3_cb"), Matchers.is("1"));


        //物理表
        //        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","40281d|cc_gd_001"
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("call_request"), Matchers.is("CB"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("fact_reason"), Matchers.is("wating times too long"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("remindtimes"), Matchers.is("7"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("proces_jigou"), Matchers.is("33010000"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("gd_no"), Matchers.is("cc_gd_001"));
        MatcherAssert.assertThat(dwd_gd1_Map.get("detail_type"), Matchers.is("理赔_ZHLP_CC"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","bbfdb3|cc_gd_002"
        MatcherAssert.assertThat(dwd_gd2_Map.get("gd_no"), Matchers.is("cc_gd_002"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("call_request"), Matchers.is("TS"));
        MatcherAssert.assertThat(dwd_gd2_Map.get("remindtimes"), Matchers.is("2"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","318e50|cc_gd_003"
        MatcherAssert.assertThat(dwd_gd3_Map.get("gd_no"), Matchers.is("cc_gd_003"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("cur_nodecode"), Matchers.is("OMCC"));
        MatcherAssert.assertThat(dwd_gd3_Map.get("call_request"), Matchers.is("BY"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","ef69dc|cc_gd_004"
        MatcherAssert.assertThat(dwd_gd4_Map.get("gd_no"), Matchers.is("cc_gd_004"));
        MatcherAssert.assertThat(dwd_gd4_Map.get("call_request"), Matchers.is("TS"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","103924|cc_gd_005"
        MatcherAssert.assertThat(dwd_gd5_Map.get("gd_no"), Matchers.is("cc_gd_005"));
        MatcherAssert.assertThat(dwd_gd5_Map.get("call_request"), Matchers.is("CB"));



//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","b88651|cc_regist_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_regist_day_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_day_Map.get("call_request"), Matchers.is("TS"));
//        get"CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","688cbf|cc_policy_001|33010000|2021-01-26"
        MatcherAssert.assertThat(dwd_policy_day_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_day_Map.get("is_TS"), Matchers.is("1"));
//        get  "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","b88651|cc_regist_001|33010000"
        MatcherAssert.assertThat(dwd_regist_info_Map.get("regist_no"), Matchers.is("cc_regist_001"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_BY_ZL"), Matchers.is(""));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_regist_info_Map.get("is_more_3_cb"), Matchers.is("1"));
//        get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","688cbf|cc_policy_001|33010000"
        MatcherAssert.assertThat(dwd_policy_info_Map.get("policy_no"), Matchers.is("cc_policy_001"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_BY_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_CB_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_TS_ZL"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("is_more_3_cb"), Matchers.is("1"));
        MatcherAssert.assertThat(dwd_policy_info_Map.get("max_cb_time"), Matchers.is("2021-01-26"));


        //DWS
//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","d2f5cf|33010000"
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("cb_retention_regist_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("by_retention_policy_num"), Matchers.is("1"));

        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_cc_num_Map.get("ts_retention_regist_num"), Matchers.is("1"));


//        get  "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","d2f5cf|33010000|2021-01-26"
        MatcherAssert.assertThat(dws_day_num_Map.get("cb_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_gd_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_gd_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("by_policy_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_policy_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("cb_regist_num"), Matchers.is("1"));
        MatcherAssert.assertThat(dws_day_num_Map.get("ts_regist_num"), Matchers.is("0"));

        MatcherAssert.assertThat(dws_day_num_Map.get("cb_3_policy_num"), Matchers.is("1"));


        MatcherAssert.assertThat(dws_day_num_Map.get("more_3_cb_gd_num"), Matchers.is("1"));
    }


}
