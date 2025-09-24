package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Test_CC_TS_BY_CB_REAL extends TestBase {

    public static String systemCode = "OMCC";


    @Test
    /**
     * 测试数据清空
     */
    public void delete() {
        System.setProperty("env", "local");


        /**
         * TS2210302000012    REGIST_NO":"RDEJ720210000000000651    POLICY_NO":"PDEJ20450131000052400097   TS     REMINDTIMES":"2    2021-03-02 11:24:55  14010000
         * BY1210302000028                                                                                 BY     REMINDTIMES":"2    2021-03-02 11:20:36  14010000
         * BY1210302000025                                                                                 BY     REMINDTIMES":"0    2021-03-02 11:12:19  14010000
         * TS2210302000013                                                                                 TS     REMINDTIMES":"2    2021-03-02 11:27:55  14010000
         * BY1210302000027    REGIST_NO":"RDEJ720210000000000651    POLICY_NO":"PDEJ20450131000052400097   BY     REMINDTIMES":"2    2021-03-02 11:18:59  14010000
         *
         * BY1210302000024    REGIST_NO":"RDEJ720210000000000651    POLICY_NO":"PDEJ20450131000052400097   BY     REMINDTIMES":"0    2021-03-02 11:10:36  45010000
         *
         * CB1210302000030                                                                                 CB     REMINDTIMES":"1    2021-03-02 11:01:34  45010000
         * CB1210302000030                                          POLICY_NO":"PDEJ20450131000052400097   CB     REMINDTIMES":"2    2021-03-02 11:06:34  45010000
         * CB1210302000030    REGIST_NO":"RDEJ720210000000000651    POLICY_NO":"PDEJ20450131000052400097   CB     REMINDTIMES":"4    2021-03-02 11:13:34  45010000
         *
         * CB1210302000031                                                                                 CB     REMINDTIMES":"4    2021-03-02 11:15:22  13010000

         *
         * "CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM", "7eb042|14010000"
         * ts_retention_regist_num=1,by_retention_regist_num=1,
         * ts_retention_gd_num=2,by_retention_gd_num=3
         * select ts_retention_regist_num,by_retention_regist_num,ts_retention_gd_num,by_retention_gd_num from ch_zyy_zhlp.ex_dws_claim_dws_cc_rp_num where key = 'c7eb042|14010000';
         *
         *
         *
         * "CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM", "7eb042|14010000|2021-03-02"
         *  cb_gd_mun=0 by_gd_num=3 ts_gd_num=2 more_3_cb_gd_num=0
         * ts_regist_num=1  by_regist_num=1
         *
         *select by_gd_num,ts_gd_num,ts_regist_num,ts_policy_num,by_regist_num from ch_zyy_zhlp.ex_dws_claim_dws_cc_day_num where key='7eb042|14010000|2021-03-02';
         *
         *
         *
         *"CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM", "c6675f|45010000"
         *"CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM", "c6675f|45010000|2021-03-02"
         *
         *
         *
         *
         * select by_retention_regist_num,cb_retention_regist_num,by_retention_gd_num,cb_retention_gd_num from ch_zyy_zhlp.ex_dws_claim_dws_cc_rp_num where key = 'c6675f|45010000';
         * by_retention_regist_num=1,cb_retention_regist_num=1,
         * by_retention_gd_num=1,cb_retention_gd_num
         *
         */

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "09b16a|210302112455909896");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "6072e4|TS2210302000012|09b16a|210302112455909896");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "09b16a|210302112455909896");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY", "594430|PDEJ20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "ea2f59|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO", "594430|PDEJ20450131000052400097|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "4de217|RDEJ720210000000000651|TS|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "a5790e|PDEJ20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "a5790e|PDEJ20450131000052400097|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "6072e4|TS2210302000012");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "495a67|210302111036407612");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "6d0e07|BY1210302000024|495a67|210302111036407612");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "495a67|210302111036407612");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY", "f0a10b|PDEJ20450131000052400097|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "a5790e|PDEJ20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "a5790e|PDEJ20450131000052400097|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "6d0e07|BY1210302000024");


        //报案号、保单号为空
        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "11e8ba|BY1210302000028|57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "11e8ba|BY1210302000028");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "'6fb30c|210302111334671564'");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "cb5130|CB1210302000030|6fb30c|210302111334671564");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "6fb30c|210302111334671564");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY", "f0a10b|PDEJ20450131000052400097|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "294ebb|RDEJ720210000000000651|45010000|CB|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "294ebb|RDEJ720210000000000651|45010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO", "f0a10b|PDEJ20450131000052400097|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "4de217|RDEJ720210000000000651|CB|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "a5790e|PDEJ20450131000052400097|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "a5790e|PDEJ20450131000052400097|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "cb5130|CB1210302000030");



        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "893f08|210302111522787708");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "7dd797|CB1210302000031|893f08|210302111522787708");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "893f08|210302111522787708");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "ea2f59|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO", "594430|PDEJ20450131000052400097|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "4de217|RDEJ720210000000000651|TS|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "a5790e|PDEJ20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "a5790e|PDEJ20450131000052400097|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "6072e4|TS2210302000012");



        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM", "7eb042|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM", "c6675f|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM", "7eb042|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM", "c6675f|45010000|2021-03-02");



        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "262377|410302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "cb5130|CB1210302000030|262377|410302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "262377|410302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "cb5130|CB1210302000030");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "92ac4b|31030211133467156");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "cb5130|CB1210302000030|92ac4b|31030211133467156");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "92ac4b|31030211133467156");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY", "f0a10b|PDEJ20450131000052400097|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO", "f0a10b|PDEJ20450131000052400097|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "a5790e|PDEJ20450131000052400097|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "a5790e|PDEJ20450131000052400097|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "cb5130|CB1210302000030");


        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "1e45e3|310302112036759978");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "262377|410302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "5a0a60|BY1210302010028|57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "5a0a60|BY1210302010028|1e45e3|310302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "5a0a60|BY1210302010028|262377|410302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "57e721|210302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "1e45e3|310302112036759978");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "262377|410302112036759978");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY", "3cce00|TEST20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "2083f3|TEST720210000000000651|14010000|BY|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "2083f3|TEST720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO", "3cce00|TEST20450131000052400097|14010000");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "e909e0|TEST720210000000000651|BY|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO", "02977c|TEST20450131000052400097|14010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO", "02977c|TEST20450131000052400097|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "5a0a60|BY1210302010028");

        HbaseOperation.deleteRow("CB_ZJC:OMCC_T_CCIC_GD_DOC", "6fb30c|210302111334671564");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "cb5130|CB1210302000030|6fb30c|210302111334671564");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "6fb30c|210302111334671564");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "294ebb|RDEJ720210000000000651|45010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "4de217|RDEJ720210000000000651|CB|45010000|2021-03-02");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "cb5130|CB1210302000030");


    }

    @Test
    public void SmorkTest(){
        System.setProperty("env", "local");
        delete();
        String system = "OMCC";

        String[] testDateFileName = {"CC_REAL.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());
    }


    @Test
    public void 保单号为空_报案号工单号不为空_test() {
        System.setProperty("env", "local");
        delete();
        String system = "OMCC";

        String[] testDateFileName = {"CC_保单号为空_报案号工单号不为空.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());
//
        Map<String,String> CLAIM_DWD_CC_GD_DETAIL_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","cb5130|CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("call_request"),"CB");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("city_code"),"450100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode1"),"45000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode2"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode3"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode4"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode5"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode6"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname1"),"广西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname2"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname3"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname4"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname5"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname6"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("county_code"),"450103");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodecode"),"ZGSFP");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodename"),"总公司分配");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("detail_type"),"理赔工单_理赔员态度");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("elt_req_ot"),"2021-03-02 11:13:34.000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_time"),"2021-03-02 11:13:34");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("is_more_3"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("ori_opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("policy_no"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("proces_jigou"),"31990000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("province_code"),"450000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("remindtimes"),"5");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("risk_code"),"CX");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("scn_opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"A000016146548140000000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("scn_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"A000016146548140000000000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("sk_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"6fb30c|210302111334671564");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("src_sys"),"OMCC");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_cb_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_cb_gd_num_s1s_name"),"cb_gd_num");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_cb_gd_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_more_3_cb_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_more_3_cb_gd_num_s1s_name"),"more_3_cb_gd_num");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_day_num_s1s_c6675f|45010000|2021-03-02_s1s_more_3_cb_gd_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_rp_num_s1s_c6675f|45010000_s1s_cb_retention_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_rp_num_s1s_c6675f|45010000_s1s_cb_retention_gd_num_s1s_name"),"cb_retention_gd_num");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("summery_sign_s1s_claim_dws_cc_rp_num_s1s_c6675f|45010000_s1s_cb_retention_gd_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("target_scn_claim_dwd_cc_gd_detail_info_1"),"A000016146548140000000000000|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_M=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","6fb30c|210302111334671564");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_groupId"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_offset"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_partitionid"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_topicid"),"PL_XS_SYS0001");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("loaderTime"),"2021-03-02 11:17:36.597");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("messagekey"),"6fb30c|210302111334671564|A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("op_ts"),"2021-03-02 11:13:34.000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("operationType"),"I");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("primarykey"),"210302111334671564");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("priority"),"A00");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("rowid"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("scn"),"A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("seqid_original"),"0");
        Map<String,String> OMCC_MIDDLE_CC_GD_REGISTNO=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","294ebb|RDEJ720210000000000651|45010000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("call_request_CB1210302000030"),"CB");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("cb_times_num"),"5");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("cur_nodecode_CB1210302000030"),"ZGSFP");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("gd_insert_time_CB1210302000030"),"2021-03-02 11:13:34");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("gd_no_CB1210302000030"),"CB1210302000030");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("is_CB"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("is_CB_ZL"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("is_more_3_cb"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("max_cb_time"),"2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("oprationType_CB1210302000030"),"I");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("policy_no_CB1210302000030"),"");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("remindtimes_CB1210302000030"),"5");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("request_source_key"),"6fb30c|210302111334671564");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("risk_code_CB1210302000030"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("subcomcode2"),"45010000");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_1=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","cb5130|CB1210302000030|6fb30c|210302111334671564");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("effective"),"1");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("operationType"),"I");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("scn"),"A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("source_key"),"6fb30c|210302111334671564");
        Map<String,String> CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","4de217|RDEJ720210000000000651|CB|45010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("call_request"),"CB");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("city_code"),"450100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode1"),"45000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode2"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode3"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode4"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode5"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode6"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname1"),"广西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname2"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname3"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname4"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname5"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname6"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("county_code"),"450103");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("elt_req_ot"),"2021-03-02 11:13:34.000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("opertype_tab_omcc_max_cc_gd_registno_day_max_cc_gd_registno_day"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("ori_opertype_tab_omcc_max_cc_gd_registno_day_max_cc_gd_registno_day"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("province_code"),"450000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("scn_opertype_tab_omcc_max_cc_gd_registno_day_max_cc_gd_registno_day"),"A000016146548140000000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("scn_tab_omcc_max_cc_gd_registno_day_max_cc_gd_registno_day"),"A000016146548140000000000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("sk_tab_omcc_max_cc_gd_registno_day_max_cc_gd_registno_day"),"294ebb|RDEJ720210000000000651|45010000|CB|2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("src_sys"),"OMCC");


        Map<String,String> OMCC_T_CCIC_GD_DOC=HbaseOperation.getRowMap("CB_ZJC:OMCC_T_CCIC_GD_DOC","6fb30c|210302111334671564");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("doc_id"),"210302111304706761");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("fgsdealproreason_hf"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("flow_id"),"F200714205800862000341");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("form_id"),"42e28b95-2d1b-4f96-b4bb-464c637bb6bf");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("formdata_id"),"210302111334671564");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("frame_number"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time"),"2021-03-02 11:13:34");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time_orignal"),"2021-03-02 11:13:34");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("policy_no"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("relation_registno"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remarkcontent"),"WEFDE");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remind_content"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remind_type"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remindtimes"),"5");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("risk_code"),"CX");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scene_id"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn"),"A000016146548140000000000000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn_original"),"1614654814000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("src_sys"),"OMCC");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("subcomcode2"),"45010000");


    }


    @Test
    public void 报案号保单号工单号都不为空_test() {
        System.setProperty("env", "local");
        delete();
        String system = "OMCC";

        String[] testDateFileName = {"CC_报案号保单号工单号都不为空.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());
//
//       get "CB_ZJC:OMCC_T_CCIC_GD_DOC","09b16a|210302112455909896"
//       get "CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","6072e4|TS2210302000012|09b16a|210302112455909896"
//       get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","594430|PDEJ20450131000052400097|14010000|2021-03-02"
//       get "CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02"
//       get "CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","ea2f59|RDEJ720210000000000651|14010000"
//       get "CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","594430|PDEJ20450131000052400097|14010000"
//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","4de217|RDEJ720210000000000651|TS|14010000|2021-03-02"
//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","a5790e|PDEJ20450131000052400097|14010000|2021-03-02"
//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","4de217|RDEJ720210000000000651|14010000"
//       get "CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","a5790e|PDEJ20450131000052400097|14010000"

        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_M=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","09b16a|210302112455909896");

        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("messagekey"),"09b16a|210302112455909896|A000016146554950000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("op_ts"),"2021-03-02 11:24:55.000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("operationType"),"U");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("primarykey"),"210302112455909896");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("scn"),"A000016146554950000000000000");

        Map<String,String> OMCC_MIDDLE_CC_GD_POLICYNO_DAY=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","594430|PDEJ20450131000052400097|14010000|2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("call_request_TS2210302000012"),"TS");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("regist_no_TS2210302000012"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("risk_code_TS2210302000012"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("subcomcode2"),"14010000");

        Map<String,String> CLAIM_DWD_CC_GD_REGISTNO_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO","4de217|RDEJ720210000000000651|14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("cb_times_num"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("elt_req_ot"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_BY"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_BY_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_CB"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_CB_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_TS"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_TS_ZL"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("is_more_3_cb"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("max_cb_time"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("risk_code"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_INFO.get("src_sys"),"OMCC");

        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_1=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","6072e4|TS2210302000012|09b16a|210302112455909896");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("effective"),"1");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("gd_no"),"TS2210302000012");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("operationType"),"U");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("source_key"),"09b16a|210302112455909896");

        Map<String,String> OMCC_MIDDLE_CC_GD_POLICYNO=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","594430|PDEJ20450131000052400097|14010000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("call_request_TS2210302000012"),"TS");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("cur_nodecode_TS2210302000012"),"ZGSFP");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("gd_insert_time_TS2210302000012"),"2021-03-02 11:24:55");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("gd_no_TS2210302000012"),"TS2210302000012");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("oprationType_TS2210302000012"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("regist_no_TS2210302000012"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("remindtimes_TS2210302000012"),"3");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("request_source_key"),"09b16a|210302112455909896");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("risk_code_TS2210302000012"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("subcomcode2"),"14010000");


        Map<String,String> CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO","4de217|RDEJ720210000000000651|TS|14010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("call_request"),"TS");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("province_code"),"140000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO.get("src_sys"),"OMCC");

        Map<String,String> OMCC_T_CCIC_GD_DOC=HbaseOperation.getRowMap("CB_ZJC:OMCC_T_CCIC_GD_DOC","09b16a|210302112455909896");

        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_type"),"02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_typename"),"理赔工单");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("businessattributname"),"业务员销售（直销）");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("call_request"),"TS");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("call_requestname"),"投诉");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("cur_nodecode"),"ZGSFP");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("formdata_id"),"210302112455909896");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time"),"2021-03-02 11:24:55");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time_orignal"),"2021-03-02 11:24:55");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_no"),"TS2210302000012");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("risk_code"),"CX");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("rowid"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scene_id"),"GDTIMELINE_NODE");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn"),"A000016146554950000000000000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn_original"),"1614655495000");

        Map<String,String> CLAIM_DWS_CC_RP_NUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","7eb042|14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("province_code"),"140000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("ts_retention_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("ts_retention_regist_num"),"1");

        Map<String,String> OMCC_MAX_CC_GD_REGISTNO_DAY=HbaseOperation.getRowMap("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY","ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02");

        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("business_type"),"02");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("cur_nodecode"),"ZGSFP");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("cur_nodename"),"总公司分配");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("formdata_id"),"210302112455909896");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("frame_number"),"DFNCRULU3C1F27100");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("gd_insert_time"),"2021-03-02 11:24:55");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("register_idno"),"");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("relation_cancel_ins"),"");
        Assert.assertEquals(OMCC_MAX_CC_GD_REGISTNO_DAY.get("scn_original"),"1614655495000");


        Map<String,String> CLAIM_DWD_CC_GD_DETAIL_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","6072e4|TS2210302000012");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("call_request"),"TS");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodecode"),"ZGSFP");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodename"),"总公司分配");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("detail_type"),"理赔工单_理赔业务_理赔材料");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("elt_req_ot"),"2021-03-02 11:24:55.000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_time"),"2021-03-02 11:24:55");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_no"),"TS2210302000012");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("is_more_3"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("ori_opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("proces_jigou"),"31990000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("province_code"),"140000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("remindtimes"),"3");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("risk_code"),"CX");

        Map<String,String> CLAIM_DWS_CC_DAY_NUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","7eb042|14010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("province_code"),"140000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("ts_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("ts_regist_num"),"1");

        Map<String,String> OMCC_MIDDLE_CC_GD_REGISTNO=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO","ea2f59|RDEJ720210000000000651|14010000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("call_request_TS2210302000012"),"TS");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("cur_nodecode_TS2210302000012"),"ZGSFP");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("gd_insert_time_TS2210302000012"),"2021-03-02 11:24:55");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("gd_no_TS2210302000012"),"TS2210302000012");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("is_TS"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("is_TS_ZL"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("oprationType_TS2210302000012"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("policy_no_TS2210302000012"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("regist_no"),"RDEJ720210000000000651");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("remindtimes_TS2210302000012"),"3");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("request_source_key"),"09b16a|210302112455909896");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("risk_code_TS2210302000012"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("scn_TS2210302000012"),"A000016146554950000000000000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_REGISTNO.get("subcomcode2"),"14010000");

        Map<String,String> CLAIM_DWD_CC_GD_POLICYNO_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","a5790e|PDEJ20450131000052400097|14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("cb_times_num"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("elt_req_ot"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_BY"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_BY_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_CB"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_CB_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_TS"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_TS_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_more_3_cb"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("max_cb_time"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("operationType"),"U");

        Map<String,String> CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","a5790e|PDEJ20450131000052400097|14010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("elt_req_ot"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_BY"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_CB"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_TS"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("operationType"),"U");
    }

    @Test
    //    * CB1210302000030                                                                                 CB     REMINDTIMES":"1    2021-03-02 11:01:34  45010000
    public void 报案号保单号都为空_工单号不为空_test() {
        System.setProperty("env", "local");
        delete();
        String system = "OMCC";

        String[] testDateFileName = {"CC_报案号保单号为空_工单号不为空.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        Map<String,String> CLAIM_DWD_CC_GD_DETAIL_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","cb5130|CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("call_request"),"BY");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodecode"),"ZGSSH");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodename"),"总公司审核");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("detail_type"),"理赔工单_理赔业务_价格(理赔金额)争议");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("elt_req_ot"),"2021-03-02 11:20:36.000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_time"),"2021-03-02 11:01:36");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("is_more_3"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("ori_opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("policy_no"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("proces_jigou"),"31990000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("province_code"),"140000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("regist_no"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("remindtimes"),"3");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("risk_code"),"CX");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("src_sys"),"OMCC");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_M=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","262377|410302112036759978");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_groupId"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_offset"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_partitionid"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_topicid"),"PL_XS_SYS0001");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("loaderTime"),"2021-03-02 16:07:13.233");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("messagekey"),"262377|410302112036759978|A000016146548130000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("op_ts"),"2021-03-02 11:20:36.000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("operationType"),"U");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("primarykey"),"410302112036759978");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("priority"),"A00");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("rowid"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("scn"),"A000016146548130000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("seqid_original"),"0");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_1=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","cb5130|CB1210302000030|262377|410302112036759978");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("effective"),"1");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("operationType"),"U");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("scn"),"A000016146548130000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("source_key"),"262377|410302112036759978");
        Map<String,String> OMCC_T_CCIC_GD_DOC=HbaseOperation.getRowMap("CB_ZJC:OMCC_T_CCIC_GD_DOC","262377|410302112036759978");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_minor"),"020204");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_minorname"),"价格(理赔金额)争议");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_project"),"0202");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_projectname"),"理赔业务");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_type"),"02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_typename"),"理赔工单");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("businessattributname"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("call_request"),"BY");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("case_type"),"未结");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("check_usercode"),"8000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("comcode"),"14010000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("formdata_id"),"410302112036759978");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("frame_number"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time"),"2021-03-02 11:01:36");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time_orignal"),"2021-03-02 11:01:36");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_no"),"CB1210302000030");


        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("policy_no"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("regist_no"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remindtimes"),"3");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("reopen_times"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("report_type"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn"),"A000016146548130000000000000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn_original"),"1614654813000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("src_sys"),"OMCC");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("subcomcode2"),"14010000");




    }

    @Test
    //    * CB1210302000030                                          POLICY_NO":"PDEJ20450131000052400097   CB     REMINDTIMES":"2    2021-03-02 11:06:34  45010000
    public void 报案号为空_保单号工单号不为空_test() {
        System.setProperty("env", "local");
        String system = "OMCC";
        delete();
        String[] testDateFileName = {"CC_报案号为空_保单号工单号不为空.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        Map<String,String> CLAIM_DWD_CC_GD_DETAIL_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO","cb5130|CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("call_request"),"CB");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("city_code"),"450100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode1"),"45000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode2"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode3"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode4"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode5"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comcode6"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname1"),"广西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname2"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname3"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname4"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname5"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("comname6"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("county_code"),"450103");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodecode"),"ZGSFP");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("cur_nodename"),"总公司分配");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("detail_type"),"理赔工单_理赔员态度");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("elt_req_ot"),"2021-03-02 11:13:34.000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_insert_time"),"2021-03-02 11:10:34");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("is_more_3"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("ori_opertype_tab_omcc_t_ccic_gd_doc_t_ccic_gd_doc"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("proces_jigou"),"31990000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("province_code"),"450000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("regist_no"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("remindtimes"),"5");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("risk_code"),"CX");
        Assert.assertEquals(CLAIM_DWD_CC_GD_DETAIL_INFO.get("src_sys"),"OMCC");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_M=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M","92ac4b|31030211133467156");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_groupId"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_offset"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_partitionid"),"2");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("k_topicid"),"PL_XS_SYS0001");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("loaderTime"),"2021-03-02 11:17:36.597");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("messagekey"),"92ac4b|31030211133467156|A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("op_ts"),"2021-03-02 11:13:34.000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("operationType"),"I");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("primarykey"),"31030211133467156");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("priority"),"A00");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("rowid"),"");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("scn"),"A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_M.get("seqid_original"),"0");
        Map<String,String> OMCC_MIDDLE_CC_GD_POLICYNO_DAY=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO_DAY","f0a10b|PDEJ20450131000052400097|45010000|2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("call_request_CB1210302000030"),"CB");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("gd_no_CB1210302000030"),"CB1210302000030");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("is_CB"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("operationType_CB1210302000030"),"I");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("regist_no_CB1210302000030"),"");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("risk_code_CB1210302000030"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("scn_CB1210302000030"),"A000016146548140000000000000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO_DAY.get("subcomcode2"),"45010000");
        Map<String,String> CLAIM_DWD_CC_GD_POLICYNO_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_INFO","a5790e|PDEJ20450131000052400097|45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("cb_times_num"),"5");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("city_code"),"450100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode1"),"45000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode2"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode3"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode4"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode5"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comcode6"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname1"),"广西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname2"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname3"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname4"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname5"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("comname6"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("county_code"),"450103");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("elt_req_ot"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_BY"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_BY_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_CB"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_CB_ZL"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_TS"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_TS_ZL"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("is_more_3_cb"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("max_cb_time"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("opertype_tab_omcc_middle_cc_gd_policyno_middle_cc_gd_policyno"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("ori_opertype_tab_omcc_middle_cc_gd_policyno_middle_cc_gd_policyno"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_INFO.get("province_code"),"450000");
        Map<String,String> IDX_OMCC_T_CCIC_GD_DOC_INDEX_1=HbaseOperation.getRowMap("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1","cb5130|CB1210302000030|92ac4b|31030211133467156");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("effective"),"1");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("operationType"),"I");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("scn"),"A000016146548140000000000000");
        Assert.assertEquals(IDX_OMCC_T_CCIC_GD_DOC_INDEX_1.get("source_key"),"92ac4b|31030211133467156");
        Map<String,String> OMCC_MIDDLE_CC_GD_POLICYNO=HbaseOperation.getRowMap("CB_ZJC:OMCC_MIDDLE_CC_GD_POLICYNO","f0a10b|PDEJ20450131000052400097|45010000");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("call_request_CB1210302000030"),"CB");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("cb_times_num"),"5");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("cur_nodecode_CB1210302000030"),"ZGSFP");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("gd_insert_time_CB1210302000030"),"2021-03-02 11:10:34");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("gd_no_CB1210302000030"),"CB1210302000030");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("is_CB"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("is_CB_ZL"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("is_more_3_cb"),"1");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("max_cb_time"),"2021-03-02");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("operationType"),"U");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("oprationType_CB1210302000030"),"I");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("regist_no_CB1210302000030"),"");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("remindtimes_CB1210302000030"),"5");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("request_source_key"),"92ac4b|31030211133467156");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("risk_code_CB1210302000030"),"CX");
        Assert.assertEquals(OMCC_MIDDLE_CC_GD_POLICYNO.get("subcomcode2"),"45010000");
        Map<String,String> CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO","a5790e|PDEJ20450131000052400097|45010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("city_code"),"450100");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode1"),"45000000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode2"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode3"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode4"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode5"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comcode6"),"45010000");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname1"),"广西");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname2"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname3"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname4"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname5"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("comname6"),"广西分公司");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("county_code"),"450103");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("elt_req_ot"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_BY"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_CB"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("is_TS"),"");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("opertype_tab_omcc_middle_cc_gd_policyno_day_middle_cc_gd_policyno_day"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("ori_opertype_tab_omcc_middle_cc_gd_policyno_day_middle_cc_gd_policyno_day"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(CLAIM_DWD_CC_GD_POLICYNO_DAY_INFO.get("province_code"),"450000");
        Map<String,String> OMCC_T_CCIC_GD_DOC=HbaseOperation.getRowMap("CB_ZJC:OMCC_T_CCIC_GD_DOC","92ac4b|31030211133467156");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_type"),"02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("business_typename"),"理赔工单");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("businessattributname"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("call_request"),"CB");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("call_requestname"),"催办");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("doc_id"),"210302111304706761");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("flow_id"),"F200714205800862000341");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("form_id"),"42e28b95-2d1b-4f96-b4bb-464c637bb6bf");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("formdata_id"),"31030211133467156");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time"),"2021-03-02 11:10:34");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_insert_time_orignal"),"2021-03-02 11:10:34");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("gd_no"),"CB1210302000030");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("is_check"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("policy_no"),"PDEJ20450131000052400097");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("proces_owner_code"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("regist_no"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remarkcontent"),"WEFDE");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remind_content"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remind_type"),"");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("remindtimes"),"5");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("scn_original"),"1614654814000");
        Assert.assertEquals(OMCC_T_CCIC_GD_DOC.get("src_sys"),"OMCC");

    }

    @Test
    //    * CB1210302000030    REGIST_NO":"RDEJ720210000000000651    POLICY_NO":"PDEJ20450131000052400097   CB     REMINDTIMES":"4    2021-03-02 11:13:34  45010000
    public void 同一工单无报案保单入库_有保单入库_有报案入库test() {
        System.setProperty("env", "local");
        delete();
        String system = "OMCC";
        String[] testDateFileName = {"同一工单无报案保单入库_有保单入库_有报案入库.json"};

        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());


        Map<String,String> CLAIM_DWS_CC_DAY_NUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DAY_NUM","7eb042|14010000|2021-03-02");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("by_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("by_policy_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("by_regist_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("gd_insert_day"),"2021-03-02");
        Assert.assertEquals(CLAIM_DWS_CC_DAY_NUM.get("province_code"),"140000");
        Map<String,String> CLAIM_DWS_CC_RP_NUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_RP_NUM","7eb042|14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("by_retention_gd_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("by_retention_policy_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("by_retention_regist_num"),"0");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("city_code"),"140100");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode1"),"14000000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode2"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode3"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode4"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode5"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comcode6"),"14010000");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname1"),"山西");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname2"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname3"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname4"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname5"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("comname6"),"山西分公司");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("county_code"),"140109");
        Assert.assertEquals(CLAIM_DWS_CC_RP_NUM.get("province_code"),"140000");

        delete();
    }



    public void test_AssertGeneral() {
        System.setProperty("env", "local");
        Map<String, String> checkMap = new HashMap<>();

        checkMap.put("CB_ZJC:OMCC_T_CCIC_GD_DOC", "6fb30c|210302111334671564");
        checkMap.put("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_1", "cb5130|CB1210302000030|6fb30c|210302111334671564");
        checkMap.put("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_GD_DOC_INDEX_M", "6fb30c|210302111334671564");
        checkMap.put("CB_ZJC:OMCC_MAX_CC_GD_REGISTNO_DAY", "ea2f59|RDEJ720210000000000651|14010000|TS|2021-03-02");
        checkMap.put("CB_ZJC:OMCC_MIDDLE_CC_GD_REGISTNO", "294ebb|RDEJ720210000000000651|45010000");
        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_DAY_INFO", "4de217|RDEJ720210000000000651|CB|45010000|2021-03-02");
        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_REGISTNO_INFO", "4de217|RDEJ720210000000000651|14010000");
        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWD_CC_GD_DETAIL_INFO", "cb5130|CB1210302000030");


        checkMap.entrySet().forEach(entry -> {
            String tableName = entry.getKey();
            String key = entry.getValue();
            Map<String, String> resultMap = HbaseOperation.getRowMap(tableName, key);
            String shortName = tableName.split("\\:")[1];
            System.out.println("Map<String,String> " + shortName + "=HbaseOperation.getRowMap(\"" + tableName + "\",\"" + key + "\");");
            resultMap.entrySet().forEach(entry1 -> {
                String name = entry1.getKey();
                String value = entry1.getValue();
                if (name.startsWith("etl_")
                        || name.equals("dataFallbackTime")
                        || name.startsWith("fallback")
                        || name.startsWith("rb_")
                        || name.startsWith("create_time")
                        || name.startsWith("update_time")) {
                    return;
                }
                System.out.println("Assert.assertEquals(" + shortName + ".get(\"" + name + "\"),\"" + value + "\");");
            });
        });
    }
}
