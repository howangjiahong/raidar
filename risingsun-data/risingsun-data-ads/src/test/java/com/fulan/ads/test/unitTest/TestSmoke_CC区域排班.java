package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.DateUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_CC区域排班
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/2/4 16:38
 * @VSERSION 1.0
 **/
public class TestSmoke_CC区域排班  extends OdsTestBase {
    protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();

    @Test
    public void test_CC区域排班_scn数据校验(){

        /**


         * 系统号
         */
        String sysCode = "OMCC";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "OMCC_work_数据scn校验.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);
    }

    @Test
    public void test_CC区域排班_分母(){
        /**
         *删除数据
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_SURVEYOR_AREA_INDEX_M","29ffdb|2.01112224620236128E17");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_SURVEYOR_AREA_INDEX_M","29ffdb|2.01112224620236128E17");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_MAX_CC_SURVEYOR_AREA_INDEX_1","275813|2.0000000000973658E19|52dec2|2.01112224620229792E17");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_MAX_CC_SURVEYOR_AREA_INDEX_1","275813|2.0000000000973658E19|29ffdb|2.01112224620236128E17");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_SURVEYOR_AREA","52dec2|2.01112224620229792E17");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_SURVEYOR_AREA","29ffdb|2.01112224620236128E17");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|12000048");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|120115");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_DISTRICT_AREA","534423|120000|120115");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_DISTRICT_AREA","534423|120000|12000048");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_AREA","89a5cf|01|12010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_AREA","44d1e1|02|12010000");
        /**
         * 系统号
         */
        String sysCode = "OMCC";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "OMCC_任务区域.json",
                "omcc_数据排班_排班日期拆分_单天.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);


        Map<String,String> CLAIM_DWS_CC_DUTY_DISTRICT_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_DISTRICT_AREA","534423|120000|12000048");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA.get("dws_st_01_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA.get("dws_st_02_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA.get("district_code"),"12000048");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA.get("province_code"),"120000");

        Map<String,String> CLAIM_DWS_CC_DUTY_DISTRICT_AREA2=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_DISTRICT_AREA","534423|120000|120115");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA2.get("dws_st_01_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA2.get("dws_st_02_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA2.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA2.get("district_code"),"120115");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_DISTRICT_AREA2.get("province_code"),"120000");




        Map<String,String> CLAIM_DWS_CC_DUTY_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_AREA","89a5cf|01|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("district_scheduling_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("district_scheduling_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("province_code"),"120000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA.get("scheduling_num"),"2");

        Map<String,String> CLAIM_DWS_CC_DUTY_AREA3=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_DUTY_AREA","44d1e1|02|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("district_scheduling_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("district_scheduling_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("province_code"),"120000");
        Assert.assertEquals(CLAIM_DWS_CC_DUTY_AREA3.get("scheduling_num"),"2");


        Map<String,String> CLAIM_DWD_CC_DUTY_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|12000048");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("district_code"),"12000048");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("duty_day"),"01,02,");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("ori_opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("ori_opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("province_code"),"120000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("scn_opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"A000016124254500190000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("scn_opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"A000016124254588350000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("scn_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"A000016124254500190000000000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("scn_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"A000016124254588350000000000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("sk_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"52dec2|2.01112224620229792E17");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("sk_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"012637|3.0111222462022E19|01,02,|1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("src_sys"),"OMCC");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_01_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_01_scheduling_num_s1s_name"),"dws_st_01_scheduling_num");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_01_scheduling_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_02_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_02_scheduling_num_s1s_name"),"dws_st_02_scheduling_num");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|12000048_s1s_dws_st_02_scheduling_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA.get("surveyor_code"),"8000764584");

        Map<String,String> CLAIM_DWD_CC_DUTY_AREA2=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|120115");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("district_code"),"120115");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("duty_day"),"01,02,");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("ori_opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("ori_opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"I");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("province_code"),"120000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("scn_opertype_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"A000016124254502050000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("scn_opertype_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"A000016124254588350000000000_0");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("scn_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"A000016124254502050000000000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("scn_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"A000016124254588350000000000");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("sk_tab_omcc_max_cc_surveyor_area_max_cc_surveyor_area"),"29ffdb|2.01112224620236128E17");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("sk_tab_omcc_max_cc_surveyor_work_max_cc_surveyor_work"),"012637|3.0111222462022E19|01,02,|1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("src_sys"),"OMCC");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_01_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_01_scheduling_num_s1s_name"),"dws_st_01_scheduling_num");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_01_scheduling_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_02_scheduling_num"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_02_scheduling_num_s1s_name"),"dws_st_02_scheduling_num");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("summery_sign_s1s_claim_dws_cc_duty_district_area_s1s_534423|120000|120115_s1s_dws_st_02_scheduling_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_CC_DUTY_AREA2.get("surveyor_code"),"8000764584");
    }

    @Test
    public void test_人员在线区域_APP签到_分子_上线(){
        /**
         *删除数据
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_APP_CLAIM_SIGN_INDEX_M","9cb55e|210210092653228875");
        HbaseOperation.deleteRow("CB_ZJC:OMCC_MAX_CC_APP_CLAIM_SIGN","bc1a18|8000586924|2021-02-10|43030001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|120115");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|12000048");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|120115");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|12000048");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","1208c4|10|12010000");
        /**
         * 系统号
         */
        String sysCode = "OMCC";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "omcc_人员在线区域_app签到.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

        Map<String,String> CLAIM_DWS_CC_SIGN_DISTRICT_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|120115");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("district_code"),"120115");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_01_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_02_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("province_code"),"120000");

        Map<String,String> CLAIM_DWS_CC_SIGN_DISTRICT_AREA2=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|12000048");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA2.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA2.get("district_code"),"12000048");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_01_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_02_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA2.get("province_code"),"120000");


        Map<String,String> CLAIM_DWS_CC_SIGN_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","89a5cf|01|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_day"),"01");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_num"),"2");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("province_code"),"120000");


        Map<String,String> CLAIM_DWS_CC_SIGN_AREA2=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","44d1e1|02|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("district_online_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("district_online_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("online_day"),"02");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("online_num"),"2");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("province_code"),"120000");
    }

    @Test
    public void test_人员在线区域_线上签到_分子_上线(){
        /**
         *删除数据
         */

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_OMCC_T_CCIC_ONLINE_CLAIM_SIGN_INDEX_M","e56f3d|210210092707259234");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|12000048");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|120115");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","1208c4|10|12010000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|12000048");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|120115");



        /**
         * 系统号
         */
        String sysCode = "OMCC";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "omcc_人员在线区域_线上签到.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

        Map<String,String> CLAIM_DWS_CC_SIGN_DISTRICT_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|120115");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("city_code"),"120100");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("district_code"),"120115");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_01_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("dws_st_02_online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_DISTRICT_AREA.get("province_code"),"120000");




        Map<String,String> CLAIM_DWS_CC_SIGN_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","89a5cf|01|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_day"),"01");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_num"),"2");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("province_code"),"120000");


        Map<String,String> CLAIM_DWS_CC_SIGN_AREA2=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","44d1e1|02|12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode1"),"12000000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode2"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode3"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode4"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode5"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comcode6"),"12010000");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname1"),"天津");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname2"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname3"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname4"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname5"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("comname6"),"天津分公司");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("district_online_num_12000048"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("district_online_num_120115"),"1");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("online_day"),"02");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("online_num"),"2");
        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA2.get("province_code"),"120000");
    }

//    @Test
//    public void test_人员在线区域签到_多人签到同一省份的不同区域_分子_上线(){
//        /**
//         *删除数据
//         */
//
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|120115");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","44999e|8000764584|01,02,|12000048");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|120115");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_DISTRICT_AREA","534423|120000|12000048");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","1208c4|10|12010000");
//
//        /**
//         * 系统号
//         */
//        String sysCode = "OMCC";
//        /**
//         * TOPIC
//         */
//        String topic = "cx_TEST";
//        /**
//         * 依赖的数据文件名
//         */
//        String[] dependDataFileNames = {
//                "OMCC_多人签到不同的区域.json"
//        };
//        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
//        batchOffsetInfo.put("k_partitionId", "999");
//        /**
//         * 依赖数据入库
//         */
//        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
//        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
//        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);
//
//        Map<String,String> CLAIM_DWS_CC_SIGN_AREA=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","1208c4|10|12010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode1"),"45000000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode2"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode3"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode4"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode5"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comcode6"),"45010000");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname1"),"广西");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname2"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname3"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname4"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname5"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("comname6"),"广西分公司");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_450123"),"1");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("district_online_num_00000000"),"1");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_day"),"10");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("online_num"),"2");
//        Assert.assertEquals(CLAIM_DWS_CC_SIGN_AREA.get("province_code"),"450000");
//
//    }

    @Test
    public void test_人员在线区域签到_多人签到同一省份的不同区域_分子_下线(){
        /**
         * 系统号
         */
        String sysCode = "OMCC";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "omcc_人员在线区域签到_多人签到同一区域_下线.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

    }

    @Test
    public void test_线上签退_(){

        Map<String,String> checkMap = new HashMap<>();
//        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWD_CC_DUTY_AREA","275813|2.0000000000973658E19|01,02,|12000048");
        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWS_CC_SIGN_AREA","1208c4|10|12010000");

        checkMap.entrySet().forEach(entry->{
            String tableName = entry.getKey();
            String key = entry.getValue();
            Map<String,String> resultMap = HbaseOperation.getRowMap(tableName,key);
            String shortName = tableName.split("\\:")[1];
            System.out.println("Map<String,String> "+shortName+"=HbaseOperation.getRowMap(\""+tableName+"\",\""+key+"\");");
            resultMap.entrySet().forEach(entry1->{
                String name = entry1.getKey();
                String value = entry1.getValue();
                if(name.startsWith("etl_")
                        || name.equals("dataFallbackTime")
                        || name.startsWith("fallback")
                        || name.startsWith("rb_")){
                    return;
                }
                System.out.println("Assert.assertEquals("+shortName+".get(\""+name+"\"),\""+value+"\");");
            });
        });
    }
}
