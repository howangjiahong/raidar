package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;

import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.*;

public class Test_RP_DETAIL_60MIN_AND_DAY extends TestBase {

    public static String systemCode="CLMBUSI";

    @Test
    public void a_delete_history_recode(){
        System.setProperty("env", "local");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_CASE_TASK","000076|6802116");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_CASE_TASK_INDEX_1","0c02bd|RDFABCD12345|000076|6802116");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","000010|848775");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","80fce1|8000607212|000010|848775");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","80fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_1","18dc98|G00001234|0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTINFO","18dc98|G00001234");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTINFO_INDEX_1","36621d|230000|230200|230227|18dc98|G00001234");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","18dc98|G00001234");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_1","80fce1|8000607212|18dc98|G00001234");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","80fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","a6b395|31117561|80fce1|8000607212");
        HbaseOperation.deleteRow( "CB_ZJC:CLMBUSI_PRPLCASEGUIDANCEVRIFY","800a6d|be6a19e59ee445008c031accf1b1fc08");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_PRPLCASEGUIDANCEVRIFY","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_EDF_TASK","104599|193548300");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_EDF_TASK","e7ad9c|193548400");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_EDF_TASK","ecbaeb|193548200");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_M","104599|193548300");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_M","e7ad9c|193548400");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_M","104599|193548200");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_3","80fce1|8000607212|104599|193548300");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_2","69e75f|G202010060000000004899|104599|193548300");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_1","0c02bd|RDFABCD12345|104599|193548300");
        HbaseOperation.deleteRow( "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_M","0c02bd|RDFABCD12345");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_2","80fce1|8000607212|0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_1","9232b0|8000607212|RDFABCD12345|0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_INBOX","80fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INBOX_INDEX_M","80fce1|8000607212");

        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_CHECK","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_CHECK_INDEX_M","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_SCHEDULE","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_SCHEDULE_INDEX_M","0c02bd|RDFABCD12345");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_USER_REGIST_CHECK","80fce1|8000607212|RDFABCD12345");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","0fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_USER_RP_WAITING_NUM","f00c2e|2020-09-03|8000607212");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_OCCUR_RP_DAY_NUM","f00c2e|2020-09-03|230227");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_60MIN_RP_DAY_NUM","f00c2e|2020-09-03|230227");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_SAMEDAY_RP_DAY_NUM","f00c2e|2020-09-03|230227");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_SCENE_RP_DAY_NUM","f00c2e|2020-09-03|230227");

        System.out.println("历史数据删除完成");
    }


    /**
     * 案件明细关联表入库,T_EDF_TASK 查勘类型为线下，标记位置空
     * arrive_60Min_sign=""
     * arrive_sameday_sign=1
     * report_on_scene_sign = 1
     *
     */
    @Test
    public void b_ready_recode(){
        a_delete_history_recode();

        System.setProperty("env", "local");
        String system = "CLMBUSI";
        String[] testDateFileName = {"60MIN_DAY_RPDETAIL.json"};

        String system2 = "YDLPBUSI";
        String[] testDateFileName2 = {"60MIN_DAY_RPDETAIL.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<String> jsonList2 = super.preapreTestData(system2, testDateFileName2);

        List<ConsumerRecord<String, String>> yd_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList2.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            yd_consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl yd_messageProcessService = new MessageProcessServiceImpl();
        boolean yd = yd_messageProcessService.mainProcess(system2, yd_consumerRecordList, super.prepareBatchOffsetInfo());

        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());

        System.out.println("断言验证开始。。。。。。");
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "0c02bd|RDFABCD12345";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());


        String task_tablename = "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK";
        String task_key = "0c02bd|RDFABCD12345";
        Map<String,String> edftasktMap = HbaseOperation.getRowMap(task_tablename,task_key);
        MatcherAssert.assertThat(edftasktMap, Matchers.notNullValue());


        //"CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK","0c02bd|RDFABCD12345"
        String casetask_tablename = "CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK";
        String casetask_key = "0c02bd|RDFABCD12345";
        Map<String,String> casetaskMap = HbaseOperation.getRowMap(casetask_tablename,casetask_key);
        MatcherAssert.assertThat(casetaskMap, Matchers.notNullValue());


        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO";
        String dwd_key = "0c02bd|RDFABCD12345";
        Map<String,String> dwdMap = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwdMap, Matchers.notNullValue());


        String dws_tablename = "CB_ZYY_ZHLP:CLAIM_DWS_OCCUR_RP_DAY_NUM";
        String dws_key = "f00c2e|2020-09-03|230227";
        Map<String,String> dwsMap =HbaseOperation.getRowMap (dws_tablename,dws_key);
        MatcherAssert.assertThat(dwsMap, Matchers.notNullValue());



        //条件 --是否注销
        MatcherAssert.assertThat(prplregistMap.get("canceldate"),Matchers.isOneOf(""));
        //--是否现场报案  0为否1为是
        MatcherAssert.assertThat(prplregistMap.get("sceneregistfalg"),Matchers.is("1"));
//        -- 是否免现场1-是，0-否
        MatcherAssert.assertThat(prplregistMap.get("isnoscene"),Matchers.is("0"));
        MatcherAssert.assertThat(prplregistMap.get("reportdate"),Matchers.is("2020-09-03 00:00:00"));
        MatcherAssert.assertThat(prplregistMap.get("reporthour"),Matchers.is("15:42:45"));
        MatcherAssert.assertThat(casetaskMap.get("arrive_time"),Matchers.is("2020-09-03 16:00:00"));



//        CLMBUSI_MAX_T_EDF_TASK_CHECK   taskcatalog=check  isphonestraight=0或""
        List<String> isphonestraightList = Arrays.asList("0","");
        MatcherAssert.assertThat(edftasktMap.get("taskcatalog"),Matchers.is("Check"));
        MatcherAssert.assertThat(edftasktMap.get("isphonestraight"),Matchers.isIn(isphonestraightList));


        //DWD
//        MatcherAssert.assertThat(dwdMap.get("isonlinecase"),Matchers.is("0"));
        MatcherAssert.assertThat(dwdMap.get("sceneregistfalg"),Matchers.is("1"));
        MatcherAssert.assertThat(dwdMap.get("scene_type"),Matchers.is("2"));
        MatcherAssert.assertThat(dwdMap.get("canceldate"),Matchers.is(""));



        //DWD 当天到达标志
        MatcherAssert.assertThat(dwdMap.get("is_arrivesameday_sign"),Matchers.is("1"));
        //DWD 超60min标志
        MatcherAssert.assertThat(dwdMap.get("is_overtime60min_sign"),Matchers.is("0"));

        MatcherAssert.assertThat(dwdMap.get("isSurveyDay"),Matchers.is("1"));
        //DWD 调度线上，查勘线下标志

        MatcherAssert.assertThat(dwdMap.get("report_time"),Matchers.is("2020-09-03 15:42:45"));


        //DWS 60分钟到达现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("arrive_60Min_num"),Matchers.is("1"));
        //DWS 当天到达现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("arrive_sameday_num"),Matchers.is("1"));
        //DWS 当天全部现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("report_on_scene_num"),Matchers.is("1"));


    }

    /**
     *
     * T_EDF_TASK  查勘类型为非线下 arrive_60Min_sign=1
     *   arrive_60Min_sign=1          汇总值为 0
     *   arrive_sameday_sign=1                1
     *   report_on_scene_sign = 1             1
     */
    @Test
    public void c_t_edf_task_CheckOnLine() {
        System.setProperty("env", "local");

        b_ready_recode();

        String system = "CLMBUSI";
        String[] testDateFileName = {"60MIN_DAY_RPDETAIL_T_EDF_TASK_CHECK_OnLine.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> cl_consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 2, 2, "222", originalMessage);
            cl_consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl cl_messageProcessService = new MessageProcessServiceImpl();
        boolean cl = cl_messageProcessService.mainProcess(system, cl_consumerRecordList, super.prepareBatchOffsetInfo());



        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO";
        String dwd_key = "0c02bd|RDFABCD12345";
        Map<String,String> dwdMap = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwdMap, Matchers.notNullValue());

        String dws_tablename = "CB_ZYY_ZHLP:CLAIM_DWS_OCCUR_RP_DAY_NUM";
        String dws_key = "f00c2e|2020-09-03|230227";
        Map<String,String> dwsMap =HbaseOperation.getRowMap (dws_tablename,dws_key);
        MatcherAssert.assertThat(dwsMap, Matchers.notNullValue());


        String task_tablename = "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK";
        String task_key = "0c02bd|RDFABCD12345";
        Map<String,String> edftasktMap = HbaseOperation.getRowMap(task_tablename,task_key);
        MatcherAssert.assertThat(edftasktMap, Matchers.notNullValue());

        List<String> isphonestraightList = Arrays.asList("0","");
        MatcherAssert.assertThat(edftasktMap.get("taskcatalog"),Matchers.is("Check"));
        MatcherAssert.assertThat(edftasktMap.get("isphonestraight"),Matchers.is("1"));
        MatcherAssert.assertThat(edftasktMap.get("scn_original"),Matchers.is("111111"));

        //DWD
        MatcherAssert.assertThat(dwdMap.get("is_arrivesameday_sign"),Matchers.is("1"));
        //DWD
        MatcherAssert.assertThat(dwdMap.get("is_overtime60min_sign"),Matchers.is(""));
        //DWD

        MatcherAssert.assertThat(dwdMap.get("report_time"),Matchers.is("2020-09-03 15:42:45"));

        //DWS 60分钟到达现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("arrive_60Min_num"),Matchers.is("0"));
        //DWS 当天到达现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("arrive_sameday_num"),Matchers.equalTo("1"));
        //DWS 当天全部现场报案案件汇总量
        MatcherAssert.assertThat(dwsMap.get("report_on_scene_num"),Matchers.is("1"));




    }


}



