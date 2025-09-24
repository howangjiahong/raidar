package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class Test_overtime_watingdetail extends TestBase {

    public static String systemCode="CLMBUSI";


//    @Test
//    public void delete(){
//        System.setProperty("env", "local");
//        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_CASE_TASK","000076|6802116");
//        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_CASE_TASK_INDEX_1","0c02bd|RDFABCD12345|000076|6802116");
//        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","000010|848775");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","80fce1|8000607212|000010|848775");
//        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","80fce1|8000607212");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_1","18dc98|G00001234|0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTINFO","18dc98|G00001234");
//        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTINFO_INDEX_1","36621d|230000|230200|230227|18dc98|G00001234");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","18dc98|G00001234");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_1","80fce1|8000607212|18dc98|G00001234");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","80fce1|8000607212");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","a6b395|31117561|80fce1|8000607212");
//        HbaseOperation.deleteRow( "CB_ZJC:CLMBUSI_PRPLCASEGUIDANCEVRIFY","800a6d|be6a19e59ee445008c031accf1b1fc08");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_PRPLCASEGUIDANCEVRIFY","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_EDF_TASK","104599|193548300");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_3","80fce1|8000607212|104599|193548300");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_2","69e75f|G202010060000000004899|104599|193548300");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_1","0c02bd|RDFABCD12345|104599|193548300");
//        HbaseOperation.deleteRow( "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_2","80fce1|8000607212|0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_1","9232b0|8000607212|RDFABCD12345|0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_INBOX","80fce1|8000607212");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL","0c02bd|RDFABCD12345");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_USER_REGIST_CHECK","80fce1|8000607212|RDFABCD12345");
//        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","80fce1|8000607212");
//        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:TMP_CLAIM_DWD_MAX_SURVEY_USER_SIGN","80fce1|8000607212");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_USER_RP_WAITING_NUM","f00c2e|2020-09-03|8000607212");
//    }

    @Test
    public void user_info() {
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
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_3","80fce1|8000607212|104599|193548300");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_2","69e75f|G202010060000000004899|104599|193548300");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_1","0c02bd|RDFABCD12345|104599|193548300");
        HbaseOperation.deleteRow( "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_2","80fce1|8000607212|0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_1","9232b0|8000607212|RDFABCD12345|0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_INBOX","80fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL","0c02bd|RDFABCD12345");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_USER_REGIST_CHECK","80fce1|8000607212|RDFABCD12345");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","0fce1|8000607212");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_USER_RP_WAITING_NUM","f00c2e|2020-09-03|8000607212");



        String system = "CLMBUSI";
        String[] testDateFileName = {"现场超时查勘_待现场查勘_剔除免现场查勘案件和自主赔案件.json"};

        String system2 = "YDLPBUSI";
        String[] testDateFileName2 = {"现场超时查勘_待现场查勘_剔除免现场查勘案件和自主赔案件.json"};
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


        /**
         * source 字段验证
         */
//        get "CB_ZJC:CLMBUSI_PRPLREGIST","0c02bd|RDFABCD12345"
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "0c02bd|RDFABCD12345";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //get "CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","0c02bd|RDFABCD12345"
        String dwdTableName="CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO";
        String rowkey = "0c02bd|RDFABCD12345";
        Map<String,String> dwdMap = HbaseOperation.getRowMap(dwdTableName,rowkey);
        MatcherAssert.assertThat(dwdMap, Matchers.notNullValue());
        //"CB_ZJC:CLMBUSI_MAX_T_EDF_TASK","0c02bd|RDFABCD12345"
        String task_tablename = "CB_ZJC:CLMBUSI_MAX_T_EDF_TASK";
        String task_key = "0c02bd|RDFABCD12345";
        Map<String,String> edftasktMap = HbaseOperation.getRowMap(task_tablename,task_key);
        MatcherAssert.assertThat(edftasktMap, Matchers.notNullValue());
        //"CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","18dc98|G00001234"
        String prplaccidentcheck_tablename = "CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK";
        String prplaccidentcheck_key = "18dc98|G00001234";
        Map<String,String> prplaccidentchecktMap = HbaseOperation.getRowMap(prplaccidentcheck_tablename,prplaccidentcheck_key);
        MatcherAssert.assertThat(prplaccidentchecktMap, Matchers.notNullValue());
        //"CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK","0c02bd|RDFABCD12345"
        String casetask_tablename = "CB_ZJC:YDLPBUSI_MAX_MC_CASE_TASK";
        String casetask_key = "0c02bd|RDFABCD12345";
        Map<String,String> casetaskMap = HbaseOperation.getRowMap(casetask_tablename,casetask_key);
        MatcherAssert.assertThat(casetaskMap, Matchers.notNullValue());





//        CLAIM_DWS_USER_RP_WAITING_NUM
        String watingTableName="CB_ZYY_ZHLP:CLAIM_DWS_USER_RP_WAITING_NUM";
        String watingrowkey = "f00c2e|2020-09-03|8000607212";
        Map<String,String> watingMap = HbaseOperation.getRowMap(watingTableName,watingrowkey);
        MatcherAssert.assertThat(watingMap, Matchers.notNullValue());


        /**
         * 现场超时查勘标记字段验证
         */

        List<String> reporttypeList = Arrays.asList("01","03","03","07","09","16","19","23");

        //prplregist 字段
        MatcherAssert.assertThat(prplregistMap.get("isonlinecase"),Matchers.not("1"));
        MatcherAssert.assertThat(prplregistMap.get("sceneregistfalg"),Matchers.is("1"));
        MatcherAssert.assertThat(prplregistMap.get("canceldate"),Matchers.is(""));
        MatcherAssert.assertThat(prplregistMap.get("isnoscene"),Matchers.is("0"));
        MatcherAssert.assertThat(prplregistMap.get("reporttype"),Matchers.isIn(reporttypeList));

        //PRPLACCIDENTCHECK checkdate字段为空
        MatcherAssert.assertThat(prplaccidentchecktMap.get("checkdate"),Matchers.is(""));


        //MAX_T_EDF_TASK 报案号不为空
        MatcherAssert.assertThat(edftasktMap.get("registno"),Matchers.notNullValue());
        MatcherAssert.assertThat(edftasktMap.get("isphonestraight"),Matchers.is("0"));
        //MAX_MC_CASE_TASK 到达时间为空
        MatcherAssert.assertThat(casetaskMap.get("arrive_time"),Matchers.is(""));
        MatcherAssert.assertThat(casetaskMap.get("scene_type"),Matchers.is("1"));

        //现场超时标记字段为0
        MatcherAssert.assertThat(dwdMap.get("is_release_otcase"),Matchers.is("1"));

//


    }

}
