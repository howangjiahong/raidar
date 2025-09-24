package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.RealHbaseOperation;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.*;

public class WholeProcessSmokeTest extends TestBase {

    public static String systemCode="CLMBUSI";


    @Test
    public void user_info() {
        System.setProperty("env", "local");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MC_CASE_TASK_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLREGIST_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_M","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MC_CASE_TASK","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MC_CASE_TASK_INDEX_1","d41d8c|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_EDF_TASK","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_3","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_EDF_TASK_INDEX_1","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MC_SURVEY_USER_SIGN_LOG","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_1","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_INDEX_1","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_MAX_T_EDF_TASK","200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_2","200046|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_T_EDF_TASK_INDEX_1","be51b5|kcy002|kcy002|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","d756c6|34011851|200046|kcy002");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","d200046|kcy002");


        String system = "CLMBUSI";
        String[] testDateFileName = {"查勘员基本信息.json"};

        String system2 = "YDLPBUSI";
        String[] testDateFileName2 = {"查勘员基本信息.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<String> jsonList2 = super.preapreTestData(system2, testDateFileName2);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());

    }

    @Test
    public void case_info() {
        System.setProperty("env", "local");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTINFO_INDEX_M","16b850|acc555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_M","d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_M","bab99e|USER555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLREGIST_INDEX_M","688b29|reg555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_M","688b29|reg555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_M","16b850|acc555");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTINFO","16b850|acc555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTINFO_INDEX_1","0e8466|SD|QD|ZDDD|16b850|acc555");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_PUB_POLICY_REGION_CFG","d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_2","d756c6|34011851|d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1","0e8466|SD|QD|ZDDD|d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_MC_SURVEY_USER_GPS_INDEX_1","bab99e|USER555|bab99e|USER555" );
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","bab99e|USER555");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","688b29|reg555" );
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","688b29|reg555" );
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_1","16b850|acc555|688b29|reg555" );
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","16b850|acc555");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_1","bab99e|USER555|16b850|acc555");

        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","688b29|reg555");

        String system2 = "YDLPBUSI";
        String[] testDateFileName2 = {"案件清单.json"};

        String system = "CLMBUSI";
        String[] testDateFileName = {"案件清单.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<String> jsonList2 = super.preapreTestData(system2, testDateFileName2);
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();


        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());



    }



    @Test
    public void case_single() {
        System.setProperty("env", "local");
        String system = "YDLPBUSI";
        String[] testDateFileName = {"现场超时查勘_待现场查勘_剔除免现场查勘案件和自主赔案件.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());



    }
}
