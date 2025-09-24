package com.fulan.ads.test.wz;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.unitTest.OdsTestBase;
import com.fulan.ods.util.ReadJsonFileUtil;


import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class TestBaseWz extends OdsTestBase {



    /**
     * 准备offset信息
     */
    public Map<String, String> prepareBatchOffsetInfo(){
        Map<String, String> batchOffsetInfo = new HashMap<String, String>();
        batchOffsetInfo.put("k_partitionId","1");
        batchOffsetInfo.put("k_topicId", "SYS0001");
        batchOffsetInfo.put(KafkaEnvConstant.GROUPID,"CX_TEST_GROUPID");
        batchOffsetInfo.put("k_start_offset","111111");
        batchOffsetInfo.put("k_end_offset","111111");
        return batchOffsetInfo;
    }


    /**
     * 准备测试数据
     * @param sys_code
     * @param testDateFileName
     * @return
     */
    public static List<String> preapreTestData(String sys_code, String[] testDateFileName)
    {
        List<String> jsonStringList = new ArrayList<>();
        for(String testDataFileName:testDateFileName)
        {
            if(testDataFileName.equals("")){
                continue;
            }
            String jsonArrayString = ReadJsonFileUtil.ReadJsonFile(
                    "jsondata" + File.separator + "wz"+File.separator+sys_code + File.separator + testDataFileName);
            //System.out.println("源消息：" + message);
            // 构造数据
            JSONArray jsonArray = JSONArray.parseArray(jsonArrayString);
            Iterator<Object> it = jsonArray.iterator();
            while (it.hasNext()) {
                JSONObject jsonObject = (JSONObject) it.next();
                String jsonString = jsonObject.toString();
                jsonStringList.add(jsonString);
            }
        }
        return jsonStringList;
    }

    /**
     * 开始测试
     * @param testJsonList
     */
    public List<ConsumerRecord<String,String>> prepareConsumerRecordList(List<String> testJsonList){
        List<ConsumerRecord<String,String>> consumerRecordList = new ArrayList<>();
        testJsonList.forEach(testJsonString -> {
            ConsumerRecord<String,String> consumerRecord = new ConsumerRecord<String,String>("WZ_TEST",1,1,"111",testJsonString);
            consumerRecordList.add(consumerRecord);
        });
        return consumerRecordList;
    }

//    public static void main(String[] args) {
//        String[] array =  {
//            "冒烟测试_0001_万下单证滞留案件数_数据PRPLREGIST正常入ODS库测试.json"
//        };
//
//        List<String> list1 = preapreTestData("CLMBUSI", array);
//
//        for (String s : list1) {
//            PrintLogUtil.printLog(s);
//        }
//    }

}
