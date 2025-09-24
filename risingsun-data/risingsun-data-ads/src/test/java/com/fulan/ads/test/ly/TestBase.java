package com.fulan.ads.test.ly;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.util.ReadJsonFileUtil;



import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.File;
import java.util.*;

public class TestBase {
	MessageProcessServiceImpl messageProcessServiceImpl=new MessageProcessServiceImpl();
    static{
        System.setProperty("env","local");
    }

    /**
     * 准备offset信息
     */
    public Map<String, String> prepareBatchOffsetInfo(){
        Map<String, String> batchOffsetInfo = new HashMap<String, String>();
        batchOffsetInfo.put("k_partitionId", "1");
        batchOffsetInfo.put("k_topicId", "PL_XS_SYS0001");
        batchOffsetInfo.put(KafkaEnvConstant.GROUPID, "CX_TEST_GROUPID");
        batchOffsetInfo.put("k_start_offset", "111111");
        batchOffsetInfo.put("k_end_offset", "111111");
        return batchOffsetInfo;
    }


    /**
     * 准备测试数据
     * @param sys_code
     * @param testDateFileName
     * @return
     */
    public List<String> preapreTestData(String sys_code, String[] testDateFileName)
    {
        List<String> jsonStringList = new ArrayList<>();
        for(String testDataFileName:testDateFileName)
        {
            if(testDataFileName.equals("")){
                continue;
            }
            String jsonArrayString = ReadJsonFileUtil.ReadJsonFile(
                    "jsondata" + File.separator + "ly"+File.separator+sys_code + File.separator + testDataFileName);
            System.out.println("源消息：" + jsonArrayString);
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
     * @param sys_code
     * @param testJsonList
     */
    public void startTest(String sys_code,List<String> testJsonList){
        List<ConsumerRecord<String,String>> consumerRecordList = new ArrayList<>();
        testJsonList.forEach(testJsonString -> {
            ConsumerRecord<String,String> consumerRecord = new ConsumerRecord<String,String>("CX_TEST_GROUPID",1,1,"111",testJsonString);
            consumerRecordList.add(consumerRecord);
        });
        //iDataStepProcessService.dataStepProcess(sys_code,consumerRecordList,prepareBatchOffsetInfo());
        messageProcessServiceImpl.mainProcess(sys_code,consumerRecordList,prepareBatchOffsetInfo());
    }


}
