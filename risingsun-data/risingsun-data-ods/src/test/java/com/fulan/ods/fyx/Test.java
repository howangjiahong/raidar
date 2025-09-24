package com.fulan.ods.fyx;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.ods.common.ReadJsonFile;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/19 18:08
 * @Description: 测试json保存message和source
 * @Version: 1.0
 */
public class Test {
    
    public void  test_main() {
        System.setProperty("env","local");
        String[] testDateFileName ={"SYS0001_COD_DIC_EXCHANGE_WZ.json"};
        List<OriginalMessage> originalMessageList = getOriginalMessage("SYS0001",testDateFileName);
        List<SourceRecord> sourceRecordList = new ArrayList<>();
        List<ConsumerRecord<String,String>> consumerRecordList = new ArrayList<ConsumerRecord<String,String>>();
        originalMessageList.forEach(originalMessage -> {
            SourceRecord sourceRecord = new SourceRecord(originalMessage);
            sourceRecordList.add(sourceRecord);
            String key = originalMessage.getRowkey();
            String json = originalMessage.getOriMessageJson();
            ConsumerRecord<String,String> consumerRecord = new ConsumerRecord<String,String>("cx_TEST",1,1,key,json);
            consumerRecordList.add(consumerRecord);
        });
        IOriginalMessageService originalMessageService = new OriginalMessageServiceImpl();
        originalMessageService.batchMessageProcess("SYS0001",consumerRecordList,new HashMap<>());
        SourceRecordServiceImpl sourceRecodeService = new SourceRecordServiceImpl();
        sourceRecodeService.saveSourceRecodeList(sourceRecordList);
    }


    private List<OriginalMessage> getOriginalMessage(String sys_code,String[] testDateFileName)
    {
        List<OriginalMessage> messageList = new ArrayList<>();
        for(String testDataFileName:testDateFileName)
        {
            if(testDataFileName.equals("")){
                continue;
            }
            String message = ReadJsonFile.ReadJsonFile(
                    "jsondata" + File.separator + sys_code + File.separator + testDataFileName);
            //System.out.println("源消息：" + message);
            // 构造数据
            JSONArray jsonArr = JSONArray.parseArray(message);
            Iterator<Object> it = jsonArr.iterator();
            while (it.hasNext()) {
                JSONObject obj = (JSONObject) it.next();
                String json = obj.toString();
                OriginalMessage originalMessage = new OriginalMessage(sys_code,json);
                messageList.add(originalMessage);
            }
        }
        return messageList;
    }
}
