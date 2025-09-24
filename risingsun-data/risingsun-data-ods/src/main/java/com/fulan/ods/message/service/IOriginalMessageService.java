package com.fulan.ods.message.service;

import java.util.List;
import java.util.Map;
import com.fulan.ods.model.OriginalMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * 解析JSON，将JSON解析为OriginalMessage对象
 * @author Administrator
 *
 */
public interface IOriginalMessageService {

	/**
     * 本方法实现如下功能
     * 1、将从KAFKA中提取的JSON 转换为OriginalMessage
     * 2、将转换失败的OriginalMessage 保存到异常表，并且修改offset_detail_info
     * 3、将转换成功的保存到IDNEX_M
     * 4、将保存INDEX_M失败的数据，保存到异常表（这里不修改offset_detail_info的数据，后续再补偿一次）
     * 5、将保存INDEX_M失败的数据，投递到异常补数的TOPIC中
     * 6、提取保存INDEX_M成功的数据返回，用于后续source层的输入
     * @param effectiveOFFset KAFKA的信息
     * @return
     */
    public List<OriginalMessage> batchMessageProcess(String systemCode, List<ConsumerRecord<String, String>> ConsumerRecordList, Map<String,String> effectiveOFFset);
    public void bakjsonMessageProcess(String systemCode, ConsumerRecord<String, String> consumerRecord, Map<String,String> effectiveOFFset);
}
