package com.fulan.dwd.service;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.ods.model.SourceRecord;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.List;
import java.util.Map;

public interface PhysicalProcessService {

    //List<PhysicalRecord>  dwdMainProcess(String sysCode, List<ConsumerRecord<String, String>> consumerRecordList, Map<String,String> effectiveOFFset);

    //List<PhysicalRecord> dwdDataProcess(List<SourceRecord> sourceRecord);

    //List<PhysicalRecord> dwdDataFallBackProcess(List<SourceRecord> sourceRecordList);
    
    /**
     * 基于source对象创建物理对象
     * 1、找关系
     * 特殊处理
     * 2、基于找关系的结果创建物理对象
     * 特殊处理
     * @param sourceRecordList
     * @return
     */
    public List<PhysicalRecord> createPhysicalRecord(List<SourceRecord> sourceRecordList);
    /**
     * 保存物理对象
     * @param physicalRecordResultList
     * @return
     */
    public List<SavePhysicalRecordVO> savePhysicalRecord(List<PhysicalRecord> physicalList);
    public List<SavePhysicalRecordVO> savePhysicalRecord_fallback(List<PhysicalRecord> physicalList);
    public SavePhysicalRecordVO savePhysicalRecord(PhysicalRecord physicalRecord);
    /**
	 * 使用source创建对象，返回where条件满足的&&where条件不满足的
	 * @param sourceRecordList
	 * @return whereIsTrue:where条件满足的数据 whereIsFalse:where条件不满足的数据
	 */
	public Map<String,List<PhysicalRecord>> getFindRelationsAllResult(List<SourceRecord> sourceRecordList);
	/**
	 * 获取where过滤为true的物理数据，并且执行相关的特殊处理
	 * @param allPhysicalMap
	 * @return
	 */
	public List<PhysicalRecord> getPhysicalRecord_WhereIsTrue(Map<String,List<PhysicalRecord>> allPhysicalMap);
	
}
