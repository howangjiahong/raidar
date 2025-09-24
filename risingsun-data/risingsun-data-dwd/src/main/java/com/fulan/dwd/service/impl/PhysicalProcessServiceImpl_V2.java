package com.fulan.dwd.service.impl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.ods.model.SourceRecord;

/**
 * 此版本在PhysicalProcessServiceImpl增加了在创建物理对象成功后提前where条件执行失败的对象的功能
 * @author Administrator
 *
 */
public class PhysicalProcessServiceImpl_V2 extends PhysicalProcessServiceImpl{
	/**
	 * 使用source创建对象，返回where条件满足的&&where条件不满足的
	 * @param sourceRecordList
	 * @return whereIsTrue:where条件满足的数据 whereIsFalse:where条件不满足的数据
	 */
	public Map<String,List<PhysicalRecord>> getFindRelationsAllResult(List<SourceRecord> sourceRecordList){
		Map<String,List<PhysicalRecord>> resultMap=new HashMap<String,List<PhysicalRecord>>();
		if(sourceRecordList==null||sourceRecordList.isEmpty()){
			return resultMap;
		}
		for(SourceRecord sourceRecord:sourceRecordList){
    		//PrintLogUtil.println("*-DWD-*"+sourceRecord.getTableInfo()+"-ODS-create physical-");
    		if(sourceRecord.isExpire()||sourceRecord.isStop()){
    			continue;
    		}
    		Map<String,List<PhysicalRecord>> map=findRelationship.getFindRelationsAllResult(sourceRecord);
    		
    		if(map==null||map.isEmpty()){
    			continue;
    		}
    		this.getPhysicalRecord_WhereIsTrue(map);
    		this.getPhysicalRecord_WhereIsFalse(map);
    		resultMap.putAll(map);
		}
		return resultMap;
	}
	/**
	 * 对where is false的数据进行进行字段计算
	 * @param allPhysicalMap
	 * @return
	 */
	public List<PhysicalRecord> getPhysicalRecord_WhereIsFalse(Map<String,List<PhysicalRecord>> allPhysicalMap){
		List<PhysicalRecord> physicalRecordResultList = new ArrayList<PhysicalRecord>();
		if(allPhysicalMap==null||allPhysicalMap.isEmpty()){
			return physicalRecordResultList;
		}
		List<PhysicalRecord> whereIsFalse=allPhysicalMap.get("whereIsFalse");
		if(whereIsFalse==null||whereIsFalse.isEmpty()){
			return physicalRecordResultList;
		}
		physicalRecordResultList.addAll(whereIsFalse);
		/**
    	 * 执行物理对象赋值的操作
    	 */
    	physicalRecordResultList.stream().forEach(physicalRecord->{
    		preparePersistPhysicalRecordService.preparePersistPhysicalRecord(physicalRecord);
    	});
    	allPhysicalMap.put("whereIsFalse", physicalRecordResultList);
    	return physicalRecordResultList;
	}
	/**
	 * 获取where过滤为true的物理数据，并且执行相关的特殊处理
	 * @param allPhysicalMap
	 * @return
	 */
	public List<PhysicalRecord> getPhysicalRecord_WhereIsTrue(Map<String,List<PhysicalRecord>> allPhysicalMap){
		List<PhysicalRecord> physicalRecordResultList = new ArrayList<PhysicalRecord>();
		if(allPhysicalMap==null||allPhysicalMap.isEmpty()){
			return physicalRecordResultList;
		}
		List<PhysicalRecord> whereIsTrue=allPhysicalMap.get("whereIsTrue");
		if(whereIsTrue==null||whereIsTrue.isEmpty()){
			return physicalRecordResultList;
		}
		physicalRecordResultList.addAll(whereIsTrue);
		/**
    	 * 执行找关系后的特殊处理
    	 * 预留未实现
    	 */
    	this.executeFindRelationAfter(null, null);
    	/**
    	 * 执行物理对象赋值的操作
    	 */
    	physicalRecordResultList.stream().forEach(physicalRecord->{
    		preparePersistPhysicalRecordService.preparePersistPhysicalRecord(physicalRecord);
    	});
    	/**
    	 * 执行物理对象赋值后的特殊处理
    	 * 预留未实现
    	 */
        Map<String,Object> context = new HashMap<>();
        context.put("physicalRecordResultList",physicalRecordResultList);
    	this.executePreparePersistAfter(context, null);
    	allPhysicalMap.put("whereIsTrue", physicalRecordResultList);
    	return physicalRecordResultList;
	}
}
