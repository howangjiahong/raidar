package com.fulan.dwd.rollBackService.Impl;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.relation.FindRelationship;
import com.fulan.dwd.where.Where;
import com.fulan.ods.model.SourceRecord;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;


/**
 * 本类主要实现创建回退DWD层对象的操作，
 * @author lee
 *
 */
public class DwdGenerateFallbackObjectServiceImpl implements Serializable{

	private FindRelationship findRelationship;

	public DwdGenerateFallbackObjectServiceImpl(){
		this.findRelationship = new FindRelationship();
	}

	/**
	 * 根据回退的Source对象生成物理回退对象
	 * @param fallbackSourceRecords 待回退的source数据集合
	 * @return 待回退的物理表数据集合
	 * wz
	 */
	public List<PhysicalRecord> generateFallbackObject(List<SourceRecord> fallbackSourceRecords){
		List<PhysicalRecord> result = new ArrayList<>();
		fallbackSourceRecords.forEach(sourceRecord -> {
			result.addAll(this.generateFallbackObject(sourceRecord));
		});
		return result;
	}
	/**
	 * 根据回退的Source对象生成物理回退对象
	 * @param fallbackSourceRecord 待回退的source数据
	 * @return 待回退的物理表数据集合
	 * wz
	 */
	public List<PhysicalRecord> generateFallbackObject(SourceRecord fallbackSourceRecord){

		//找关系生成的物理回退对象
		List<PhysicalRecord> rollBackList  = findRelationship.findRelations(fallbackSourceRecord);
		//变量初始化
		rollBackList.forEach(physicalRecord -> {
			physicalRecord.initPhysicalRecord(physicalRecord);
			physicalRecord.setFallbackSourceRecord(fallbackSourceRecord);
		});
		//执行where过滤
		rollBackList = Where.excute(rollBackList);
		return rollBackList;
	}
}
