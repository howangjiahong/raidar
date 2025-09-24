package com.fulan.dwd.service.impl;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;

import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.ods.model.SourceRecord;

/**
 * 物理层(dwd|明细数据层)回退操作的相关逻辑
 * @author Administrator
 *
 */
public class PhysicalFallbackServiceImpl extends AbstractPhysicalFallbackService{

	private static final long serialVersionUID = 6420782616959983215L;
	protected PhysicalProcessService physicalProcessService;
	public PhysicalFallbackServiceImpl(){
		physicalProcessService=new PhysicalProcessServiceImpl();
	}
	@Override
	public Set<String> getKeyFields(String sysCode, String tableName) {
		Set<String> resultSet = new HashSet<String>();
		
		/**
		 * 判断系统号和表名是否为空
		 */
		if (StringUtils.isBlank(sysCode) || StringUtils.isBlank(tableName)) {
            return resultSet;
        }
		/**
		 * 提取物理表配置
		 */
		List<TargetTableInfo> targetTableInfoList = ConfigCache.getTargetRelations(sysCode, tableName);
		if (targetTableInfoList == null || targetTableInfoList.isEmpty()) {
			return resultSet;
        }
		/**
		 * 提取主键组成字段
		 */
        for (List<String> physicalKey:getPhysicalKey(sysCode, tableName).values()) {
            resultSet.addAll(physicalKey);
        }
        /**
         * 提取关联字段
         * filter
         * where
         * 关联字段
         */
        for (List<String> filterKey:getPhysicalFilter(sysCode, tableName).values()) {
            resultSet.addAll(filterKey);
        }

		return resultSet;
	}

	/**
	 * 此方法对汇总层的回退导致异常，弃用
	 */
	@Deprecated
	public List<PhysicalRecord> physicalFallbackPorcess(List<SourceRecord> sourceRecordList) {
		/**
    	 * 创建物理对象
    	 */
    	List<PhysicalRecord> physicalList=physicalProcessService.createPhysicalRecord(sourceRecordList);
    	
    	/**
    	 * 执行物理表的保存操作
    	 */
    	physicalProcessService.savePhysicalRecord(physicalList);
    	return physicalList;
	}

	
}
