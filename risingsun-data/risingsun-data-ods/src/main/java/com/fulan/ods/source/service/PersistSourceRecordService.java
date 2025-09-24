package com.fulan.ods.source.service;


import com.fulan.ods.model.PersistSourceRecord;
import org.apache.hadoop.hbase.filter.FilterList;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 贴源层记录service
 * 
 * 处理流程如下： 首先从缓存查找，如果缓存不存在，则去hbase查找
 * 从hbase找到后，需要加入到索引表（对于非唯一索引，不需要加入到缓存，直接从数据库查找即可
 * 
 * @author dave
 *
 */
public interface PersistSourceRecordService {

	public PersistSourceRecord getPersistSourceRecordByRowkey(String sourceSystem, String tableName,
															  String[] colNames, String[] colVals);



}
