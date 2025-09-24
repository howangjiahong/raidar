package com.fulan.dws.dao.impl;

import java.math.BigDecimal;

import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.hbase.dao.IBaseDao;

public interface ISummaryDao extends IBaseDao{
	/**
	 * 保存业务字段和技术字段
	 */
	public boolean saveBusinessAndTechnicalInfo(SummaryRecord record);

	/**
	 * 判断数据是否在库
	 * @param record
	 * @return
	 */
	public boolean isExsits(SummaryRecord record);
	/**
	 * 保存业务字段
	 * @param record
	 * @return
	 */
	public boolean saveBusinessInfo(SummaryRecord record);
	/**
	 * 对汇总值进行原子累加操作
	 * @param record
	 * @return
	 */
	public long accumulation(SummaryRecord record);
	public boolean setSummarySignToPhysical(String summarySign,PersistPhysicalRecord physicalRecordIndb,SummaryRecord summaryRecord);
	/**
	 * 累计值的回退操作 
	 * @param tableName 汇总表名
	 * @param rowkey 主键
	 * @param colName 汇总字段名
	 * @param value 汇总值
	 * @return
	 */
	public long fallbackAccumulation(String tableName,String rowkey,String colName,BigDecimal value);
}
