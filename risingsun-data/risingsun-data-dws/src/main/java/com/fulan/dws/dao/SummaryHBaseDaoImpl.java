package com.fulan.dws.dao;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dws.dao.impl.ISummaryDao;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SummaryHBaseDaoImpl extends BaseHBaseDaoImpl implements ISummaryDao{

	protected Logger logger = LoggerFactory.getLogger(SummaryHBaseDaoImpl.class);

	@Override
	public boolean isExsits(SummaryRecord record) {
		return this.isExists(record.getHBaseTableName(), record.getRowkey());
	}

	@Override
	public boolean saveBusinessInfo(SummaryRecord record) {
		this.putOne(record.getHBaseTableName(), "pi", record.getRowkey(), record.getBusinessColumnMap(), 3);
		return true;
	}

	/**
	 * 保存summaryRecord的技术字段和业务字段
	 * @param summaryRecord
	 * @return
	 * wz
	 */
	@Override
	public boolean saveBusinessAndTechnicalInfo(SummaryRecord summaryRecord){
		HashMap<String, String> prepareSaveColumnMap = new HashMap<>();
		prepareSaveColumnMap.putAll(summaryRecord.getBusinessColumnMap());
		prepareSaveColumnMap.putAll(summaryRecord.getTechnicalColumnMap());
		this.putOne(summaryRecord.getHBaseTableName(), "pi", summaryRecord.getRowkey(), prepareSaveColumnMap, 3);
		return true;
	}
	/**
	 * 累计值的回退操作 
	 * @param tableName 汇总表名
	 * @param rowkey 主键
	 * @param colName 汇总字段名
	 * @param value 汇总值
	 * @return
	 */
	public long fallbackAccumulation(String tableName,String rowkey,String colName,BigDecimal value){
		long result = 0L;
	    try{
		    /**
		     * 扩张10000呗
		     */
		    value=value.multiply(new BigDecimal(10000));
		    result=this.singleIncreament(tableName, rowkey, "pi", colName, value.longValue(), 3);
		}catch(Exception e){
		    	throw e;
		}finally {
		    	DataSync2KafkaImpl.topicDistribute(tableName,rowkey);
		    }
		return result;
	}
	@Override
	public long accumulation(SummaryRecord record) {
		long result = 0L;
		try{
			String colName=record.getAccumulativeColName();
			BigDecimal increamentValue=record.getAccumulativeColValue();
			/**
			 * 扩张10000呗
			 */
			increamentValue=increamentValue.multiply(new BigDecimal(10000));
			result=this.singleIncreament(record.getHBaseTableName(), record.getRowkey(), "pi", colName.toLowerCase(), increamentValue.longValue(), 3);

		}catch(Exception e){
			throw e;
		}finally {
			DataSync2KafkaImpl.topicDistribute(record.getHBaseTableName(),record.getRowkey());
		}
		return result;
	}
	
	/**
	 * 累加成功后打标记
	 * "summery_sign"+Constants.SUMMARY_DEMILITER+this.tableName.toLowerCase()+Constants.SUMMARY_DEMILITER+this.getRowkey();
	 * "summery_sign"+Constants.SUMMARY_DEMILITER+this.tableName.toLowerCase()+Constants.SUMMARY_DEMILITER+this.getRowkey()_value;
	 */
	public boolean setSummarySignToPhysical(String summarySign,PersistPhysicalRecord physcialRecordIndb,SummaryRecord summaryRecord){
		Map<String,String> map=new HashMap<String,String>();
		map.put(summarySign, "1");
		map.put(summarySign+Constants.SUMMARY_DEMILITER+Constants.SUMMARY_VALUE_END, summaryRecord.getAccumulativeColValue().toString());
		map.put(summarySign+Constants.SUMMARY_DEMILITER+Constants.SUMMARY_NAME_END, summaryRecord.getAccumulativeColName());
		this.putOne(physcialRecordIndb.getHBaseTableName(), "pi", physcialRecordIndb.getRowkey(), map, 3);
		return true;
	}
	
	
}
