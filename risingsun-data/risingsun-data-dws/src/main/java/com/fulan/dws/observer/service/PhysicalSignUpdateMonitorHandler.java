package com.fulan.dws.observer.service;

import java.util.HashMap;
import java.util.Map;

import scala.Tuple2;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
/**
 * 物理表汇总标记跟新成功后进行埋点操作
 * @author Administrator
 *
 */
public class PhysicalSignUpdateMonitorHandler  extends AbstactHandler{

	private static final long serialVersionUID = 5932450673820735215L;
	
	private IBaseDao baseDao;
	public PhysicalSignUpdateMonitorHandler(){
		baseDao=new BaseHBaseDaoImpl();
	}
	@Override
	protected void handler(Map<String, Object> requestMap,
			Map<String, Object> returnMap) {
		/**
		 * 物理表名|汇总表名|物理表主键|汇总表主键|物理表etl_update_time|回退状态
		 */
		PersistPhysicalRecord indbPhysical=(PersistPhysicalRecord) requestMap.get("indbPhysical");
		String signColName=(String) requestMap.get("signColName");
		/**
		 * 类型 0表示回退，1表示累加
		 */
		String type=(String) requestMap.get("type");
		/**
		 * 操作状态
		 */
		String status=(String) requestMap.get("status");
		
		Tuple2<String,String> summaryInfo=SummaryRecord.getSummaryRecordTableNameFromSignColName(signColName);
		String summaryTableName=summaryInfo._1;
		String summaryRowkey=summaryInfo._2;
		if(StringUtil.isEmpty(summaryTableName)||StringUtil.isEmpty(summaryRowkey)){
			return;
		}
		String phycailName=indbPhysical.getTableName();
		String physcailRowKey=indbPhysical.getRowkey();
		String targetScn=indbPhysical.getTargetScnString();
		String etl_upd_tm=indbPhysical.getColumnValue(Constants.ETL_UPD_TM);
		String caluclationColName=indbPhysical.getColumnValue(signColName+Constants.SUMMARY_DEMILITER + Constants.SUMMARY_NAME_END);
		String calculationValue=indbPhysical.getColumnValue(signColName+Constants.SUMMARY_DEMILITER + Constants.SUMMARY_VALUE_END);
		
		String tableName=Constants.TECH_PHYSICAL_SUMMARY_MONITOR;
		String rowkey=phycailName+"|"+physcailRowKey+"|"+summaryTableName+"|"+summaryRowkey+"|"+etl_upd_tm+"|"+type;
		
		Map<String,String> saveMap=new HashMap<String,String>();
		saveMap.put("summaryTableName", summaryTableName);
		saveMap.put("summaryRowkey", summaryRowkey);
		saveMap.put("phycailName", phycailName);
		saveMap.put("physcailRowKey", physcailRowKey);
		saveMap.put("type", type);
		saveMap.put("status", status);
		saveMap.put("targetScn", targetScn);
		saveMap.put("etl_upd_tm", etl_upd_tm);
		saveMap.put("caluclationColName", caluclationColName);
		saveMap.put("calculationValue", calculationValue);
		
		baseDao.putOne(tableName, rowkey, saveMap);
	}

}
