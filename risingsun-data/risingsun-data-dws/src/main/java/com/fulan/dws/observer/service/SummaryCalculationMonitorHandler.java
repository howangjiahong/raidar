package com.fulan.dws.observer.service;

import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;

public class SummaryCalculationMonitorHandler extends AbstactHandler{

	private static final long serialVersionUID = 1704960082752551975L;
	private IBaseDao baseDao;
	public SummaryCalculationMonitorHandler(){
		baseDao=new BaseHBaseDaoImpl();
	}
	@Override
	protected void handler(Map<String, Object> requestMap,Map<String, Object> returnMap) {
		/**
		 * 汇总表名|汇总表主键|物理表表名|物理表主键|字段名|etl_upt_tm
		 */
		String summaryTableName=(String) requestMap.get("summaryTableName");
		String summaryRowkey=(String) requestMap.get("summaryRowkey");
		String physcialTableName=(String) requestMap.get("physcialTableName");
		String physcialRowkey=(String) requestMap.get("physcialRowkey");
		String calculationColName=(String) requestMap.get("calculationColName");
		String calculationColValue=(String) requestMap.get("calculationColValue");
		String calcutlationResult=(String) requestMap.get("calcutlationResult");
		String type=(String) requestMap.get("type");
		String etl_upd_time=(String) requestMap.get("etl_upd_time");
		String calculationAfterValue=(String) requestMap.get("calculationAfterValue");
		
		String tableName=Constants.TECH_SUMMARY_MONITOR;
		String rowkey=summaryTableName+"|"+summaryRowkey+"|"+physcialTableName+"|"+physcialRowkey+"|"+calculationColName+"|"+type+"|"+etl_upd_time;
		Map<String,String> map=new HashMap<String,String>();
		map.put("summaryTableName", summaryTableName);
		map.put("summaryRowkey", summaryRowkey);
		map.put("physcialTableName", physcialTableName);
		map.put("physcialRowkey", physcialRowkey);
		map.put("calculationColName", calculationColName);
		map.put("calculationColValue", calculationColValue);
		map.put("calcutlationResult", calcutlationResult);
		map.put("type", type);
		map.put("etl_upd_time", etl_upd_time);
		map.put("calculationAfterValue", calculationAfterValue);
		baseDao.putOne(tableName, rowkey, map);
	}

}
