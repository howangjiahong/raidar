package com.fulan.dwd.dao.impl;

import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.util.PrintLogUtil_V2;
/**
 * 删除调整为逻辑删除
 * @author Administrator
 *
 */
public class PhysicalHBaseDaoImpl_V2 extends PhysicalHbaseDaoImpl implements IPhysicalDao{
	
	
	/**
	 * 删除物理数据
	 * @param physicalRecord
	 * @return
	 */
	public boolean deletePhysical_whole(PhysicalRecord physicalRecord){
		try
		{
			PersistPhysicalRecord persistPhysicalRecord=physicalRecord.getPersistPhysicalRecord();
    		Map<String,String> map=new HashMap<String,String>();
    		map.putAll(persistPhysicalRecord.getColumnMap());
    		map.putAll(persistPhysicalRecord.getScnLockMap());
    		map.putAll(persistPhysicalRecord.getSkColValsMap());
    		map.putAll(persistPhysicalRecord.getTechColValsMap());
    		map.put(Constants.OPERATION_TYPE_COLNAME, "D");
    		
    		boolean flag = checkAndUpdate(physicalRecord.getHBaseTableName(),
					Constants.HBASE_TABLES_FAMILY,
					physicalRecord.getRowkey(),
					map,
					persistPhysicalRecord.getCheckScnName(),
					persistPhysicalRecord.getCheckScnVlaue(),
					CompareOperator.GREATER_OR_EQUAL,
					null);
    		
    		PrintLogUtil_V2.println_monitor("DWD","Delete Physical 1",physicalRecord.getTableInfo_brief()+" :operType="+map.get("operationType")+" :result="+flag);
    		if(flag==false){
    			PersistPhysicalRecord indbRecord=physicalRecord.getPersistPhyRecordInHbase();
    			if(indbRecord==null){
    				flag=checkAndInsert(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map, persistPhysicalRecord.getCheckScnName());
    				PrintLogUtil_V2.println_monitor("DWD","Delete Physical 2",physicalRecord.getTableInfo_brief()+" :operType="+map.get("operationType")+" :result="+flag);

    				if(flag==false){
    					/**
    					 * 入库失败
    					 */
    					String[] arr=this.getErrArr(physicalRecord);
        				PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "deletePhysical_whole", "PHYSICAL-ERROR-1028", arr, null, "");
        				PrintLogUtil_V2.println_monitor("DWD","Delete Physical 3",physicalRecord.getTableInfo_brief()+" :operType="+map.get("operationType")+" :result="+flag);
        				return false;
    				}
    			}
    			else{
    				String indbTargetScn=indbRecord.getColumnValue(persistPhysicalRecord.getCheckScnName());
    				if(StringUtil.isEmpty(indbTargetScn)){
    					PrintLogUtil_V2.println_monitor("DWD","Delete Physical 4",physicalRecord.getTableInfo_brief()+" :indbScn:"+indbTargetScn+" :operType="+map.get("operationType")+" :result="+flag);
    					putOne(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map);
    				}
    				else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())>=0){
    					/**
    					 * 请求数据过期
    					 */
    					physicalRecord.setExpire(true);
    					PrintLogUtil_V2.println_monitor("DWD","Delete Physical 5",physicalRecord.getTableInfo_brief()+" :indbScn:"+indbTargetScn+" :operType="+map.get("operationType")+" :result="+flag);
    					return true;
    				}
    				else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())<0){
    					/**
    					 * 请求的数据未能正常入库
    					 */
    					String[] arr=this.getErrArr(physicalRecord);
    					PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "updatePhysical_whole", "PHYSICAL-ERROR-1029", arr, null, "");
    					PrintLogUtil_V2.println_monitor("DWD","Delete Physical 6",physicalRecord.getTableInfo_brief()+" :indbScn:"+indbTargetScn+" :operType="+map.get("operationType")+" :result="+flag);
        				return false;
    				}
    			}
    		}
    		return flag;
		}
		catch(Exception ex){
			String[] arr=this.getErrArr(physicalRecord);
			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "deletePhysical_whole", "PHYSICAL-ERROR-1011", arr, ex, "");
			return false;
		}
		
	}
}
