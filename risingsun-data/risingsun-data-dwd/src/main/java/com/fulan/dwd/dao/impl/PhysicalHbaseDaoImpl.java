package com.fulan.dwd.dao.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.fulan.ods.model.SourceRecord;
import org.apache.hadoop.hbase.CompareOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.HashMap;
import java.util.Map;

/**
 * @CLASSNAME DwdHbaseDaoImpl
 * @DESCRIPTION 物理层数据落库操作
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/3 14:45
 * @VSERSION 1.0
 **/
public class PhysicalHbaseDaoImpl extends BaseHBaseDaoImpl implements IPhysicalDao {

    protected Logger logger = LoggerFactory.getLogger(PhysicalHbaseDaoImpl.class);

    @Override
    public boolean checkAndInsert(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
                                  String compareColumnName, Long ttl) {
        try {
            return super.checkAndInsert(tableName, familyName, rowKey, valueMap, compareColumnName, ttl);
        } catch (Exception e) {
            logger.error(e.getMessage(),e);
        } finally {
            DataSync2KafkaImpl.topicDistribute(tableName,rowKey);
        }
        return false;
    }

    @Override
    public boolean checkAndUpdate(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
                                  String compareColumnName, String compareColumnValue, CompareOperator compareOperator, Long ttl) {
        try {
            return super.checkAndUpdate(tableName, familyName, rowKey, valueMap, compareColumnName, compareColumnValue, compareOperator, ttl);
        } catch (Exception e) {
            logger.error(e.getMessage(),e);
        } finally {
            DataSync2KafkaImpl.topicDistribute(tableName,rowKey);
        }
        return false;
    }

    @Override
    public boolean checkAndDeleteOne(String tableName, String family, String rowkey,String name, String value, CompareOperator equal) {
        try{
         return  super.checkAndDeleteOne(tableName,family,rowkey,name,value,equal);
        }catch(Exception e){
            logger.error(e.getMessage(),e);
        }finally {
            DataSync2KafkaImpl.topicDistribute(tableName,rowkey);
        }
        return false;
    }

    @Override
    public boolean checkAndUpdate(String tableName, String rowKey, String gatherColumn, long checkValue, long longValue) {
        try{
            return  super.checkAndUpdate( tableName, rowKey, gatherColumn, checkValue, longValue);
        }catch(Exception e){
            logger.error(e.getMessage(),e);
        }finally {
            DataSync2KafkaImpl.topicDistribute(tableName,rowKey);
        }
        return false;
    }

	public boolean updateSummarySign(String summarySign,PhysicalRecord physcialRecord) {
		Map<String,String> map=new HashMap<String,String>();
		map.put(summarySign, "1");
		this.putOne(physcialRecord.getHBaseTableName(), "pi", physcialRecord.getRowkey(), map, 3);
		return true;
	}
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
    		
    		boolean flag=checkAndDeleteOne(physicalRecord.getHBaseTableName(),
											Constants.HBASE_TABLES_FAMILY,
											physicalRecord.getRowkey(),
											persistPhysicalRecord.getCheckScnName(),
											persistPhysicalRecord.getCheckScnVlaue(),
											CompareOperator.GREATER_OR_EQUAL);
    		if(flag==false){
    			PersistPhysicalRecord indbRecord=physicalRecord.getPersistPhyRecordInHbase();
    			if(indbRecord==null){
    				return true;
    			}
    			String indbTargetScn=indbRecord.getColumnValue(physicalRecord.getTargetScnName());
    			if(StringUtil.isEmpty(indbTargetScn)){
    				deleteRow(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey());
    			}
    			else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())>=0){
					/**
					 * 请求数据过期
					 */
					physicalRecord.setExpire(true);
					return true;
				}
				else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())<0){
					/**
					 * 请求的数据未能正常入库
					 */
					String[] arr=this.getErrArr(physicalRecord);
					PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "deletePhysical_whole", "PHYSICAL-ERROR-1012", arr, null, "");
    				return false;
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
	/**
	 * 整行修改物理表的数据
	 * @param physicalRecord
	 * @return
	 */
	public boolean updatePhysical_whole(PhysicalRecord physicalRecord){
		try
		{
			PersistPhysicalRecord persistPhysicalRecord=physicalRecord.getPersistPhysicalRecord();
    		Map<String,String> map=new HashMap<String,String>();
    		map.putAll(persistPhysicalRecord.getColumnMap());
    		map.putAll(persistPhysicalRecord.getScnLockMap());
    		map.putAll(persistPhysicalRecord.getSkColValsMap());
    		map.putAll(persistPhysicalRecord.getTechColValsMap());
    		map.put("operationType", "U");
			boolean flag = checkAndUpdate(physicalRecord.getHBaseTableName(),
											Constants.HBASE_TABLES_FAMILY,
											physicalRecord.getRowkey(),
											map,
											persistPhysicalRecord.getCheckScnName(),
											persistPhysicalRecord.getCheckScnVlaue(),
											CompareOperator.GREATER_OR_EQUAL,
											null);
    		if(flag==false){
    			PersistPhysicalRecord indbRecord=physicalRecord.getPersistPhyRecordInHbase();
    			if(indbRecord==null){
    				flag=checkAndInsert(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map, persistPhysicalRecord.getCheckScnName());
    				if(flag==false){
    					/**
    					 * 入库失败
    					 */
    					String[] arr=this.getErrArr(physicalRecord);
        				PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "updatePhysical_whole", "PHYSICAL-ERROR-1007", arr, null, "");
        				return false;
    				}
    			}
    			else{
    				String indbTargetScn=indbRecord.getColumnValue(persistPhysicalRecord.getCheckScnName());
    				if(StringUtil.isEmpty(indbTargetScn)){
    					putOne(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map);
    				}
    				else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())>=0){
    					/**
    					 * 请求数据过期
    					 */
    					physicalRecord.setExpire(true);
    					return true;
    				}
    				else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())<0){
    					/**
    					 * 请求的数据未能正常入库
    					 */
    					String[] arr=this.getErrArr(physicalRecord);
    					PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "updatePhysical_whole", "PHYSICAL-ERROR-1009", arr, null, "");
        				return false;
    				}
    			}
    		}
    		return flag;
		}
		catch(Exception ex){
			String[] arr=this.getErrArr(physicalRecord);
			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "insertPhysical_whole", "PHYSICAL-ERROR-1008", arr, ex, "");
			return false;
		}
	}
	 /**
     * 整行保存数据
     * 根据targetScn进行版本比较
     * @param physicalRecord
     * @return
     */
    public boolean insertPhysical_whole(PhysicalRecord physicalRecord){
    	try
    	{
    		PersistPhysicalRecord persistPhysicalRecord=physicalRecord.getPersistPhysicalRecord();
    		Map<String,String> map=new HashMap<String,String>();
    		map.putAll(persistPhysicalRecord.getColumnMap());
    		map.putAll(persistPhysicalRecord.getScnLockMap());
    		map.putAll(persistPhysicalRecord.getSkColValsMap());
    		map.putAll(persistPhysicalRecord.getTechColValsMap());
    		map.put("operationType", "I");
    		boolean flag=checkAndInsert(physicalRecord.getHBaseTableName(),
										Constants.HBASE_TABLES_FAMILY,
										physicalRecord.getRowkey(),
										map,
										persistPhysicalRecord.getCheckScnName(),
										null);
    		if(flag==false){
    			PersistPhysicalRecord indbRecord=physicalRecord.getPersistPhyRecordInHbase();
    			if(indbRecord==null){
    				String[] arr=this.getErrArr(physicalRecord);
    				PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "insertPhysical_whole", "PHYSICAL-ERROR-1005", arr, null, "");
    				return false;
    			}
    			String indbTargetScn=indbRecord.getColumnValue(physicalRecord.getTargetScnName());
    			if(StringUtil.isEmpty(indbTargetScn)){
    				putOne(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map);
    			}
    			else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())>=0){
    				/**
					 * 请求数据过期
					 */
					physicalRecord.setExpire(true);
					return true;
    			}
    			else if(indbTargetScn.compareTo(persistPhysicalRecord.getCheckScnVlaue())<0){
					/**
					 * 请求的数据未能正常入库
					 */
					String[] arr=this.getErrArr(physicalRecord);
					PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "insertPhysical_whole", "PHYSICAL-ERROR-1010", arr, null, "");
    				return false;
				}
    		}
    		return true;
    	}
    	catch(Exception ex){
			String[] arr=this.getErrArr(physicalRecord);
			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "insertPhysical_whole", "PHYSICAL-ERROR-1006", arr, ex, "");
			return false;
    	}
    }
    /**
     * 获取错误的信息
     * @param physicalRecord
     * @return
     */
    protected String[] getErrArr(PhysicalRecord physicalRecord){
    	SourceRecord requestSourceRecord=physicalRecord.getRequestSourceRecord();
    	String[] arr={
				physicalRecord.getSystemCode(),
                physicalRecord.getTableName(),
                physicalRecord.getRowkey(),
                requestSourceRecord.getSourceSystem(),
                requestSourceRecord.getTableName(),
                requestSourceRecord.getRowkey(),
                physicalRecord.getTargetScnName(),
                physicalRecord.getTargetScnValue(),
			};
    	return arr;
    }
}
