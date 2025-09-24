package com.fulan.ods.rollback.service.impl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hbase.CompareOperator;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.SourceRecord;

public class SourceFallbackServiceImpl extends AbstractSourceFallbackService{

	private static final long serialVersionUID = 3272144108486861491L;
	public SourceFallbackServiceImpl(){
	}

	@Override
	public Set<String> getKeyFields(String sysCode, String tableName) {
		Set<String> keyFields=new HashSet<>();
		/**
		 * 读取SOURCE_CONFIG中的rowkey和index_rowkey
		 */
		keyFields.addAll(getSourceConfigKeyField(sysCode,tableName));
		/**
		 * 读取外部配置文件定义的主键
		 */
		keyFields.addAll(getSystemConfigKeyField(sysCode,tableName));
		return keyFields;
	}
	
	@Override
	public List<SourceRecord> createFallbackObject(SourceRecord sourceRecord,Set<String> keyfileds) {
		List<SourceRecord> rollBackList = new ArrayList<>();
		try {
			/**
             * 获取before的回退对象
			 * 20200918 暂时去掉before回退 原因:com/fulan/ods/rollback/service/impl/AbstractSourceFallbackService.java:230 此处报空指针
             */
//            List<SourceRecord> listBefore = getBeforeFallbackObject(sourceRecord,keyfileds);
            /**
             * 获取after的回退对象
             */
			SourceRecord listAfter = getAfterFallbackObject(sourceRecord,keyfileds);
			if(listAfter!=null){
				rollBackList.add(listAfter);
			}
            /**
             * 设置回退是由那个request触发的
             */
            for (SourceRecord back : rollBackList) {
            	/**
            	 * 设置操作类型为回退
            	 */
            	back.setFallback(true);
                back.setRequestSourceRecord(sourceRecord);
                /**
                 * 设置回退标记为1
                 */
                this.setFallbackSign(sourceRecord, back);
            }
            
		}
		catch (Exception e) {
			SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord,
                    sourceRecord.getTableName(),
                    "SOURCE-ERROR-1028-0",
                    new String[]{
                    sourceRecord.getTableName(),
                    sourceRecord.getRowkey(),
                    sourceRecord.getOriMessage().getRowkey(),
                    ""
                    },
                    e,
                    "");
		}
		return rollBackList;
	}
	

	@Override
	public boolean saveFallbackObject(SourceRecord fallbackRecord) {
		boolean isSuccessSourceIndex = false;
		boolean isSuccessSource = false;
		SourceRecord requestRecord=fallbackRecord.getRequestSourceRecord();
		try {
			if(requestRecord.isContinueError()||requestRecord.isStop()){
				return false;
			}
			//1.回退index
			isSuccessSourceIndex = fallbackSourceIndex(fallbackRecord);
			PrintLogUtil.println("*-ODS-*-source index fallback result-"+isSuccessSourceIndex+" fallbackInfo:"+fallbackRecord.getTableInfo());
			if (!isSuccessSourceIndex) {
				return false;
			}
			//2.回退source
			isSuccessSource = fallbackSource(fallbackRecord);
			PrintLogUtil.println("*-ODS-*-source fallback result-"+isSuccessSource+" fallbackInfo:"+fallbackRecord.getTableInfo());
        } catch (Exception e) {
        	String[] arr={
					requestRecord.getTableName(),
					requestRecord.getRowkey(),
					requestRecord.getScn(),
					fallbackRecord.getTableName(),
					fallbackRecord.getRowkey(),
					fallbackRecord.getScn()
				};
            SourceErrorUtil.setSourceErrorCode_Stop(requestRecord,"saveFallbackObject","SOURCE-ERROR-1036",arr,e,"");
        } finally {
        	requestRecord.setDataStep(0);
        }
		return isSuccessSource;
	}

	@Override
	public long getFallbackSign(SourceRecord sourceRecord) {
		Map<String,String> map=odsDao.getColumnValue(sourceRecord.getHBaseTableName(), sourceRecord.getRowkey(), new String[]{Constants.SCN,Constants.FALLBACK_SIGN_COLNAME});
		if(map==null){
			PrintLogUtil_V2.println_monitor("ODS","get fallback sign1",sourceRecord.getTableInfo_brief()+" :fallbackSign="+0l);
			return 0l;
		}
		String indbScn=map.get(Constants.SCN);
		if(StringUtil.isEmpty(indbScn)){
			PrintLogUtil_V2.println_monitor("ODS","get fallback sign2",sourceRecord.getTableInfo_brief()+" :fallbackSign="+0l);
			return 0l;
		}
		String requestScn=sourceRecord.getScn();
		if(requestScn.compareTo(indbScn)<0){
			PrintLogUtil_V2.println_monitor("ODS","get fallback sign3",sourceRecord.getTableInfo_brief()+" :fallbackSign="+1l+" :requestScn="+requestScn+" :indbScn="+indbScn);
			return 1l;
		}
		long sign=odsDao.singleIncreament(sourceRecord.getHBaseTableName(), sourceRecord.getRowkey(), Constants.HBASE_TABLES_FAMILY, Constants.FALLBACK_SIGN_COLNAME, 0L, 3);
		PrintLogUtil_V2.println_monitor("ODS","get fallback sign5",sourceRecord.getTableInfo_brief()+" :fallbackSign="+sign+" :requestScn="+requestScn+" :indbScn="+indbScn);
		return sign;
	}

	@Override
	public boolean setFallbackSign(SourceRecord requestRecord,
			SourceRecord fallbackRecord) {
		Map<String,String> map=new HashMap<String,String>();
		/**
		 * 设置回退标记为1
		 */
        map.put(Constants.FALLBACK_SIGN_COLNAME, Constants.FALLBACK_SIGN_1);
        /**
         * 设置是什么数据版本打的回退标记
         */
        map.put(Constants.FALLBACK_SIGN_SCN_COLNAME, requestRecord.getScn());
        map.put("fallback_sk", requestRecord.getColumnValue("source_key"));
        map.put("fallback_sscn", requestRecord.getColumnValue("source_scn"));
        		 
        /**
         * 设置回退标记设置的时间
         */
        map.put(Constants.FALLBACK_SIGN_TM_COLNAME, DateUtil.getCurrentDateTime(""));
        /**
         * 设置回退标记后直接将SOURCE数据设置为删除状态
         */
        map.put(Constants.OP_TYPE_DSG, "D");
        boolean flag=odsDao.checkAndUpdate(fallbackRecord.getHBaseTableName(), fallbackRecord.getRowkey(), map, Constants.SCN, fallbackRecord.getScn(), CompareOperator.EQUAL);
        long sign=this.getFallbackSign(requestRecord);
        PrintLogUtil_V2.println_monitor("ODS","setFallbackSign",requestRecord.getTableInfo_brief()+" :fallbackScn="+fallbackRecord.getScn()+" :result="+flag+" :fallbackSign="+sign);
        if(flag==false){
        	fallbackRecord.setStop(true);
        	requestRecord.setStop(true);
        	String[] arr={
        			requestRecord.getTableName(),
        			requestRecord.getRowkey(),
        			requestRecord.getScn(),
        			fallbackRecord.getScn()
        	};
        	SourceErrorUtil.setSourceErrorCode_Stop(requestRecord, "createFallbackObject", "SOURCE-ERROR-1040", arr, null, "");
        }
		return flag;
	}
}
