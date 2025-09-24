package com.fulan.ods.rollback.service.impl;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;

/**
 * 进行source层的回退操作
 * @author yhp
 *
 */
public class OdsFallbackServiceImpl implements Serializable{
	private final IOdsDao odsDao;
	public OdsFallbackServiceImpl(){
		odsDao=new SourceHBaseDaoImpl();
	}
	/**
	 * 执行回退操作
	 * @param sourceRecord 待回退的source数据
	 * @return 回退结果
	 * wz
	 */
	public boolean fallbackProccess(SourceRecord sourceRecord){
		boolean isSuccessSourceIndex = false;
		boolean isSuccessSource = false;
		try {
			//1.回退index
			isSuccessSourceIndex = fallbackSourceIndex(sourceRecord);
			if (!isSuccessSourceIndex) {
				sourceRecord.setStop(true);
				return false;
			}
			//2.回退source
			isSuccessSource = fallbackSource(sourceRecord);
        } catch (Exception e) {
            SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord,
                    sourceRecord.getTableName(),
                    "SOURCE-ERROR-1029",
					new String[]{
						sourceRecord.getTableName(),
						sourceRecord.getRowkey(),
						sourceRecord.getOriMessage().getRowkey(),
						""
					},
                    e,
                    "Unknown fallback exception");
        } finally {
            sourceRecord.setDataStep(0);
        }
		return isSuccessSource;
	}
	/**
	 * 回退source_index数据
	 * @param sourceRecord 待回退的source
	 * @return 回退结果 true-->回退成功
	 * wz
	 */
	private boolean fallbackSourceIndex(SourceRecord sourceRecord){
		boolean isSuccess = false;
		/*
		 * 循环遍历source的所有Index
		 */
		List<PersistSourceRecord> persistSourceRecordList = new ArrayList<>(sourceRecord.getIndexMap().values());
		/*
		 * 保存sourceIndex的数据
		 */
		List<PersistSourceRecord> lastPersistSourceRecord = persistSourceRecordList.stream().filter(persistSourceRecord -> {
			/*
			 * 保存sourceIndex的数据
			 * 1.有在库数据，比较scn进行存储
			 * 2.无在库数据，直接插入进行存储
			 */
			boolean istrue = odsDao.saveFallbackIndex(persistSourceRecord, 7776000000L);
			sourceRecord.addLog("dataFallbackSourceIndex-A01"+":sourceName="+sourceRecord.getTableName()
					+":rowKey="+sourceRecord.getRowkey()+":scn="+sourceRecord.getScn()+":result:"+istrue);
			/*
			 * 若未存储成功，则保留在结果集合中，
			 * 若存储成功，过滤掉，不保留在结果集合中
			 */
			if (!istrue) {
				/*
				 * 新增记录回退的异常信息
				 * YHP
				 */
				String addtionInfo="dataFallbackSourceIndex-A01"+":sourceName="+sourceRecord.getTableName()
						+":rowKey="+sourceRecord.getRowkey()+":scn="+sourceRecord.getScn()+":result:"+istrue;
				String[] arr={sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey()};
				SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "dataFallbackSourceIndex", "SOURCE-ERROR-1030", arr,null, addtionInfo);
				return true;
			}
			return false;
		}).collect(Collectors.toList());
		//结果集合中存放处理失败的sourceIndex的数据，若有值则来源数据的Index保存失败
		if (lastPersistSourceRecord.size() == 0) {
			isSuccess = true;
		}
		//将标记为失效的数据重新存储进HBase
		return isSuccess;
	}
	/**
	 * 回退source数据
	 * @param sourceRecord 待回退的source数据
	 * @return 回退结果 true-->回退成功 false-->回退失败
	 * wz
	 */
	private boolean fallbackSource(SourceRecord sourceRecord){
		boolean isSuccess = false;
		try {
			PersistSourceRecord persistSourceRecord = sourceRecord.getPersistSourceRecord();
			String tableName = Constants.SOURCE_PARTION + persistSourceRecord.getSourceSystem().toUpperCase() +
					Constants.SPLIC_TOPIC+ persistSourceRecord.getTableName().toUpperCase();
			String rowKey = persistSourceRecord.getRowkey();
			String scn = persistSourceRecord.getScn();
			// TODO: 2020/8/23 考虑回退source是否修改操作类型 为D max不做回退
			//map.put(Constants.OPER_TYPE, Constants.SRC_OPTTYPE_D);
			// TODO: 2020/8/23 考虑是否设置数据的时间有效性
			isSuccess = odsDao.checkAndUpdate(tableName, Constants.HBASE_TABLES_FAMILY,rowKey,persistSourceRecord.getPrepareSaveColsMap(),
					Constants.SCN,persistSourceRecord.getScn(), DaoCompareOp.GREATER_OR_EQUAL,null);
			if(isSuccess==false){
				String[] arr={sourceRecord.getSourceSystem(),tableName,rowKey};
				String additionInfo="scn is "+scn;
				SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "dataFallbackSource", "SOURCE-ERROR-1031", arr, null, additionInfo);
			}
		} catch (Exception e) {
			String[] arr={
					sourceRecord.getTableName(),
					sourceRecord.getRowkey(),
					sourceRecord.getOriMessage().getRowkey()};
			SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "dataFallbackSource", "SOURCE-ERROR-1029", arr, e, "");
			return isSuccess;
		}
		sourceRecord.addLog("dataFallbackSource-A01"+":sourceName="+sourceRecord.getTableName()
				+":rowKey="+sourceRecord.getRowkey()+":scn="+sourceRecord.getScn()+":result:"+isSuccess);
		return isSuccess;
	}
}
