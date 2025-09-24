package com.fulan.dws.service.impl;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHbaseDaoImpl;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.cache.DwsConfigCache;
import com.fulan.dws.dao.SummaryHBaseDaoImpl;
import com.fulan.dws.dao.impl.ISummaryDao;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.dws.observer.chain.InitPreparepersistAfterChainHandler;
import com.fulan.dws.observer.chain.InitSummaryCalculationAfterChainHandler;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.where.SummaryWhere;
/**
 * 汇总处理代码版本2.0
 * @author Administrator
 * yhp
 */
public class SummaryAccumulationServiceImpl_V2 implements ISummaryAccumulationService{
	protected IPhysicalService physicalService;
	private InitPreparepersistAfterChainHandler preparepersistAfterChainHandler;
	private ISummaryDao summaryDao;
	protected AbstactHandler initSummaryCalculationAfterChainHandler;
	protected SummaryReadLockServiceImpl summaryReadLockServiceImpl;
	protected IPhysicalDao physicalDao;
	public SummaryAccumulationServiceImpl_V2(){
		physicalService=new PhysicalServiceImpl();
		preparepersistAfterChainHandler = new InitPreparepersistAfterChainHandler();
		summaryDao = new SummaryHBaseDaoImpl();
		physicalDao = new PhysicalHbaseDaoImpl();
		initSummaryCalculationAfterChainHandler=new InitSummaryCalculationAfterChainHandler();
		summaryReadLockServiceImpl=new SummaryReadLockServiceImpl();
		
	}
	
	
	/**
	 * 指标计算
	 * @param record
	 */
	public void summaryProcess(SavePhysicalRecordVO record){
		PhysicalRecord physicalRecord=record.getReqeustRecord();
		if (physicalRecord.isStop() || physicalRecord.isExpire()) {
			return;
		}
		/**
		 * 提取明细数据需要参与几个汇总数据的计算
		 */
		List<TargetTableInfo> targetTableList = DwsConfigCache.getTargetRelations(physicalRecord.getTableName());
		if (targetTableList == null || targetTableList.isEmpty()) {
			return;
		}
		/**
		 * 循环处理每个汇总指标
		 */
		for (TargetTableInfo targetTableInfo : targetTableList) {
			try
			{
				if (targetTableInfo == null) {
					return;
				}
				/**
				 * 提取在库的最新明细数据
				 */
				PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(physicalRecord.getTableName(),physicalRecord.getRowkey());
				if(indbPhsical==null){
					/**
					 * 执行物理表删除，汇总表数据回退操作
					 */
					PersistPhysicalRecord beforePhyscial=record.getSaveBeforeIndbRecord();
					if(beforePhyscial==null){
						continue;
					}
					SummaryRecord fallbackSummaryRecord=new SummaryRecord(physicalRecord,beforePhyscial,targetTableInfo);
					if(fallbackSummaryRecord==null
							||fallbackSummaryRecord.isStop()){
						/**
						 * 异常处理
						 */
						String summaryKey="";
						if(fallbackSummaryRecord!=null){
							summaryKey=fallbackSummaryRecord.getRowkey();
						}
						String[] arr={
								physicalRecord.getTableName(),
								physicalRecord.getRowkey(),
								targetTableInfo.getTargetTableName(),
								summaryKey
						};
						SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1032", arr, null, "");
						continue;
					}
					if(fallbackSummaryRecord.isValid()==false||StringUtil.isEmpty(fallbackSummaryRecord.getRowkey())){
						continue;
					}
					/**
					 * 汇总表回退操作
					 * 操作1
					 */
					physicalNoExist_summary_fallback(fallbackSummaryRecord);
					continue;
				}
				/**
				 * 判断物理表数据是否满足汇总表的条件，
				 * 不满足需要考虑走回退流程，
				 * 如果满足需要走累加流程
				 */
				SummaryRecord summaryRecord = new SummaryRecord(physicalRecord,indbPhsical, targetTableInfo);
				if(summaryRecord==null||summaryRecord.isStop()){
					/**
					 * 异常重新处理
					 */
					String summaryKey="";
					if(summaryRecord!=null){
						summaryKey=summaryRecord.getRowkey();
					}
					String[] arr={
							physicalRecord.getTableName(),
							physicalRecord.getRowkey(),
							targetTableInfo.getTargetTableName(),
							summaryKey
					};
					SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1027", arr, null, "");
					continue;
				}
				if(summaryRecord.isValid()==false||StringUtil.isEmpty(summaryRecord.getRowkey())){
					continue;
				}
				/**
				 * 判断物理表数据是否满足汇总表的条件，
				 */
				boolean whereResult = SummaryWhere.excute(summaryRecord, targetTableInfo);
				if(whereResult==false){
					/**
					 * 操作2
					 */
					physicalWhereIsFalse_fallbackSummary(summaryRecord);
					continue;
				}
				/**
				 * 如果满足汇总条件进行汇总表累加操作
				 */
				executePreparePersistAfter(summaryRecord);
				physicalWhereIsTrue_summary(summaryRecord);
				
			}
			catch(Exception ex){
				String[] arr={
						physicalRecord.getTableName(),
						physicalRecord.getRowkey(),
						targetTableInfo.getTargetTableName(),
						targetTableInfo.getOrder().toString()
				};
				SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1015", arr, ex, "");
				continue;
			}
		}
	}
	/**
	 * 当明细表的数据不存在的时候，执行汇总表的回退操作
	 * @param summaryRecord
	 */
	private void physicalNoExist_summary_fallback(SummaryRecord summaryRecord){
		String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();
		String physical_summary_colName_colName=summaryRecord.getPhysicalSummarySign_colName();
		String physical_summary_value_colName=summaryRecord.getPhysicalSummarySign_valueName();
		PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
		/**
		 * 判断在库的标记是否为1
		 */
		String signValue=indbPhsical.getColumnValue(physical_summary_sign_colName);
		if(StringUtil.isEmpty(signValue)||signValue.equals("0")){
			/**
			 * 如果在库数据汇总标记为空或者为0 
			 * 不回退处理
			 */
			return;
		}
		/**
		 * 回退汇总表的数据
		 */
		Map<String, String> summaryMap=summaryDao.getRowMap(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey());
		if(summaryMap==null||summaryMap.isEmpty()){
			/**
			 * 如果汇总表的数据不存在，不进行回退操作
			 */
			return;
		}
		String sumValue=indbPhsical.getColumnValue(physical_summary_value_colName);
		if(StringUtil.isEmpty(sumValue)){
			/**
			 * 异常处理
			 */
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_value_colName,
					sumValue
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalNoExist_summary_fallback", "SUMMARY-ERROR-1033", arr, null, "");
			return;
		}
		BigDecimal sumValue_num=null;
		try{
			sumValue_num=new BigDecimal(sumValue);
		}
		catch(Exception ex){
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_value_colName,
					sumValue
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalNoExist_summary_fallback", "SUMMARY-ERROR-1034", arr, null, "");
			return;
		}
		/**
		 * 回退汇总表汇总数据
		 */
		sumValue_num = sumValue_num.multiply(new BigDecimal(-1));
		long result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
		return;
	}
	/**
	 * 永远使用在库的最新数据进行处理
	 * @param summaryRecord
	 */
	private void physicalWhereIsTrue_summary(SummaryRecord summaryRecord){
		/**
		 * 如果物理表的汇总标记已经为1，不重复累加
		 * 如果不为1，进行累加操作
		 */
		String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();
		String physical_summary_colName_colName=summaryRecord.getPhysicalSummarySign_colName();
		String physical_summary_value_colName=summaryRecord.getPhysicalSummarySign_valueName();
		String physical_summary_sign_bak=summaryRecord.getPhysicalSummarySign_bak();
		PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
		/**
		 * 判断汇总标记是否为1
		 */
		long summarySign_long=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), summaryRecord.getPhysicalSummarySign(), 0L);
		if (summarySign_long>=1) {
			/**
			 * 汇总标记>=1表示数据已经被累加过
			 * 异常重投 
			 */
			//SUMMARY-ERROR-1030= summary tag has been set to 1,summary table is{0},summary rowkey is {1},physical table is {2},physical rowkey is {3},colName is {4},colValue is {5}
//			String[] arr={
//					summaryRecord.getTableName(),
//					summaryRecord.getRowkey(),
//					indbPhsical.getTableName(),
//					indbPhsical.getRowkey(),
//					physical_summary_sign_colName,
//					String.valueOf(summarySign_long)
//			};
//			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1030", arr, null, "");
			return;
		}
		/**
		 * 判断物理表的数据是否存在
		 */
		indbPhsical=physicalService.queryPhysical(indbPhsical.getTableName(), indbPhsical.getRowkey());
		if(indbPhsical==null){
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_sign_colName,
					String.valueOf(summarySign_long)
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1031", arr, null, "");
			return;
		}
		/**
		 * 设置汇总标记
		 */
		Map<String,String> map=new HashMap<String,String>();
		map.put(physical_summary_colName_colName, summaryRecord.getAccumulativeColName());
		map.put(physical_summary_value_colName,summaryRecord.getAccumulativeColValue()==null?"0":summaryRecord.getAccumulativeColValue().toString());
		boolean flag=summaryDao.checkAndUpdate(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), map, 
				Constants.ETL_UPD_TM, indbPhsical.getColumnValue(Constants.ETL_UPD_TM), 
				CompareOperator.GREATER_OR_EQUAL);
		if(flag){
			long signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), 
					physical_summary_sign_colName, 1l);
			if(signValue>1){
				summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), 
						physical_summary_sign_colName, -1l);
				String[] arr={
						summaryRecord.getTableName(),
						summaryRecord.getRowkey(),
						indbPhsical.getTableName(),
						indbPhsical.getRowkey(),
						indbPhsical.getColumnValue(Constants.ETL_UPD_TM),
						DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT)
				};
				SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1035", arr, null, "");
				return;
			}
		}
		else{
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					indbPhsical.getColumnValue(Constants.ETL_UPD_TM),
					DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT)
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1032-0", arr, null, "");
			return;
		}
		/**
		 * 汇总字段的累加操作
		 */
		flag = summaryDao.isExsits(summaryRecord);
		if (flag == false) {
			summaryRecord.addTechnicalColumeValue(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
		}
		summaryRecord.addTechnicalColumeValue(Constants.UPD_SYS, summaryRecord.getRequestPhysicalRecord().getSystemCode());
		summaryRecord.addTechnicalColumeValue(Constants.ETL_STAT_CD,Constants.EMPTY_STR);
		summaryRecord.addTechnicalColumeValue(Constants.ETL_JOB, Constants.EMPTY_STR);
		summaryRecord.addTechnicalColumeValue(Constants.ETL_SRC, Constants.EMPTY_STR);
		summaryRecord.addTechnicalColumeValue(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
		summaryDao.saveBusinessAndTechnicalInfo(summaryRecord);
		long result=summaryDao.accumulation(summaryRecord);
		/**
		 * 成功后回写一个值
		 */
		summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), 
				physical_summary_sign_bak, 1l);
		return;
	}
	
	/**
	 * 物理表不满足汇总表的where条件，执行汇总表的回退操作
	 * 永远使用生成SummaryRecord的在库数据进行处理
	 * @param summaryRecord
	 * 
	 */
	private void physicalWhereIsFalse_fallbackSummary(SummaryRecord summaryRecord){
		/**
		 * 从明细表中提取 汇总标记、汇总值、汇总字段名
		 * 如果汇总标记为空或者为0不执行汇总回退操作
		 * 执行汇总表的回退操作，如果回退失败，记录异常
		 * 如果汇总表回退成功，回退汇总标记，如果汇总标记回退失败记录异常，
		 */
		/**
		 * 执行汇总层回退操作
		 */
		String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();
		String physical_summary_colName_colName=summaryRecord.getPhysicalSummarySign_colName();
		String physical_summary_value_colName=summaryRecord.getPhysicalSummarySign_valueName();
		String physical_summary_sign_bak=summaryRecord.getPhysicalSummarySign_bak();
		
		PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
		
		/**
		 * 判断汇总标记是否为1
		 */
		String signValue=indbPhsical.getColumnValue(physical_summary_sign_colName);
		if(StringUtil.isEmpty(signValue)||signValue.equals("0")){
			/**
			 * 如果汇总标记为空或者为0 表示不需要回退操作
			 */
			return;
		}
		/**
		 * 判断汇总表的数据是否存在
		 */
		Map<String, String> summaryMap=summaryDao.getRowMap(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey());
		if(summaryMap==null||summaryMap.isEmpty()){
			/**
			 * 如果汇总表的数据不存在，汇总表不回退 ,
			 * 但是回退明细表的汇总标记
			 */
			Map<String,String> updateMap=new HashMap<String,String>();
			updateMap.put(physical_summary_sign_colName, "0");
			boolean flag=summaryDao.checkAndUpdate(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), updateMap, Constants.ETL_UPD_TM, indbPhsical.getColumnValue(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
			String[] arr={
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_sign_colName,
					indbPhsical.getColumnValue(Constants.ETL_UPD_TM),
					DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT)
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsFalse_fallbackSummary", "SUMMARY-ERROR-1019", arr, null, "");
			return;
		}
		/**
		 * 回退汇总表
		 */
		String sumValue=indbPhsical.getColumnValue(physical_summary_value_colName);
		if(StringUtil.isEmpty(sumValue)){
			/**
			 * 异常处理
			 */
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_value_colName,
					sumValue
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsFalse_fallbackSummary", "SUMMARY-ERROR-1028", arr, null, "");
			return;
		}
		BigDecimal sumValue_num=null;
		try{
			sumValue_num=new BigDecimal(sumValue);
		}
		catch(Exception ex){
			String[] arr={
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_value_colName,
					sumValue
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsFalse_fallbackSummary", "SUMMARY-ERROR-1029", arr, null, "");
			return;
		}
		/**
		 * 回退汇总表汇总数据
		 */
		BigDecimal checkZeroValue = new BigDecimal("0");
		long checkZeroResult=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), checkZeroValue);
        if(checkZeroResult==0){
        	return;
		}
		sumValue_num = sumValue_num.multiply(new BigDecimal(-1));
		long result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
		/**
		 * 回写一个回退成功标记
		 */
		summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), 
				physical_summary_sign_bak, -1l);
		/**
		 * 回退明细表，标记
		 */
		Map<String,String> updateMap=new HashMap<String,String>();
		updateMap.put(physical_summary_sign_colName, "0");
		boolean flag=summaryDao.checkAndUpdate(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), updateMap, Constants.ETL_UPD_TM, indbPhsical.getColumnValue(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
		if(flag==false){
			String[] arr={
					indbPhsical.getTableName(),
					indbPhsical.getRowkey(),
					physical_summary_sign_colName,
					indbPhsical.getColumnValue(Constants.ETL_UPD_TM),
					DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT)
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsFalse_fallbackSummary", "SUMMARY-ERROR-1019", arr, null, "");
		}
		return;
	}
	
	public void executePreparePersistAfter(SummaryRecord summaryRecord) {
		preparepersistAfterChainHandler.execute(summaryRecord);
	}
}
