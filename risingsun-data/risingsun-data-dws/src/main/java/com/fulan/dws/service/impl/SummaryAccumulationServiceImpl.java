package com.fulan.dws.service.impl;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHbaseDaoImpl;
//import com.fulan.dws.observer.chain.InitSaveSummaryAfterChainHandler;
import com.fulan.dws.observer.service.EarlyWarningOfMajorCasesServiceImpl;
import com.fulan.dws.service.ISummaryFollbackService;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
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
import com.fulan.dws.model.SummaryDealVO;
import com.fulan.dws.model.SummaryFallbackVO;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.dws.observer.chain.InitPhysicalSignUpdateAfterChainHandler;
import com.fulan.dws.observer.chain.InitPreparepersistAfterChainHandler;
import com.fulan.dws.observer.chain.InitSummaryCalculationAfterChainHandler;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.where.SummaryWhere;

/**
 * 实现汇总累计操作
 * @author Administrator
 *
 */
@Deprecated
public class SummaryAccumulationServiceImpl extends SummaryFollbackServiceImpl implements ISummaryAccumulationService{
	/**
	 * 
	 */
	private static final long serialVersionUID = 3244515386510137306L;
	protected IPhysicalService physicalService;
	private InitPreparepersistAfterChainHandler preparepersistAfterChainHandler;
	private ISummaryDao summaryDao;
	private AbstactHandler initPhysicalSignUpdateAfterChainHandler;
	protected AbstactHandler initSummaryCalculationAfterChainHandler;
	protected SummaryReadLockServiceImpl summaryReadLockServiceImpl;
	private EarlyWarningOfMajorCasesServiceImpl earlyWarningOfMajorCasesService;



	IPhysicalDao physicalDao;
	public SummaryAccumulationServiceImpl(){
		physicalService=new PhysicalServiceImpl();
		preparepersistAfterChainHandler = new InitPreparepersistAfterChainHandler();
		summaryDao = new SummaryHBaseDaoImpl();
		physicalDao = new PhysicalHbaseDaoImpl();
		earlyWarningOfMajorCasesService  = new EarlyWarningOfMajorCasesServiceImpl();
		initPhysicalSignUpdateAfterChainHandler=new InitPhysicalSignUpdateAfterChainHandler();
		initSummaryCalculationAfterChainHandler=new InitSummaryCalculationAfterChainHandler();
		summaryReadLockServiceImpl=new SummaryReadLockServiceImpl();
	}

	
	private void accumulationProcess(SavePhysicalRecordVO record){
		PhysicalRecord physicalRecord=record.getReqeustRecord();
		if (physicalRecord.isStop() || physicalRecord.isExpire()) {
			return;
		}
		List<TargetTableInfo> targetTableList = DwsConfigCache.getTargetRelations(physicalRecord.getTableName());
		if (targetTableList == null || targetTableList.isEmpty()) {
			return;
		}
		/**
		 * 循环每个指标
		 */
		for (TargetTableInfo targetTableInfo : targetTableList) {
			SummaryDealVO dealVo=new SummaryDealVO(physicalRecord,physicalRecord.getTableName(),physicalRecord.getRowkey());
			this.accumulationProcess(dealVo, targetTableInfo,record);
		}
		
	}
	/**
	 * 本方法主要用于 dws反向写入DWD 再写入DWS的操作
	 * @param record
	 */
	
	public void accumulationProcess_dws_dwd_dws(SavePhysicalRecordVO record){
		PhysicalRecord requestPhysicalRecord=record.getReqeustRecord();
		if (requestPhysicalRecord.isStop() || requestPhysicalRecord.isExpire()) {
			return;
		}
		
		PersistPhysicalRecord accumulationRecord=record.getSaveAfterIndbRecord();
		List<TargetTableInfo> targetTableList = DwsConfigCache.getTargetRelations(accumulationRecord.getTableName());
		if (targetTableList == null || targetTableList.isEmpty()) {
			return;
		}
		/**
		 * 循环每个指标
		 */
		for (TargetTableInfo targetTableInfo : targetTableList) {
			SummaryDealVO dealVo=new SummaryDealVO(requestPhysicalRecord,accumulationRecord.getTableName(),accumulationRecord.getRowkey());
			PrintLogUtil.println("YHP-monitor-DWD-DwdToDws-2");
			this.accumulationProcess(dealVo, targetTableInfo,record);
		}
	}
	/**
	 * 汇总处理
	 * 1、如果是删除操作回退汇总表的数据
	 * 2、如果不是删除操作，进行汇总表处理，如果不满足汇总表的逻辑，处理回退，如果满足 判断标记是否为1 如果为1 不累计， 否则进行累加操作
	 * @param record
	 */
	public void summaryProcess(SavePhysicalRecordVO record){
		PhysicalRecord physical=record.getReqeustRecord();
		if(physical.isStop()==true||StringUtil.isEmpty(physical.getRowkey())){
			return;
		}
//		if(physical.getRequestSourceRecord().isStop()){
//			return;
//		}
		if(StringUtil.isEmpty(physical.getTableName())){
			return;
		}
		if(StringUtil.isEmpty(physical.getRowkey())){
			return;
		}
		PersistPhysicalRecord saveBeforeIndbRecord=record.getSaveBeforeIndbRecord();
		PersistPhysicalRecord saveAfterIndbRecord=physicalService.queryPhysical(physical.getTableName(), physical.getRowkey());
		record.setSaveAfterIndbRecord(saveAfterIndbRecord);
		
		
		if(saveAfterIndbRecord==null&&saveBeforeIndbRecord!=null){
			/**
			 * 为删除的数据 需要将对应的都回退掉，标记位为1的全部回退
			 */
			PrintLogUtil.println(record.getTableInfo()+"DWS-Dwd is deleted,begin DWS fallback");
			List<SummaryFallbackVO> summaryFallbackVO=SummaryFallbackVO.getSummaryFallbackVO(saveBeforeIndbRecord);
			if(summaryFallbackVO==null||summaryFallbackVO.isEmpty()){
				return;
			}
			/**
			 * 2、在回退汇总
			 */
			for(SummaryFallbackVO fallbackVo:summaryFallbackVO){
				fallback_delete(fallbackVo,record);
			}
		}
		else{
			/**
			 * 采用最新的数据进行数据汇总，打标签
			 */
			accumulationProcess(record);
		}
	}
	/**
	 * 正向计算
	 * @param dealVo
	 * @param targetTableInfo
	 */
	private void accumulationProcess(SummaryDealVO dealVo,TargetTableInfo targetTableInfo,SavePhysicalRecordVO record){
		try
		{
			if (targetTableInfo == null) {
				return;
			}
			
			PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(dealVo.getSummaryPhysicalTableName(),dealVo.getSummaryPhysicalRowKey());//record.getSaveAfterIndbRecord();//physicalService.queryPhysical(dealVo.getSummaryPhysicalTableName(),dealVo.getSummaryPhysicalRowKey());
			if(indbPhsical==null){
				PrintLogUtil.println(record.getTableInfo()+""+"DWS-accumulationProcess-physical data is not in the db--");
				return;
			}
			/**
			 * 创建SummaryRecord
			 */
			SummaryRecord summaryRecord = new SummaryRecord(dealVo.getRequestPhysicalRecord(),indbPhsical, targetTableInfo);
			if(summaryRecord.isStop()||summaryRecord.isValid()==false){
				PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-accumulationProcess-summaryRecord is stop or isValid--"+"");
				return;
			}
			executePreparePersistAfter(summaryRecord);
			/**
			 * 执行where过滤
			 * where过滤中可以使用组合字段
			 */
			boolean whereResult = SummaryWhere.excute(summaryRecord, targetTableInfo);
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-accumulationProcess-where-"+":whereResult="+whereResult);
			if (whereResult == false) {
				/**
				 * 判断当前在库的数据是否存在需要回退的标记
				 */
				fallback_singleSummary(summaryRecord, record, targetTableInfo);
				return;
			}
			/**
			 * 判断汇总标记是否为1
			 */
			long summarySign_long=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), summaryRecord.getPhysicalSummarySign(), 0L);
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-accumulationProcess-current sumSign in the db is "+""+":"+summarySign_long);
			if (summarySign_long>=1) {
				/**
				 * 汇总标记>=1表示数据已经被累加过
				 */
				return;
			}
			
			/**
			 * 汇总标记修改
			 */
			boolean flag=this.setSummarySign(dealVo, summaryRecord);
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-accumulationProcess-sumSign modification end:"+""+":flag:"+flag);
			if(flag==false){
				/**
				 * setSummarySign做了相关异常处理， 这里不再重复处理异常
				 */
				return;
			}
			/**
			 * 累加
			 */
			flag=this.setSummaryValue(dealVo, summaryRecord);
		}
		catch(Exception ex){
			PrintLogUtil.println(record.getTableInfo()+"DWS-accumulationProcess-throw exception:"+BusinessException.getErrorMessage(ex));
			String[] arr={
					dealVo.getSummaryPhysicalTableName(),
					dealVo.getSummaryPhysicalRowKey(),
					targetTableInfo.getTargetTableName(),
					targetTableInfo.getOrder().toString()
			};
			SummaryErrorUtil.setSummaryErrorCode_Continue(dealVo.getRequestPhysicalRecord(), "accumulationProcess", "SUMMARY-ERROR-1015", arr, ex, "");
			return;
		}
		
	}
	/**
	 * 保存汇总层数据
	 * @param dealVo
	 * @param summaryRecord
	 * @return
	 */
	private boolean setSummaryValue(SummaryDealVO dealVo,SummaryRecord summaryRecord){
		try
		{
			if(summaryRecord.isStop()||summaryRecord.isValid()==false){
				PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumValue-summary is stop or isValid-");
				String[] arr={
						dealVo.getSummaryPhysicalTableName(),
						dealVo.getSummaryPhysicalRowKey(),
						summaryRecord.getTableName(),
						summaryRecord.getRowkey()
				};
				SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummaryValue", "SUMMARY-ERROR-1023", arr, null, "");
				return false;
			}
			/**
			 * 1、判断数据是否在库,并执行技术字段赋值
			 */
			boolean flag = summaryDao.isExsits(summaryRecord);
			PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumValue-query whether the summary data is in the database -"+flag);
			if (flag == false) {
				summaryRecord.addTechnicalColumeValue(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
			}
			summaryRecord.addTechnicalColumeValue(Constants.UPD_SYS, dealVo.getRequestPhysicalRecord().getSystemCode());
			summaryRecord.addTechnicalColumeValue(Constants.ETL_STAT_CD,Constants.EMPTY_STR);
			summaryRecord.addTechnicalColumeValue(Constants.ETL_JOB, Constants.EMPTY_STR);
			summaryRecord.addTechnicalColumeValue(Constants.ETL_SRC, Constants.EMPTY_STR);
			summaryRecord.addTechnicalColumeValue(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
			summaryDao.saveBusinessAndTechnicalInfo(summaryRecord);
			/**
			 * 进行相关累加操作
			 */
			if (StringUtils.isNotBlank(summaryRecord.getAccumulativeColName())) {
				//--YHP--TEST
				long fk_result=summaryDao.singleIncreament(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), "pi", summaryRecord.getPhysicalSummarySign_colName(), 0L, 3);
				PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumValue-sumValue setting before value is "+fk_result);
				
				long result=summaryDao.accumulation(summaryRecord);
				PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumValue-sumValue setting after value is "+result);
				{
					/**
					 * 计算完成后埋点
					 */
//					executeHander_summaryCalculationAfter(
//							summaryRecord.getTableName(),summaryRecord.getRowkey(),
//							dealVo.getSummaryPhysicalTableName(),dealVo.getSummaryPhysicalRowKey(),
//							summaryRecord.getAccumulativeColName(),summaryRecord.getAccumulativeColValue().toString(),
//							"1",DateUtil.getCurrentDateTime(""),String.valueOf(result));
				}
				
			}
			else{
				String[] arr={
						dealVo.getSummaryPhysicalTableName(),
						dealVo.getSummaryPhysicalRowKey(),
						summaryRecord.getTableName(),
						summaryRecord.getRowkey()
				};
				SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummaryValue", "SUMMARY-ERROR-1024", arr, null, "");
				return false;
			}
			return true;
		}
		catch(Exception ex){
			String[] arr={
					dealVo.getSummaryPhysicalTableName(),
					dealVo.getSummaryPhysicalRowKey(),
					summaryRecord.getTableName(),
					summaryRecord.getRowkey()
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummaryValue", "SUMMARY-ERROR-1025", arr, null, "");
			return false;
		}
		
	}
	/**
	 * 给物理表打标记
	 * @param dealVo
	 * @param summaryRecord
	 * @return
	 */
	private boolean setSummarySign(SummaryDealVO dealVo,SummaryRecord summaryRecord){
		Map<String,String> map=new HashMap<String,String>();
		map.put(summaryRecord.getPhysicalSummarySign_colName(), summaryRecord.getAccumulativeColName());
		map.put(summaryRecord.getPhysicalSummarySign_valueName(),summaryRecord.getAccumulativeColValue()==null?"":summaryRecord.getAccumulativeColValue().toString());
		
		String physicalHBaseName=dealVo.getSummaryPhysicalHBaseTableName();
		String physicalRowkey=dealVo.getSummaryPhysicalRowKey();
		String request_ETL_UPT_TM=summaryRecord.getPhysicalRecordIndb().getColumnValue(Constants.ETL_UPD_TM);
		//-----------------------------------
		long beginSignValue=summaryReadLockServiceImpl.getReadLock(dealVo.getSummaryPhysicalHBaseTableName(), physicalRowkey, summaryRecord.getPhysicalSummarySign(), 0l);
		PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumSign-sumSign before setting :"+beginSignValue);
		long signValue=summaryReadLockServiceImpl.getReadLock(dealVo.getSummaryPhysicalHBaseTableName(), physicalRowkey, summaryRecord.getPhysicalSummarySign(), 1l);
		PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumSign-sumSign after setting :"+signValue);
		boolean flag=summaryDao.checkAndPutByLong(dealVo.getSummaryPhysicalHBaseTableName(), physicalRowkey, map, summaryRecord.getPhysicalSummarySign(), signValue, CompareOperator.LESS_OR_EQUAL);
		if(flag==false){
			String[] arr={
					String.valueOf(signValue),
					dealVo.getSummaryPhysicalHBaseTableName(),
					physicalRowkey,
					summaryRecord.getPhysicalSummarySign()
				};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummarySignToPhysical", "SUMMARY-ERROR-1022", arr, null, "");
			return false;
		}
		/**
		 * 汇总标记累加埋点
		 */
		//executeHandler_physicalSummarySignChangeAfter(summaryRecord.getPhysicalRecordIndb(),summaryRecord.getPhysicalSummarySign(),"1",String.valueOf(signValue));
		
		if(signValue==0){
			
			/**
			 * 异常重投
			 */
			String[] arr={
				String.valueOf(signValue),
				dealVo.getSummaryPhysicalHBaseTableName(),
				physicalRowkey,
				summaryRecord.getPhysicalSummarySign()
			};
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummarySignToPhysical", "SUMMARY-ERROR-1020", arr, null, "");
			return false;
		}
		if(signValue>1){
			/**
			 * 回退标记
			 * 异常重投
			 */
			long backSignValue=summaryReadLockServiceImpl.getReadLock(dealVo.getSummaryPhysicalHBaseTableName(), physicalRowkey, summaryRecord.getPhysicalSummarySign(), -1l);
			PrintLogUtil.println(dealVo.getTableInfo()+summaryRecord.getTableInfo()+"DWS-set sumSign-sumSign failed rollback signValue :"+backSignValue);
			String[] arr={
					String.valueOf(signValue),
					dealVo.getSummaryPhysicalHBaseTableName(),
					physicalRowkey,
					summaryRecord.getPhysicalSummarySign(),
					String.valueOf(backSignValue)
				};
			//SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "setSummarySignToPhysical", "SUMMARY-ERROR-1021", arr, null, "");
			return false;
		}
		return true;
	}
	public void executePreparePersistAfter(SummaryRecord summaryRecord) {
		preparepersistAfterChainHandler.execute(summaryRecord);
	}
	
	/**
	 * 物理表的汇总状态发生变化的时候执行附加handler
	 */
	public void executeHandler_physicalSummarySignChangeAfter(PersistPhysicalRecord indbPhysical,String signColName,String type,String status){
		Map<String, Object> requestMap=new HashMap<String,Object>();
		requestMap.put("signColName", signColName);
		requestMap.put("indbPhysical", indbPhysical);
		requestMap.put("type", type);
		requestMap.put("status", status);
		
		Map<String, Object> returnMap=new HashMap<String,Object>();
		initPhysicalSignUpdateAfterChainHandler.execute(requestMap, returnMap);
	}
	
	public void executeHander_summaryCalculationAfter(
			String summaryTableName,String summaryRowkey,
			String physcialTableName,String physcialRowkey,
			String calculationColName,String calculationColValue,
			String type,String etl_upd_time,String calculationAfterValue){
		Map<String, Object> requestMap=new HashMap<String,Object>();
		requestMap.put("summaryTableName", summaryTableName);
		requestMap.put("summaryRowkey", summaryRowkey);
		requestMap.put("physcialTableName", physcialTableName);
		requestMap.put("physcialRowkey", physcialRowkey);
		requestMap.put("calculationColName", calculationColName);
		requestMap.put("calculationColValue", calculationColValue);
		requestMap.put("type", type);
		requestMap.put("etl_upd_time", etl_upd_time);
		requestMap.put("calculationAfterValue", calculationAfterValue);
		
		Map<String, Object> returnMap=new HashMap<String,Object>();
		initSummaryCalculationAfterChainHandler.execute(requestMap, returnMap);
	}
}
