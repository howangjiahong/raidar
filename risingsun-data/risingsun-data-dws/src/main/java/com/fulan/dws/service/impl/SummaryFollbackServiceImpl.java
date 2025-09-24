package com.fulan.dws.service.impl;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.dao.SummaryHBaseDaoImpl;
import com.fulan.dws.dao.impl.ISummaryDao;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryDealVO;
import com.fulan.dws.model.SummaryFallbackVO;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.dws.observer.chain.InitPhysicalSignUpdateAfterChainHandler;
import com.fulan.dws.observer.chain.InitSummaryCalculationAfterChainHandler;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.ISummaryFollbackService;
import com.fulan.dws.where.SummaryWhere;
import com.fulan.ods.enumeration.MessageOperType;


/**
 * 汇总层的回退操作
 * @author Administrator
 *
 */
public class SummaryFollbackServiceImpl implements ISummaryFollbackService{
	
	private static final long serialVersionUID = 3658594990325810213L;
	protected IPhysicalService physicalService;
	protected ISummaryDao summaryDao;
	protected AbstactHandler initPhysicalSignUpdateAfterChainHandler;
	protected AbstactHandler initSummaryCalculationAfterChainHandler;
	protected SummaryReadLockServiceImpl summaryReadLockServiceImpl;
	public SummaryFollbackServiceImpl(){
		physicalService=new PhysicalServiceImpl();
		summaryDao=new SummaryHBaseDaoImpl();
		initPhysicalSignUpdateAfterChainHandler=new InitPhysicalSignUpdateAfterChainHandler();
		initSummaryCalculationAfterChainHandler=new InitSummaryCalculationAfterChainHandler();
		summaryReadLockServiceImpl=new SummaryReadLockServiceImpl();
	}
	
//	public void summaryFallbackProcess(List<SavePhysicalRecordVO> recordList){
//		//List<PhysicalRecord> physicalList
//		if(recordList==null||recordList.isEmpty()){
//			return;
//		}
//		for(SavePhysicalRecordVO record:recordList){
//			PhysicalRecord physical=record.getReqeustRecord();
//			if(physical.isStop()==true||StringUtil.isEmpty(physical.getRowkey())){
//				continue;
//			}
//			//SummaryDealVO dealVo=new SummaryDealVO(physical, physical.getTableName(), physical.getRowkey());
//			this.summaryFallbackProcess(record);
//		}
//	}
//	public void summaryFallbackProcess(SavePhysicalRecordVO record){
//		PhysicalRecord physical=record.getReqeustRecord();
//		if(physical.isStop()==true||StringUtil.isEmpty(physical.getRowkey())){
//			return;
//		}
//		if(StringUtil.isEmpty(physical.getTableName())){
//			return;
//		}
//		if(StringUtil.isEmpty(physical.getRowkey())){
//			return;
//		}
//		PersistPhysicalRecord saveBeforeIndbRecord=record.getSaveBeforeIndbRecord();
//		PersistPhysicalRecord saveAfterIndbRecord=physicalService.queryPhysical(physical.getTableName(), physical.getRowkey());
//		record.setSaveAfterIndbRecord(saveAfterIndbRecord);
//		
//		if(saveAfterIndbRecord==null&&saveBeforeIndbRecord!=null){
//			/**
//			 * 为删除的数据 需要将对应的都回退掉，标记位为1的全部回退
//			 */
//			List<SummaryFallbackVO> summaryFallbackVO=SummaryFallbackVO.getSummaryFallbackVO(saveBeforeIndbRecord);
//			if(summaryFallbackVO==null||summaryFallbackVO.isEmpty()){
//				return;
//			}
//			/**
//			 * 2、在回退汇总
//			 */
//			for(SummaryFallbackVO fallbackVo:summaryFallbackVO){
//				fallback(fallbackVo,record);
//			}
//		}
//		else{
//			/**
//			 * 采用最新的数据进行数据汇总，打标签
//			 */
//			ISummaryAccumulationService summaryAccumulationService=new SummaryAccumulationServiceImpl();
//			summaryAccumulationService.accumulationProcess(record);
//		}
//	}
	
	/**
	 * 本方法实现删除逻辑的汇总层的回退操作，
	 * 其他逻辑不执行此步骤,只适用于删除操作
	 * @param fallbackVo
	 * @param record
	 * @return
	 */
	protected boolean fallback_delete(SummaryFallbackVO fallbackVo,SavePhysicalRecordVO record){
		try
		{
			/**
			 * 回退汇总表的汇总值
			 */
			String summaryTableName=fallbackVo.getSummaryTableName();
			String summaryRowKey=fallbackVo.getSummaryRowkey();
			Map<String, String> summaryMap=summaryDao.getRowMap(fallbackVo.getSummaryHBaseTableName(), summaryRowKey);
			/**
			 * 不存在 不回退
			 */
			if(summaryMap==null||summaryMap.isEmpty()){
				PrintLogUtil.println("DWS-1-fallback sumValue-summaryMap is null not execute fallback"+fallbackVo.getTableInfo()+"");
				return true;
			}
			String accumulationColName = fallbackVo.getAccumulationColName();
			if(StringUtils.isEmpty(accumulationColName)){
				PrintLogUtil.println("DWS-2-fallback sumValue-accumulationColName is null not execute fallback"+fallbackVo.getTableInfo()+"");
				return true;
			}
			String valuestr=summaryMap.get(accumulationColName);
			if(StringUtils.isEmpty(valuestr)){
				PrintLogUtil.println("DWS-3-fallback sumValue-valuestr is null not execute fallback"+fallbackVo.getTableInfo()+"");
				return true;
			}
			/**
			 * 如果累计标记等于0或者不存在不回退
			 */
			if(StringUtils.isEmpty(fallbackVo.getAccumulationSign())
					||fallbackVo.getAccumulationSign().equals("0")){
				PrintLogUtil.println("DWS-6-fallback sumValue-AccumulationSign is 0 or null not execute fallback"+fallbackVo.getTableInfo()+"");
				return true;
			}
			double value=new Double(fallbackVo.getAccumulationValue());
			BigDecimal sumValue = new BigDecimal(value);
			sumValue = sumValue.multiply(new BigDecimal(-1));
			/**
			 * 使用删除前的数据进行回退
			 */
			PersistPhysicalRecord indbPhsical=record.getSaveBeforeIndbRecord();
			//----YHP-TEST
			long fk_result=summaryDao.fallbackAccumulation(fallbackVo.getSummaryHBaseTableName(), summaryRowKey, fallbackVo.getAccumulationColName(), new BigDecimal(0));
			
			PrintLogUtil.println("DWS-4-fallback sumValue-sumValue Initial value is -"+fallbackVo.getTableInfo()+":nowResult="+fk_result);
			if(fk_result<=0){
				return true;
			}
			long result=summaryDao.fallbackAccumulation(fallbackVo.getSummaryHBaseTableName(), summaryRowKey, fallbackVo.getAccumulationColName(), sumValue);
			PrintLogUtil.println("DWS-5-fallback sumValue-sumValue after value is -"+fallbackVo.getTableInfo()+":sumValue:"+sumValue.toString()+":result:"+result);

			/**
			 * 添加监控埋点
			 */
			executeHander_summaryCalculationAfter(
					fallbackVo.getSummaryTableName(),fallbackVo.getSummaryRowkey(),
					indbPhsical.getTableName(),indbPhsical.getRowkey(),
					fallbackVo.getAccumulationColName(),sumValue.toString(),
					"0",indbPhsical.getColumnValue(Constants.ETL_UPD_TM),String.valueOf(result));
			return true;
		}
		catch(Exception ex){
			PrintLogUtil.println("DWS-6-fallback sumValue-throw exception "+fallbackVo.getTableInfo()+":exception:"+BusinessException.getErrorMessage(ex));
			String[] arr={
					fallbackVo.getPhysicalTableName(),
					fallbackVo.getPhysicalRowkey(),
					fallbackVo.getAccumulationColName(),
					fallbackVo.getAccumulationSign()
			};
			SummaryErrorUtil.setSummaryErrorCode_Continue(record.getReqeustRecord(), "fallback", "SUMMARY-ERROR-1013", arr, ex, "");
			return false;
		}
	}
	
	public void fallback_singleSummary(SummaryRecord summaryRecord,SavePhysicalRecordVO record,TargetTableInfo targetTableInfo){
		PhysicalRecord physical=record.getReqeustRecord();
		if(physical.isStop()==true||StringUtil.isEmpty(physical.getRowkey())){
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"physical is stop");
			return;
		}
		boolean whereResult = SummaryWhere.excute(summaryRecord, targetTableInfo);
		if (whereResult == true){
			/**
			 * 符合条件不处理
			 */
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"where is true");
			return;
		}
		/**
		 * 使用生成summaryRecord时刻的物理数据
		 */
		PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
		
		String signName=summaryRecord.getPhysicalSummarySign();
		String signValue=indbPhsical.getColumnValue(signName);
		if(StringUtil.isEmpty(signValue)||signValue.equals("0")){
			/**
			 * 不需要回退
			 */
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"signValue is null or 0");
			return;
		}
		/**
		 * 汇总标记回退操作
		 */
		Map<String,String> updateMap=new HashMap<String,String>();
		updateMap.put(signName, "0");
		boolean flag=summaryDao.checkAndUpdate(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), updateMap, Constants.ETL_UPD_TM, indbPhsical.getColumnValue(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
		if(flag){
			SummaryFallbackVO fallback=SummaryFallbackVO.getSummaryFallbackVO(indbPhsical, signName);
			if(fallback!=null){
				flag=fallbackSummaryValue(fallback,record);
			}
		}
		else{
			/**
			 * 如何修改失败
			 */
			PersistPhysicalRecord nowPhsical=physicalService.queryPhysical(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey());
			if(nowPhsical==null){
				/**
				 * 异常重投
				 */
				String[] arr={
						indbPhsical.getTableName(),
						indbPhsical.getRowkey(),
						signName,
						"",
						""
				};
				SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "fallback", "SUMMARY-ERROR-1019", arr, null, "");
			}
			else{
				String requestEtlUptTime=indbPhsical.getColumnValue(Constants.ETL_UPD_TM);
				String nowEtlUptTime=nowPhsical.getColumnValue(Constants.ETL_UPD_TM);
				if(!StringUtil.isEmpty(nowEtlUptTime)&&nowEtlUptTime.compareTo(requestEtlUptTime)>0){
					return;
				}
				/**
				 * 异常重投
				 */
				String[] arr={
						indbPhsical.getTableName(),
						indbPhsical.getRowkey(),
						signName,
						requestEtlUptTime,
						nowEtlUptTime
				};
				SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "fallback", "SUMMARY-ERROR-1019", arr, null, "");
				
			}
		}
	}
	/**
	 * 争对单个汇总表进行回退
	 * @param summaryRecord
	 * @param record
	 * @param targetTableInfo
	 */
	@Deprecated
	public void fallback_singleSummary_old(SummaryRecord summaryRecord,SavePhysicalRecordVO record,TargetTableInfo targetTableInfo){
		PhysicalRecord physical=record.getReqeustRecord();
		//PrintLogUtil.println("YHP-monitor-DWS-1-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo());
		if(physical.isStop()==true||StringUtil.isEmpty(physical.getRowkey())){
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"physical is stop");
			return;
		}
		boolean whereResult = SummaryWhere.excute(summaryRecord, targetTableInfo);
		//PrintLogUtil.println("YHP-monitor-DWS-3-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo()+":whereResult="+whereResult);
		if (whereResult == true){
			/**
			 * 符合条件不处理
			 */
			return;
		}
		/**
		 * 提取在库数据
		 */
		PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(summaryRecord.getPhysicalRecordIndb().getTableName(), summaryRecord.getPhysicalRecordIndb().getRowkey());//xx record.getSaveAfterIndbRecord();
		if(indbPhsical==null){
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"indbPhsical is null");
			/**
			 * 如果在库数据不存在，则不处理
			 */
			return;
		}
		List<SummaryFallbackVO> fallbackList=SummaryFallbackVO.getSummaryFallbackVO(indbPhsical);
		/**
		 * 从list中挑选出whereResult=false对应的标记，如果标记为1进行回退操作
		 */
		if(fallbackList==null||fallbackList.isEmpty()){
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"fallbackList is null");
			return;
		}
		
		String signName=summaryRecord.getPhysicalSummarySign();
		String signValue=indbPhsical.getColumnValue(signName);
		if(StringUtil.isEmpty(signValue)||signValue.equals("0")){
			/**
			 * 不存在或者为0 不回退
			 */
			PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"signValue is null or 0");
			//PrintLogUtil.println("DWS-6-fallback_singleSummary-dwb indb sumSign="+signValue+""+record.getTableInfo()+""+summaryRecord.getTableInfo());
			return;
		}
		/**
		 * 回退汇总表
		 * 回退物理表标记
		 */
		for(SummaryFallbackVO fallback:fallbackList){
			//PrintLogUtil.println("YHP-monitor-DWS-7-fallback_singleSummary-"+targetTableInfo.getTargetTableName()+":name1="+fallback.getPhysicalSummarySignColName()+":name2="+signName);
			if(!fallback.getPhysicalSummarySignColName().equals(signName)){
				//Weird question
				PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"Weird question :"+signName+"<>"+fallback.getPhysicalSummarySignColName());
				continue;
			}
			/**
			 * 回退汇总值
			 */
			boolean flag=true;
			
			if(flag==true){
				/**
				 * 回退标记
				 */
				//PrintLogUtil.println("YHP-monitor-DWS-9-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo());
				PrintLogUtil.println("");
				PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"sumSign fallback begin :");
				flag=fallbackSummarySign(fallback,record);
				PrintLogUtil.println("");
				//PrintLogUtil.println("YHP-monitor-DWS-10-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo()+":dwdSignBack:"+flag);
			}
			if(flag==true){
				/**
				 * 回退金额
				 */
				//PrintLogUtil.println("YHP-monitor-DWS-11-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo());
				PrintLogUtil.println("");
				PrintLogUtil.println(record.getTableInfo()+""+summaryRecord.getTableInfo()+"DWS-physical data does not meet the summary conditions-"+"sumValue fallback begin :");
				flag=fallbackSummaryValue(fallback,record);
				PrintLogUtil.println("");
				//PrintLogUtil.println("YHP-monitor-DWS-12-fallback_singleSummary-"+""+record.getTableInfo()+""+summaryRecord.getTableInfo()+":summaryback:"+flag);
			}
		}
		//if(YHPFK,当正常的D流程怎么办)
	}
	/**
	 * 回退物理表中的汇总标记
	 * @param fallbackVo
	 * @return
	 */
	@Deprecated
	private boolean fallbackSummarySign(SummaryFallbackVO fallbackVo,SavePhysicalRecordVO record){
		try
		{
			PersistPhysicalRecord indbPhsical=record.getSaveAfterIndbRecord();//physicalService.queryPhysical(fallbackVo.getPhysicalTableName(),fallbackVo.getPhysicalRowkey());
			if(indbPhsical==null){
				/**
				 * 不执行回退操作
				 */
				PrintLogUtil.println(record.getTableInfo()+""+fallbackVo.getTableInfo()+"DWS-sumSign fallback -physical data does not exist in the database ");
				return false;
			}
			/**
			 * 提取最新的回退标记
			 */
			String signColName=fallbackVo.getPhysicalSummarySignColName();
			String signValue=indbPhsical.getColumnValue(signColName);
			if(StringUtil.isEmpty(signValue)||signValue.equals("0")){
				/**
				 * 不执行回退操作
				 */
				PrintLogUtil.println(record.getTableInfo()+""+fallbackVo.getTableInfo()+"DWS-sumSign fallback -sumSign value is null or 0 :"+signValue);
				return false;
			}
			/**
			 * 设置回退标记为0
			 */
			long before_sign=summaryReadLockServiceImpl.getReadLock(fallbackVo.getPhysicalHBaseTableName(), fallbackVo.getPhysicalRowkey(), signColName,0l);
			PrintLogUtil.println(record.getTableInfo()+""+fallbackVo.getTableInfo()+"DWS-sumSign fallback -sumSign the value before fallback is:"+before_sign);
			long sign=summaryReadLockServiceImpl.getReadLock(fallbackVo.getPhysicalHBaseTableName(), fallbackVo.getPhysicalRowkey(), signColName,-1l);
			PrintLogUtil.println(record.getTableInfo()+""+fallbackVo.getTableInfo()+"DWS-sumSign fallback -sumSign the value after fallback is:"+sign);

			/**
			 * 埋点操作
			 */
			executeHandler_physicalSummarySignChangeAfter(indbPhsical,signColName,"0",String.valueOf(sign));
			if(sign<0){		
				/**
				 * 异常重投
				 * 还原回退值
				 */
				long bakSign=summaryReadLockServiceImpl.getReadLock(fallbackVo.getPhysicalHBaseTableName(), fallbackVo.getPhysicalRowkey(), signColName,1l);
				PrintLogUtil.println(record.getTableInfo()+""+fallbackVo.getTableInfo()+"DWS-sumSign fallback -sumSign the value fallback error :to rollback:"+bakSign);
				String[] arr={
						fallbackVo.getPhysicalTableName(),
						fallbackVo.getPhysicalRowkey(),
						fallbackVo.getAccumulationColName(),
						String.valueOf(sign),
						String.valueOf(bakSign)
				};
				SummaryErrorUtil.setSummaryErrorCode_Continue(record.getReqeustRecord(), "fallback", "SUMMARY-ERROR-1019", arr, null, "");
				return false;
			}
			return true;
		}
		catch(Exception ex){
			String[] arr={
					fallbackVo.getPhysicalTableName(),
					fallbackVo.getPhysicalRowkey(),
					fallbackVo.getAccumulationColName(),
					fallbackVo.getAccumulationSign()
			};
			SummaryErrorUtil.setSummaryErrorCode_Continue(record.getReqeustRecord(), "fallback", "SUMMARY-ERROR-1017", arr, ex, "");
			return false;
		}
		
		
	}
	/**
	 * 进行汇总层的数据回退
	 * @param fallbackVo
	 * @return
	 */
	private boolean fallbackSummaryValue(SummaryFallbackVO fallbackVo,SavePhysicalRecordVO record){
		String summaryTableName=fallbackVo.getSummaryTableName();
		String summaryRowKey=fallbackVo.getSummaryRowkey();
		Map<String, String> summaryMap=summaryDao.getRowMap(fallbackVo.getSummaryHBaseTableName(), summaryRowKey);
		if(summaryMap==null||summaryMap.isEmpty()){
			return true;
		}
		String accumulationColName = fallbackVo.getAccumulationColName();
		if (StringUtils.isNotBlank(accumulationColName)) {
			String valuestr=summaryMap.get(accumulationColName);
			double value=0;
			try
			{
				if(StringUtils.isNotEmpty(valuestr)){
					value=new Double(valuestr);
				}
			}
			catch(Exception ex){
				ex.printStackTrace();
				value=0;
			}
			/**
			 * 如果当前汇总值小于等于0 直接返回
			 */
			if(value<=0){
				PrintLogUtil.println(fallbackVo.getTableInfo()+"DWS-sumValue fallback -sumValue <=0: nowValue is"+value);
				return true;
			}
		}
		else{
			String[] arr={
					fallbackVo.getPhysicalTableName(),
					fallbackVo.getPhysicalRowkey(),
					fallbackVo.getSummaryHBaseTableName(),
					fallbackVo.getSummaryRowkey()
			};
			SummaryErrorUtil.setSummaryErrorCode_Continue(record.getReqeustRecord(), "setSummaryValue", "SUMMARY-ERROR-1026", arr, null, "");
			return false;
		}

		/**
		 * 从物理表中提取需要回退的数值
		 */
		PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(fallbackVo.getPhysicalTableName(),fallbackVo.getPhysicalRowkey());
		String computeValue=indbPhsical.getColumnValue(fallbackVo.getPhyscialSummaryValueColName());
		if (StringUtils.isNotBlank(accumulationColName)) {
			/**
			 * 进行数值回退
			 */
			BigDecimal sumValue = new BigDecimal(computeValue);
			sumValue = sumValue.multiply(new BigDecimal(-1));
			long before_result=summaryDao.fallbackAccumulation(fallbackVo.getSummaryHBaseTableName(), summaryRowKey, fallbackVo.getAccumulationColName(), new BigDecimal(0l));
			PrintLogUtil.println(fallbackVo.getTableInfo()+"DWS-sumValue fallback -sumValue the value before fallback is "+before_result);
			
			long result=summaryDao.fallbackAccumulation(fallbackVo.getSummaryHBaseTableName(), summaryRowKey, fallbackVo.getAccumulationColName(), sumValue);
			PrintLogUtil.println(fallbackVo.getTableInfo()+"DWS-sumValue fallback -sumValue the value after fallback is "+result);
			{
				/**
				 * 添加监控埋点
				 */
//				executeHander_summaryCalculationAfter(
//						fallbackVo.getSummaryTableName(),fallbackVo.getSummaryRowkey(),
//						indbPhsical.getTableName(),indbPhsical.getRowkey(),
//						fallbackVo.getAccumulationColName(),sumValue.toString(),
//						"0",indbPhsical.getColumnValue(Constants.ETL_UPD_TM),String.valueOf(result));
			}
			
			return true;
		}else{
			return true;
		}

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
	/**
	 * 汇总后添加监控
	 * @param summaryTableName
	 * @param summaryRowkey
	 * @param physcialTableName
	 * @param physcialRowkey
	 * @param calculationColName
	 * @param calculationColValue
	 * @param type
	 * @param etl_upd_time
	 * @param calculationAfterValue
	 */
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
