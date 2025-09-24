package com.fulan.dwd.observer.service;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.addition.chain.AbstractChainHandler;

/**
 * 用户有几个待查勘任务处理
 * @author Administrator
 *
 */
public class UserRegistCheckHandler extends AbstractChainHandler{

	private static final long serialVersionUID = 2160279789603240187L;
	private static final String physical_table_name="CLAIM_DWD_USER_REGIST_CHECK";
	private static final String physical_target_table_name="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
	protected IPhysicalService physicalService=new PhysicalServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		List<SavePhysicalRecordVO> physicalRecordList=(List<SavePhysicalRecordVO>) context.get("physicalRecordList");
		if(physicalRecordList==null||physicalRecordList.isEmpty()){
			return;
		}
		for(SavePhysicalRecordVO savePhysicalRecord:physicalRecordList){
			if(savePhysicalRecord==null){
				continue;
			}
			PhysicalRecord physicalRecord=savePhysicalRecord.getReqeustRecord();
			if(physicalRecord==null){
				continue;
			}
			if(!physicalRecord.getTableName().equals(physical_table_name)){
				continue;
			}
			dealUserCheckNum(physicalRecord);
		}
	}
	/**
	 * 记录用户有几个待查勘任务数
	 * @param physicalRecord
	 */
	private void dealUserCheckNum(PhysicalRecord physicalRecord){
		try
		{
			PersistPhysicalRecord indbPhysical=physicalService.queryPhysical(physicalRecord.getTableName(), physicalRecord.getRowkey());
			if(StringUtil.isEmpty(physicalRecord.getRowkey())){
				/**
				 * 异常处理
				 */
				String[] arr={
						physicalRecord.getTableInfo(),
						physicalRecord.getRowkey(),
						physicalRecord.getRequestSourceRecord().getTableName(),
						physicalRecord.getRequestSourceRecord().getRowkey()
				};
				PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1022", arr, null, "");
				return;
			}
			String[] rowkeyArr=physicalRecord.getRowkey().split("\\|");
			if(rowkeyArr==null||rowkeyArr.length<3){
				String[] arr={
						physicalRecord.getTableInfo(),
						physicalRecord.getRowkey(),
						physicalRecord.getRequestSourceRecord().getTableName(),
						physicalRecord.getRequestSourceRecord().getRowkey()
				};
				PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1023", arr, null, "");
				return;
			}
			String userCode=rowkeyArr[1];
			String[] md5Arr={userCode};
			String[] rowkeyVals={userCode};
			String md5Pri = Md5Utils.getMd5Pri(md5Arr);
			String rowkeyTemp = StringUtils.join(rowkeyVals, Constants.ROWKEY_DEMILITER);
			String rowkey=md5Pri + Constants.ROWKEY_DEMILITER + rowkeyTemp;
			PersistPhysicalRecord appUserIndb=physicalService.queryPhysical(physical_target_table_name,rowkey);
			
			if(appUserIndb==null){
//				String[] arr={
//						physicalRecord.getTableInfo(),
//						physicalRecord.getRowkey(),
//						physicalRecord.getRequestSourceRecord().getTableName(),
//						physicalRecord.getRequestSourceRecord().getRowkey()
//				};
//				PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1024", arr, null, "");				
//				return;
				appUserIndb=new PersistPhysicalRecord(rowkey, physical_target_table_name, new HashMap<String, String>());
			}
			if(indbPhysical==null){
				/**
				 * 执行d操作流程
				 */
				useRegistCheckDelete(physicalRecord,appUserIndb);
				return;
			}
			/**
			 * 执行U操作流程
			 */
			boolean waitingCheckMark=this.setWaitingCheckMark(physicalRecord, indbPhysical, appUserIndb);
			if(waitingCheckMark){
				/**
				 * 累加标记
				 */
				String num_colName="urc_check_"+physicalRecord.getRowkey()+"_num";
				if(!StringUtil.isEmpty(appUserIndb.getColumnValue(num_colName)))
				{
					/**
					 * 如果在库直接跳过不处理
					 */
					return;
				}
				
				addCheckColName(physicalRecord,appUserIndb);
				calculationCheckNum(physicalRecord,appUserIndb);
				
			}
			else{
				/**
				 * 累减标记
				 */
				useRegistCheckDelete(physicalRecord,appUserIndb);
				return;
			}
		}
		catch(Exception ex){
			String[] arr={
					physicalRecord.getTableInfo(),
					physicalRecord.getRowkey(),
					physicalRecord.getRequestSourceRecord().getTableName(),
					physicalRecord.getRequestSourceRecord().getRowkey()
			};
			PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1026", arr, ex, "");
			return;
		}
	}
	/**
	 * 判断 CLAIM_DWD_USER_REGIST_CHECK 是否满足入  CLAIM_DWD_MAX_SURVEY_USER_SIGN 的条件
	 * @param requestPhysicalRecord
	 * @param userCheckindb CLAIM_DWD_USER_REGIST_CHECK表对应的数据
	 * @param appUserIndb CLAIM_DWD_MAX_SURVEY_USER_SIGN对应的数据
	 * @return
	 */
	private boolean setWaitingCheckMark(PhysicalRecord requestPhysicalRecord ,PersistPhysicalRecord userCheckindb,PersistPhysicalRecord appUserIndb){
		/**
		 * 过滤数据是否满足条件， 如果满足
		 * APP表中添加字段，否则剔除字段
		 */
		final List<String> reporttypeList = Arrays.asList("01","02","03","04","07","08","09","16","17","18","19","23");

//		--max_t_edf_task.isphonestraight不为空，并且isphonestraight<>'1' (线上案件)
//		--prplregist.sceneregistfalg='1'
//		--prplaccidentcheck 不为空 并且 prplaccidentcheck。checkdate=''
//		--mc_case_task没关联上，或者 mc_case_task关联上但是arrive_time 为空
		Map<String,String> valueMap=userCheckindb.getColumnMap();
		String isphonestraight=valueMap.get("isphonestraight");
		String taskid=valueMap.get("taskid");
		String sceneregistfalg=valueMap.get("sceneregistfalg");
		String prplaccidentcheck_accidentno=valueMap.get("prplaccidentcheck_accidentno");
		String prplaccidentcheck_checkdate=valueMap.get("prplaccidentcheck_checkdate");
		String case_task_id=valueMap.get("case_task_id");
		String is_arrive=valueMap.get("is_arrive");
		String operationType=valueMap.get(Constants.OP_TYPE_DSG);
		String isnoscene=valueMap.get("isnoscene");
		String reporttype=valueMap.get("reporttype");

		/**
		 * 等待查勘标记
		 * true表等待查勘
		 * false表示非等待查勘
		 */
		if(StringUtil.isEmpty(sceneregistfalg)){
			/**
			 * prplregist数据有问题 不记录
			 */
			return false;
		}
	    if(!sceneregistfalg.equals("1")){
	    	/**
	    	 * prplregist。sceneregistfalg 不等于1
	    	 * 不记录
	    	 */
	    	return false;
		}
	    if (!"0".equals(isnoscene)){
			/**
			 * --不满足剔除免现场查勘案件
			 */
			return false;
		}
	    if(!reporttypeList.contains(reporttype)){
			/**
			 *  --不满足剔除自主赔案件
			 */
			return false;
		}
		if(StringUtil.isEmpty(taskid)){
			/**
			 * 如果没有关联到task表
			 * 不记录
			 */
			return false;
		}
		if(isphonestraight.equals("1")){
			/**
			 * 关联到task表，但是isphonestraight为1
			 * 不记录
			 */
			return false;
		}
		if(StringUtil.isEmpty(prplaccidentcheck_accidentno)){
			/**
			 * 没有关联上prplaccidentcheck
			 * 不记录
			 */
			return false;
		}
		if(!StringUtil.isEmpty(prplaccidentcheck_checkdate)){
			/**
			 * 关联上prplaccidentcheck但是checkdata不等于空
			 * 不记录
			 */
			return false;
		}
		if(StringUtils.isNotEmpty(case_task_id) && "1".equals(is_arrive)){
			//关联上数据,标记已经到达现场,不进行待现场查勘任务回写
			return false;
		}
		//operationType
		if(!StringUtil.isEmpty(operationType)&&operationType.equals("D")){
			return false;
		}
		return true;
	}

	/**
	 * 案件人员查看表触发delete操作时
	 * 在APP查勘数据中删除对应的字段
	 * 并且重新汇总值
	 * @param requestPhysicalRecord
	 * @param appUserIndb
	 */
	private void useRegistCheckDelete(PhysicalRecord requestPhysicalRecord ,PersistPhysicalRecord appUserIndb){
		String num_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_num";
		if(StringUtil.isEmpty(appUserIndb.getColumnValue(num_colName)))
		{
			/**
			 * 如果不在库直接跳过不处理
			 */
			return;
		}
		this.deleteCheckColName(requestPhysicalRecord, appUserIndb);
		
		/**
		 * 重新计算汇总值
		 */
		this.calculationCheckNum(requestPhysicalRecord, appUserIndb);
	}
	
	/**
	 * 删除CLAIM_DWD_MAX_SURVEY_USER_SIGN表中的 CLAIM_DWD_USER_REGIST_CHECK标签字段
	 * @param requestPhysicalRecord
	 * @param appUserIndb
	 */
	private void deleteCheckColName(PhysicalRecord requestPhysicalRecord ,PersistPhysicalRecord appUserIndb){
		String num_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_num";
		String scn_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_scn";
		String time_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_time";
		baseDao.deleteColumn(appUserIndb.getHBaseTableName(), appUserIndb.getRowkey(), Constants.HBASE_TABLES_FAMILY, num_colName);
		//baseDao.deleteColumn(appUserIndb.getHBaseTableName(), appUserIndb.getRowkey(), Constants.HBASE_TABLES_FAMILY, scn_colName);
		baseDao.deleteColumn(appUserIndb.getHBaseTableName(), appUserIndb.getRowkey(), Constants.HBASE_TABLES_FAMILY, time_colName);
	}
	private void addCheckColName(PhysicalRecord requestPhysicalRecord ,PersistPhysicalRecord appUserIndb){
		
		String num_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_num";
		String scn_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_scn";
		String time_colName="urc_check_"+requestPhysicalRecord.getRowkey()+"_time";
		Map<String,String> valueMap=new HashMap<String,String>();
		valueMap.put(num_colName,"1");
		//valueMap.put(scn_colName,requestPhysicalRecord.getTargetScnValue());
		valueMap.put(time_colName,DateUtil.getCurrentDateTime(""));
		baseDao.putOne(appUserIndb.getHBaseTableName(), appUserIndb.getRowkey(), valueMap);
	}
	/**
	 * 重新计算人员的待查勘汇总值
	 * @param requestPhysicalRecord
	 * @param appUserIndb
	 */
	private void calculationCheckNum(PhysicalRecord requestPhysicalRecord,PersistPhysicalRecord appUserIndb){
		PersistPhysicalRecord newAppUserIndb=physicalService.queryPhysical(appUserIndb.getTableName(), appUserIndb.getRowkey());
		if(newAppUserIndb==null){
			return;
		}
		int checkNum=0;
		Map<String,String> valueMap=newAppUserIndb.getColumnMap();
		for(String colName:valueMap.keySet()){
			if(colName.startsWith("urc_check_")&&colName.endsWith("_num")){
				checkNum=checkNum+1;
			}
		}
		Map<String,String> updateMap=new HashMap<String,String>();
		updateMap.put("checknum", String.valueOf(checkNum));
		updateMap.put("tobe_task_num", String.valueOf(checkNum));
		updateMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
		/**
		 * 针对为空的值进行异常记录处理,此处会出现空指针异常
		 */
		String tableName = appUserIndb.getHBaseTableName();
		String rowkey = appUserIndb.getRowkey();
		String etlUpdTm = valueMap.get(Constants.ETL_UPD_TM);
		if(StringUtils.isEmpty(tableName)
				|| StringUtils.isEmpty(rowkey)
				|| StringUtils.isEmpty(etlUpdTm)){
			String[] arr={
					requestPhysicalRecord.getTableInfo(),
					requestPhysicalRecord.getRowkey(),
					requestPhysicalRecord.getRequestSourceRecord().getTableName(),
					requestPhysicalRecord.getRequestSourceRecord().getRowkey()
			};
			String exceptionInfo = "UserRegistCheckHandler.calculationCheckNum:tableName="+tableName+";rowkey="+rowkey+";etlUpdTm="+etlUpdTm;
			Exception e = new NullPointerException(exceptionInfo);
			PhysicalErrorUtil.setPhysicalErrorCode_continue(requestPhysicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1025", arr, e, "");
			return;
		}

		boolean flag=baseDao.checkAndUpdate(appUserIndb.getHBaseTableName(), appUserIndb.getRowkey(), updateMap, Constants.ETL_UPD_TM, valueMap.get(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
		if(flag==false){
			String[] arr={
					requestPhysicalRecord.getTableInfo(),
					requestPhysicalRecord.getRowkey(),
					requestPhysicalRecord.getRequestSourceRecord().getTableName(),
					requestPhysicalRecord.getRequestSourceRecord().getRowkey()
			};
			PhysicalErrorUtil.setPhysicalErrorCode_continue(requestPhysicalRecord, "UserRegistCheckHandler", "PHYSICAL-ERROR-1025", arr, null, "");
			return;
		}
	}
}
