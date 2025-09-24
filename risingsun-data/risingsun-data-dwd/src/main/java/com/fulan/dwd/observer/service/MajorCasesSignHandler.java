package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;

import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.util.SourceTableNameUtil;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;
import scala.Tuple2;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 大案打标记
 * 判断一个案件是为大案
 * @author Administrator
 *
 */
public class MajorCasesSignHandler extends AbstractChainHandler{

	private static final long serialVersionUID = -6767813597784736846L;
	private  String EARLY_WARNING_CODE_TABLENAME = SourceTableNameUtil.getSourceHBaseTableName("CLMBUSI", "EARLY_WARNING_CODE");
	private IBaseDao iBaseDao = new BaseHBaseDaoImpl();
	protected IPhysicalService physicalService=new PhysicalServiceImpl();
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		List<SavePhysicalRecordVO> majorCaseList=(List<SavePhysicalRecordVO>) context.get("majorCasesList");
		if(majorCaseList==null||majorCaseList.isEmpty()){
			return;
		}
		for(SavePhysicalRecordVO recordVo:majorCaseList){
			PhysicalRecord tempRecord=recordVo.getReqeustRecord();
			try
			{
				PersistPhysicalRecord indbRecord=physicalService.queryPhysical(tempRecord.getTableName(), tempRecord.getRowkey());
				if(indbRecord==null){
					continue;
				}
				String personNum=indbRecord.getColumnValue("loss_person_num");
				String sumClaim=indbRecord.getColumnValue("sumclaim");
				String statistic_time=indbRecord.getColumnValue("statistic_time");
				personNum=StringUtils.defaultIfEmpty(personNum,"0");
				sumClaim=StringUtils.defaultIfEmpty(sumClaim,"0");
				
				String claimdate=indbRecord.getColumnValue("claimdate");
				String report_time=indbRecord.getColumnValue("report_time");
				
				Map<String,String> valueMap=new HashMap<String,String>();
				
				Tuple2<String, String> sign001=this.judgeIsBigCase("001", personNum, sumClaim,valueMap);
				Tuple2<String, String> sign002=this.judgeIsBigCase("002", personNum, sumClaim,valueMap);
				Tuple2<String, String> sign003=this.judgeIsBigCase("003", personNum, sumClaim,valueMap);
				
				
				this.setBigCaseSign("001", valueMap, sign001,claimdate,report_time,statistic_time);
				this.setBigCaseSign("002", valueMap, sign002,claimdate,report_time,statistic_time);
				this.setBigCaseSign("003", valueMap, sign003,claimdate,report_time,statistic_time);
				valueMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
				
				boolean saveResult=iBaseDao.checkAndUpdate(tempRecord.getHBaseTableName(), tempRecord.getRowkey(), valueMap, Constants.ETL_UPD_TM, indbRecord.getColumnValue(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
				PrintLogUtil_V2.println_monitor("DA", "MajorCasesSignHandler-1", tempRecord.getTableInfo_brief()+" :sourceInfo="+tempRecord.getRequestSourceRecord().getTableInfo_brief()+" :result="+saveResult);
				if(saveResult==false){
					/**
					 * 异常处理
					 */
					tempRecord.setStop(true);
//					PHYSICAL-ERROR-1019=Failed to set large case mark,physical tableName is {0},phsical rowkey is {1},sourceTableName is {2},sourceRowkey is {3},sourceScn is {4}
//					PHYSICAL-ERROR-1020=Failed to set large case mark,physical tableName is {0},phsical rowkey is {1},sourceTableName is {2},sourceRowkey is {3},sourceScn is {4}
					String[] arr={
							tempRecord.getTableName(),
							tempRecord.getRowkey(),
							tempRecord.getRequestSourceRecord().getTableName(),
							tempRecord.getRequestSourceRecord().getRowkey(),
							tempRecord.getRequestSourceRecord().getScn()
					};
					//PhysicalErrorUtil.setPhysicalErrorCode_Stop(tempRecord, "MajorCasesSignHandler", "PHYSICAL-ERROR-1019", arr, null, "");
					continue;
				}
				indbRecord=physicalService.queryPhysical(tempRecord.getTableName(), tempRecord.getRowkey());
				recordVo.setSaveAfterIndbRecord(indbRecord);
			}
			catch(Exception ex){
				String[] arr={
						tempRecord.getTableName(),
						tempRecord.getRowkey(),
						tempRecord.getRequestSourceRecord().getTableName(),
						tempRecord.getRequestSourceRecord().getRowkey(),
						tempRecord.getRequestSourceRecord().getScn()
				};
				PhysicalErrorUtil.setPhysicalErrorCode_Stop(tempRecord, "MajorCasesSignHandler", "PHYSICAL-ERROR-1020", arr, ex, "");
			}
		}
	}
	/**
	 * 设置大案标记
	 * @param code
	 * @param valueMap
	 * @param sign
	 */
	private void setBigCaseSign(String code,Map<String,String> valueMap,Tuple2<String, String> sign,String claimdate,String report_time,String old_statistic_time){
		String personNum_sign=sign._1;
		String sumClaim_sign=sign._2;
		String bigCase_sign="0";
		if(personNum_sign.equals("1")||sumClaim_sign.equals("1")){
			bigCase_sign="1";
		}
		String warningName = "is_com_"+Integer.parseInt(code)+"_case";
//		valueMap.put(code+"_loss_person_num_warning_code", personNum_sign);
//		valueMap.put(code+"_max_claim_amt_warning_code", sumClaim_sign);
		valueMap.put(warningName, bigCase_sign);
		if(StringUtil.isEmpty(claimdate)){
			claimdate="";
		}
		if(StringUtil.isEmpty(report_time)){
			report_time="";
		}
		//---------------------------
		String statisticalTime=report_time;
		if(statisticalTime.compareTo(claimdate)<=0){
			statisticalTime=claimdate;
		}
		if(personNum_sign.equals("1")||sumClaim_sign.equals("1")){
			String statistical_time_name = "is_com_"+Integer.parseInt(code)+"_case_time";
			valueMap.put(statistical_time_name,statisticalTime);
			valueMap.put("statistic_time",DateUtil.formatDataString(statisticalTime, DateUtil.PATTERN_DATE));
		}
		else{
			if(!StringUtil.isEmpty(old_statistic_time)){
				valueMap.put("statistic_time",DateUtil.formatDataString(old_statistic_time, DateUtil.PATTERN_DATE));
			}
		}
//		if(personNum_sign.equals("1")&&sumClaim_sign.equals("1")){
//			String statisticalTime=report_time;
//			if(statisticalTime.compareTo(claimdate)<=0){
//				statisticalTime=claimdate;
//			}
//			String statistical_time_name = "is_com_"+Integer.parseInt(code)+"_case_time";
//			valueMap.put(statistical_time_name,statisticalTime);
//			valueMap.put("statistic_time",DateUtil.formatDataString(statisticalTime, DateUtil.PATTERN_DATE));
//		}
//		else if(personNum_sign.equals("1")){
//			String statisticalTime=report_time;
//			String statistical_time_name = "is_com_"+Integer.parseInt(code)+"_case_time";
//			valueMap.put(statistical_time_name,statisticalTime);
//			valueMap.put("statistic_time",DateUtil.formatDataString(statisticalTime, DateUtil.PATTERN_DATE));
//		}
//		else if(sumClaim_sign.equals("1")){
//			String statisticalTime=claimdate;
//			String statistical_time_name = "is_com_"+Integer.parseInt(code)+"_case_time";
//			valueMap.put(statistical_time_name,statisticalTime);
//			valueMap.put("statistic_time",DateUtil.formatDataString(statisticalTime, DateUtil.PATTERN_DATE));
//		}
//		else{
//			if(!StringUtil.isEmpty(old_statistic_time)){
//				valueMap.put("statistic_time",DateUtil.formatDataString(old_statistic_time, DateUtil.PATTERN_DATE));
//			}
//		}
	}
	/**
	 * 【总公司】预警阀值  001
	 * 报案案件涉及5人及以上人伤（报案环节取伤者数量），或查勘提交时，立案时汇总金额大于100W以上时，做出大案预警。
	 *  loss_person_num>=5  ,max_claim_amt>=100w return is_com_1_case
	 *  【分公司】预警阀值 002
	 *  报案案件涉及3人及以上人伤（报案环节取伤者数量），或查勘提交时，立案时汇总金额大于10W以上时，做出大案预警。
	 *  loss_person_num>=3  ,max_claim_amt>=10w return is_com_2_case
	 *  【中支】预警阀值 003
	 *  查勘提交时，立案时汇总金额大于3w以上时，做出大案预警。
	 *   max_claim_amt >=3w return is_com_3_case
	 */
	/**
	 * 总公司大案标记
	 */
	public Tuple2<String, String> judgeIsBigCase(String code,String personNum,String sumClaim,Map<String,String> valueMap){
		Map<String,String> controllingCompanyMap = iBaseDao.getRowMapByRowkey(EARLY_WARNING_CODE_TABLENAME,code);
		String personNumConfigValue = controllingCompanyMap.get("loss_person_num_warning_code");
        String sumClaimConfigValue  = controllingCompanyMap.get("max_claim_amt_warning_code");
        valueMap.put(code+"_"+"loss_person_num_warning_code", personNumConfigValue);
        valueMap.put(code+"_"+"max_claim_amt_warning_code", sumClaimConfigValue);
        
        personNumConfigValue = StringUtils.defaultIfEmpty(personNumConfigValue,"0");
        sumClaimConfigValue = StringUtils.defaultIfEmpty(sumClaimConfigValue,"0");
        /**
         * 判断是否是大案
         */
        String personNum_sign = "0";
        String sumClaim_sign = "0";
        if(new BigDecimal(personNum).compareTo(new BigDecimal("0"))==0){
        	personNum_sign="0";
        }
        else{
        	int personNum_result = new BigDecimal(personNum).compareTo(new BigDecimal(personNumConfigValue));
            if(personNum_result>=0){
            	personNum_sign="1";
            }
        }
        if(new BigDecimal(sumClaim).compareTo(new BigDecimal("0"))==0){
        	sumClaim_sign="0";
        }
        else{
        	 int sumClaim_result=new BigDecimal(sumClaim).compareTo(new BigDecimal(sumClaimConfigValue));
             if(sumClaim_result>=0){
             	sumClaim_sign="1";
             }
        }
       
        Tuple2<String, String> result=new Tuple2<String, String>(personNum_sign,sumClaim_sign);
        return result;
	}
}
