package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.hbase.dao.HbaseOperation;
import com.google.common.collect.Lists;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.Tuple2;
import scala.reflect.ClassManifestFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 机构代码表从hive写入hbase
 * @author Administrator
 *
 */
public class CompanyStructureServiceImpl extends AbstractService {

	@Override
	protected void before() {
		// 备份数据
		String sql = "";

	}

	@Override
	protected void service(List<SQLEntity> sqlList) {



//		sqlContext.sql(bakDataToHivePart());
		String hbaseTableName=Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS;
		for (SQLEntity sqlEntity : sqlList) {


//		SQLEntity sqlEntity=sqlList.get(0);

			String sql=sqlEntity.getSql();

			PrintLogUtil.println("执行的SQL："+sql);
			Dataset<Row> df = sqlContext.sql(sql);
			List<String> columns = Lists.newArrayList(df.columns());
			Broadcast<List<String>> columnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
			String env = System.getProperty("env");
			Broadcast<String> envBroadcast = sc.broadcast(env, ClassManifestFactory.classType(String.class));
			df.toJavaRDD().foreachPartition(rowIterator -> {

				System.setProperty("env",envBroadcast.value());
				List<String> columnList = columnsBroadcast.getValue();
				while(rowIterator.hasNext()){
					String rowkey="";
					try
					{
						Row row=rowIterator.next();
						/**
						 * 提取主键
						 */
						rowkey=row.getAs("company_no");
						rowkey=rowkey.trim();
						String md5Pri=Md5Utils.getMd5Pri(new String[]{rowkey});
						rowkey=md5Pri + Constants.ROWKEY_DEMILITER + rowkey;

						PrintLogUtil.println("执行的数据："+rowkey+":operationtype:"+row.getAs("operationtype"));

						if("D".equals(row.getAs("operationtype"))){
							deleteOne(rowkey);
							break;
						}
						/**
						 * 提取字段
						 */
						Map<String, String> dataMap = new HashMap<>();
						if (columnList != null) {
							columnList.forEach(column -> {
								String value = row.getAs(column);
								dataMap.put(column, value);
							});
						}
						dataMap.put(Constants.ETL_STAT_CD, "");
						dataMap.put(Constants.UPD_SYS, "ch_zzt");
						dataMap.put(Constants.ETL_JOB, "");
						dataMap.put(Constants.ETL_SRC, "ch_zzt.employee_company_structure_bussiness");

						dataMap.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
						dataMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));

						/**
						 * 设置SCN
						 */
						String update_time=row.getAs("etl_upd_dttm");
						if(StringUtil.isEmpty(update_time)){
							update_time=Constants.BEG_TM_DEFTVAL;
						}
						String ed_dt=row.getAs("etl_inst_dttm");
						if(StringUtil.isEmpty(update_time)){
							ed_dt=Constants.BEG_TM_DEFTVAL;
						}

						Long updateTime=DateUtil.getTime(DateUtil.formatStringToDate(update_time, DateUtil.PATTERN_DATE_TIME));
						Tuple2<String, String> scnInfo=this.createScn_general(ed_dt, updateTime.toString(), "");
						String scn=scnInfo._2;
						String priority=scnInfo._1;
						dataMap.put(Constants.SCN, scn);
						dataMap.put(Constants.PRIORITY, priority);
						dataMap.put(Constants.OPER_TYPE, "U");

						Map<String,String> indbMap=HbaseOperation.getRowMap(Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS, rowkey);
						if(indbMap!=null){
							String crtTm=indbMap.get(Constants.ETL_CRT_TM);
							if(!StringUtil.isEmpty(crtTm)){
								dataMap.put(Constants.ETL_CRT_TM, crtTm);
							}
						}
//					HbaseOperation.putOne(Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS, Constants.HBASE_TABLES_FAMILY, rowkey, dataMap, 1);
						tranfim(dataMap);
						/**
						 * 数据保存
						 */
						boolean flag=baseDao.checkAndInsert(Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS, rowkey, dataMap, Constants.SCN);
						if(flag==false){
							flag=baseDao.checkAndUpdate(Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS, rowkey, dataMap, Constants.SCN, scn, CompareOperator.GREATER_OR_EQUAL);
						}
						PrintLogUtil.println("执行的数据："+rowkey+":执行结果:"+flag);
						if(flag==false){
							/**
							 * 存储message异常表
							 */
							String ex_rowKey = rowkey+Constants.ROWKEY_DEMILITER+"CLMBUSI"+Constants.ROWKEY_DEMILITER+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS";//Md5Utils.md5(json).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(json);
							String familyName = Constants.HBASE_TABLES_FAMILY;

							Map<String,String> errMap=new HashMap<String,String>();
							errMap.put("message_rowkey", rowkey);
							errMap.put(Constants.SYSCODE,"CLMBUSI");
							errMap.put(Constants.TABLENAME, "CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS");
							errMap.put("opTs", update_time);
							errMap.put("err_code", "BATCH-ERROR-0003");
							errMap.put("err_msg", "EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS from hive fail,table is "+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS"+",rowkey is "+rowkey);
							errMap.put("etl_crt_time", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));
							baseDao.putOne(Constants.MESSAGE_EXCEPTION_TABLE, ex_rowKey, errMap);
						}
					}
					catch(Exception ex){
						/**
						 * 存储message异常表
						 */
						String ex_rowKey = rowkey+Constants.ROWKEY_DEMILITER+"CLMBUSI"+Constants.ROWKEY_DEMILITER+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS";//Md5Utils.md5(json).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(json);
						String familyName = Constants.HBASE_TABLES_FAMILY;

						Map<String,String> errMap=new HashMap<String,String>();
						errMap.put("message_rowkey", rowkey);
						errMap.put(Constants.SYSCODE,"CLMBUSI");
						errMap.put(Constants.TABLENAME, "CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS");
						errMap.put("opTs", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));
						errMap.put("err_code", "BATCH-ERROR-0004");
						errMap.put("err_msg", "EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS from hive fail,table is "+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS"+",rowkey is "+rowkey);
						errMap.put("etl_crt_time", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));
						baseDao.putOne(Constants.MESSAGE_EXCEPTION_TABLE, ex_rowKey, errMap);
						ex.printStackTrace();
					}

				}
			});
		}
	}

	@Override
	protected void after() {
		// TODO Auto-generated method stub

	}

	private String bakDataToHivePart(){
		String part = DateUtil.dateAdd(DateUtil.getCurrentDate(DateUtil.PATTERN_DATE),DateUtil.PATTERN_DATE,-1,DateUtil.DATE_TYPE_DAY);
		String sql = "insert into CH_ZYY_ZHLP.employee_company_structure_bussiness partition (p_date='"+ part +"') " +
				"select * from ch_zzt.employee_company_structure_bussiness";
		PrintLogUtil.println("执行的SQL："+sql);
		return sql;
	}

	private void deleteOne(String rowKey){
		baseDao.deleteRow(Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS,rowKey);
	}

	private void tranfim(Map<String, String> dataMap){
		String  levl_2_cmpn_no = dataMap.get("levl_2_cmpn_no");
//		for (String key : dataMap.keySet()) {
		switch (levl_2_cmpn_no){
			case "32010200": dataMap.put("levl_2_cmpn_nm","苏州分公司"); break;
			case "32010400": dataMap.put("levl_2_cmpn_nm","无锡分公司"); break;
			case "44011700": dataMap.put("levl_2_cmpn_nm","东莞分公司"); break;
			default: break;

		}
//		}
	}

}
