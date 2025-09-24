package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.google.common.collect.Lists;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.Tuple2;
import scala.reflect.ClassManifestFactory;

import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 行政机构代码从hive写入hbase
 * @author Administrator
 *
 */
public class RegionStructureIdxServiceImpl extends AbstractService {

	@Override
	protected void before() {
		// TODO Auto-generated method stub
		
	}

	@Override
	protected void service(List<SQLEntity> sqlList) {
		sqlContext.sql(bakDataToHivePart());
		String hbaseTableName= Constants.CONFIGBUSI_T_PUB_POLICY_REGION_CFG;
		String indexTableName= Constants.CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1;
		PrintLogUtil.println("带保存："+hbaseTableName);
		PrintLogUtil.println("带保存："+indexTableName);


		for (SQLEntity sqlEntity : sqlList) {
			String sql = sqlEntity.getSql();

			Dataset<Row> df = sqlContext.sql(sql);
			List<String> columns = Lists.newArrayList(df.columns());
			Broadcast<List<String>> columnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
			String env = System.getProperty("env");
			Broadcast<String> envBroadcast = sc.broadcast(env, ClassManifestFactory.classType(String.class));
			df.toJavaRDD().foreachPartition(rowIterator -> {

					System.setProperty("env",envBroadcast.value());
				List<String> columnList = columnsBroadcast.getValue();
				while (rowIterator.hasNext()) {
					String rowkey = "";
					try {
						Row row = rowIterator.next();
						/**
						 * 写入索引表
						 * county_code|city_code|province_code
						 */
						String county_code = row.getAs("COUNTY_CODE".toLowerCase());
						String city_code = row.getAs("CITY_CODE".toLowerCase());
						String province_code = row.getAs("PROVINCE_CODE".toLowerCase());
						String org_code = row.getAs("ORG_CODE".toLowerCase());
						String indexMd5Pri = Md5Utils.getMd5Pri(new String[]{county_code});
						String indexRowkey = indexMd5Pri + Constants.ROWKEY_DEMILITER + county_code + Constants.ROWKEY_DEMILITER + city_code + Constants.ROWKEY_DEMILITER + province_code;
						rowkey = indexRowkey;
						Map<String, String> indexMap = new HashMap<String, String>();
						indexMap.put("county_code", county_code);
						indexMap.put("city_code", city_code);
						indexMap.put("province_code", province_code);
						indexMap.put("org_code", org_code);

						/**
						 * 设置SCN
						 */
						String update_time=row.getAs("etl_upd_dttm");
						if(StringUtil.isEmpty(update_time)){
							update_time= Constants.BEG_TM_DEFTVAL;
						}
						String ed_dt=row.getAs("etl_inst_dttm");
						if(StringUtil.isEmpty(update_time)){
							ed_dt= Constants.BEG_TM_DEFTVAL;
						}
						Long updateTime = DateUtil.getTime(DateUtil.formatStringToDate(update_time, DateUtil.PATTERN_DATE_TIME));
						Tuple2<String, String> scnInfo = this.createScn_general(ed_dt , updateTime.toString(),  "");
						String scn = scnInfo._2;
							indexMap.put(Constants.ETL_UPD_TM, DateUtil.DateToString(new Date(), DateUtil.DEFAULT_DATE_FORMAT));
							indexMap.put(Constants.SCN, scn);
							indexMap.put(Constants.OPER_TYPE, "I");
							indexMap.put(Constants.EFFECTIVE, "1");

							/**
							 * 大地要求添加的技术字段
							 */
							indexMap.put(Constants.UPD_SYS, "CLMBUSI");
							indexMap.put(Constants.ETL_JOB, "");
							indexMap.put(Constants.ETL_SRC, "");
							indexMap.put(Constants.ETL_STAT_CD, "");
   							baseDao.putOne(indexTableName, indexRowkey, indexMap);

					} catch (Exception ex) {
						ex.printStackTrace();
						/**
						 * 存储message异常表
						 */
						String ex_rowKey = rowkey + Constants.ROWKEY_DEMILITER + "CLMBUSI" + Constants.ROWKEY_DEMILITER + "IDX_CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1";

						Map<String, String> errMap = new HashMap<String, String>(8);
						errMap.put("message_rowkey", rowkey);
						errMap.put(Constants.SYSCODE, "CLMBUSI");
						errMap.put(Constants.TABLENAME, "CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG");
						errMap.put("opTs", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));
						errMap.put("err_code", "BATCH-ERROR-0002");
						errMap.put("err_msg", "T_PUB_POLICY_REGION_CFG from hive fail,table is " + "CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG" + ",rowkey is " + rowkey + ";error is " + BusinessException.getErrorMessage(ex));
						errMap.put("etl_crt_time", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));
						baseDao.putOne(Constants.MESSAGE_EXCEPTION_TABLE, ex_rowKey, errMap);
					}

				}
			});
		}
	}

	@Override
	protected void after() {
		
	}
	private String bakDataToHivePart(){
		String part = DateUtil.dateAdd(DateUtil.getCurrentDate(DateUtil.PATTERN_DATE), DateUtil.PATTERN_DATE,-1, DateUtil.DATE_TYPE_DAY);
		String sql = "insert into CH_ZYY_ZHLP.dt_damage_t_pub_policy_region_cfg_part partition (p_date='"+ part +"') " +
				"select * from ch_zyy_zhlp.dt_damage_t_pub_policy_region_cfg";
		PrintLogUtil.println("执行的SQL："+sql);
		return sql;
	}

	private void deleteOne(String table , String rowKey){
		baseDao.deleteRow(table,rowKey);
	}
}
