package com.fulan.ods.util;

import java.io.Serializable;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.hbase.client.Result;
import org.junit.Test;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.cache.GroupCache;
import com.fulan.ods.cache.GroupCacheIterCallback;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;
/**
 * 创建source层的外关联表
 * @author Administrator
 *CB_ZYY_ZHLP
 * source层 CB_ZYY_ZHLP.ex_ods_
 * dwd层 CB_ZYY_ZHLP.ex_dwd_
 * dws层 CB_ZYY_ZHLP.ex_dws_
 *
 *
 *
 *
 *
 *
 *
 */
public class CreateSourceExternalTableUtil implements Serializable{
	private static final long serialVersionUID = -1522270800340077196L;
//	public String source_prefix="CH_ZYY_ZHLP.ex_ods_";
//	public String tech_prefix="CH_ZYY_ZHLP.ex_tech_";
	public String source_prefix="CH_ZYY_ZHLP_DEV.ex_ods_";
	public String tech_prefix="CH_ZYY_ZHLP_DEV.ex_tech_";
	/**
	 * 创建index_m的外关联表
	 */
	public void createIndexM(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
//				if(!config.getTableName().startsWith("MAX_")){
//					return;
//				}
				if(config.getSourceSystem().toUpperCase().contains("YDLPBUSI")||config.getSourceSystem().toUpperCase().contains("OBD")||config.getSourceSystem().toUpperCase().contains("OMCC")){
					return;
				}
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_index_m";
				String hbaseTableName=SourceTableNameUtil.getIndexMTableName(config.getSourceSystem(), config.getTableName());
				Map<String,String> map = new HashMap<String,String>();
				map.put(Constants.MESSAGEKEY,Constants.MESSAGEKEY);
				map.put(Constants.OP_TYPE_DSG,Constants.OP_TYPE_DSG);
				map.put(Constants.OP_TS, Constants.OP_TS);
				map.put(Constants.LOADERTIME,Constants.LOADERTIME);
				map.put(Constants.PRIORITY,Constants.PRIORITY);
				map.put(Constants.SCN,Constants.SCN);
				map.put(Constants.ROWID, Constants.ROWID);
				map.put(Constants.ORI_SEQ_ID,Constants.ORI_SEQ_ID);
				map.put(KafkaEnvConstant.OFFSET,KafkaEnvConstant.OFFSET);
				map.put(KafkaEnvConstant.TOPIC, KafkaEnvConstant.TOPIC);
				map.put(KafkaEnvConstant.GROUPID, KafkaEnvConstant.GROUPID);
				map.put(KafkaEnvConstant.PARTITION, KafkaEnvConstant.PARTITION);
				map.put(Constants.PRIMARYKEY,Constants.PRIMARYKEY);
				map.put(Constants.ETL_CRT_TM, Constants.ETL_CRT_TM);
				map.put(Constants.ORI_MESSAGE_JSON,Constants.ORI_MESSAGE_JSON);
				System.out.println(map);
				printCreateTableSQL(hiveTableName,hbaseTableName,map);
			}
			
		});
	}
	/**
	 * 创建index的外关联表
	 */
	public void createIndex(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				SourceTableIndexConfig[] indexs=config.getIndexTables();
				for(SourceTableIndexConfig indexConfig:indexs){
					
					String temphiveTableName=hiveTableName+"_"+indexConfig.getAlias().toLowerCase();
					String hbaseTableName=SourceTableNameUtil.getSourceIndexHBaseTableName(config.getSourceSystem(), config.getTableName()+"_"+indexConfig.getAlias());
					
					
					String[] cols=indexConfig.getKeyCols();
					Map<String,String> map = new HashMap<String,String>();
					for(String col:cols){
						map.put(col, col);
					}
					map.put(Constants.ETL_CRT_TM, Constants.ETL_CRT_TM);
					map.put(Constants.ETL_UPD_TM, Constants.ETL_UPD_TM);
					map.put("source_key", "source_key");
					map.put(Constants.SCN, Constants.SCN);
					map.put(Constants.OPER_TYPE, Constants.OPER_TYPE);
					map.put(Constants.EFFECTIVE, Constants.EFFECTIVE);
					map.put(Constants.UPD_SYS, Constants.UPD_SYS);
					map.put(Constants.ETL_JOB, Constants.ETL_JOB);
					map.put(Constants.ETL_SRC, Constants.ETL_SRC);
					map.put(Constants.ETL_STAT_CD, Constants.ETL_STAT_CD);
					//System.out.println(map);
					printCreateTableSQL(temphiveTableName,hbaseTableName,map);
				}
			}
			
		});
	}
	/**
	 * 创建source表的外关联表
	 */
	public void createSource(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				// TODO Auto-generated method stub
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				String hbaseTableName=SourceTableNameUtil.getSourceHBaseTableName(config.getSourceSystem(), config.getTableName());
				List<Result> resultList=HbaseOperation.scanDate_Limit_1(hbaseTableName);
				if(resultList==null||resultList.isEmpty()){
					PrintLogUtil.println(hbaseTableName+"未查询到数据");
				}
				else{
					Map<String, String> map=HbaseOperation.transResult2Map(hbaseTableName,resultList.get(0));
					printCreateTableSQL(hiveTableName,hbaseTableName,map);
				}
			}
		});
	}
	
	/**
	 * 打印出表的建表语句
	 * @param pixHiveTableName hive表前缀
	 * @param tableName 表名
	 * @param hbaseNameSpace hbase的表命名空间
	 * @param colMap 列的信息
	 */
	public static void printCreateTableSQL(String hiveTableName,String hbaseNameSpace,Map<String,String> colMap){
		if(colMap==null||colMap.size()<=0){
			System.out.println("没找到对应的字段:"+hiveTableName);
		}
		System.out.println("drop table "+hiveTableName+";");

		StringBuffer hiveColName=new StringBuffer("");
		StringBuffer hbaseColName=new StringBuffer("");
		StringBuffer tableStr=new StringBuffer("");
		Set<String> keys=colMap.keySet();
		int i=0;
		
		for(String key:keys){
			//`key` string COMMENT '', 
			if(i!=0){
				hiveColName.append(",");
				hbaseColName.append(",");
			}
			hiveColName.append(key+" string");
			hbaseColName.append("\npi:"+key);
			//\npi:damagearea
			i=i+1;
		}
		
		tableStr.append("CREATE EXTERNAL TABLE "+hiveTableName);
		tableStr.append("(key string, ");
		tableStr.append(hiveColName.toString());
		tableStr.append(") ");
		tableStr.append("ROW FORMAT SERDE 'org.apache.hadoop.hive.hbase.HBaseSerDe' ");
		tableStr.append("STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler' ");
		tableStr.append("WITH SERDEPROPERTIES ( ");
		tableStr.append("'hbase.columns.mapping'=':key,");
		tableStr.append(hbaseColName.toString()+"',");
		tableStr.append("'serialization.format'='1') ");
		tableStr.append("TBLPROPERTIES ( ");
		tableStr.append("'hbase.table.name'='"+hbaseNameSpace+""+"', ");
		tableStr.append("'transient_lastDdlTime'='1523277710'); ");
		
		System.out.println(tableStr.toString());
		
		System.out.println("");
		System.out.println("");
		System.out.println("");
		
	}
	/**
	 * source异常表
	 */
	public void createSourceException(){
		//private String SOURCE_EXCEPTION_TABLE = Constants.SOURCE_EXCEPTION_TABLE;
		String hbaseTableName=Constants.SOURCE_EXCEPTION_TABLE;
		String hiveTableName=tech_prefix+"SOURCE_PROCESS_EXCEPTION";
		Map<String,String> map=new HashMap<String,String>();
		map.put(Constants.SYSCODE, "");
		map.put(Constants.TABLENAME, "");
		map.put("err_code", "");
		map.put("err_msg", "");
		map.put("err_tableInfo", "");
		map.put("all_err_code", "");
		map.put("all_tableInfo", "");
		map.put("all_errMsg", "");
		map.put( KafkaEnvConstant.OFFSET, "");
		map.put( KafkaEnvConstant.GROUPID, "");
		map.put( KafkaEnvConstant.PARTITION, "");
		map.put( KafkaEnvConstant.TOPIC, "");
		map.put("opTs", "");
		
		printCreateTableSQL(hiveTableName,hbaseTableName,map);
	}
	/**
	 * 创建message异常
	 */
	public void createMessageException(){
		//private String SOURCE_EXCEPTION_TABLE = Constants.SOURCE_EXCEPTION_TABLE;
		String hbaseTableName=Constants.MESSAGE_EXCEPTION_TABLE;
		String hiveTableName=tech_prefix+"MESSAGE_PROCESS_EXCEPTION";
		Map<String, String> map = new HashMap<>();
        map.put("key","");
        map.put("message_rowkey", "");
        map.put(Constants.SYSCODE, "");
        map.put(Constants.TABLENAME,"");
        map.put("opTs", "");
        map.put("err_code", "");
        map.put("err_msg", "");
        map.put("etl_crt_time", "");
        map.put("json", "");

        printCreateTableSQL(hiveTableName,hbaseTableName,map);
	}
	/**
	 * 创建物理异常
	 */
	public void createPhysicalExeption(){
		String hbaseTableName=Constants.PHYSICAL_EXCEPTION_TABLE;
		String hiveTableName=tech_prefix+"PHYSICAL_PROCESS_EXCEPTION";
		Map<String, String> map = new HashMap<>();
        map.put(Constants.SYSCODE,"");
        map.put(Constants.TABLENAME, "");
        map.put("err_code", "");
        map.put("err_msg","");
        map.put("err_tableInfo", "");
        map.put("all_err_code", "");
        map.put("all_tableInfo", "");
        map.put("all_errMsg", "");
        map.put(KafkaEnvConstant.OFFSET, "");
        map.put(KafkaEnvConstant.GROUPID, "");
        map.put(KafkaEnvConstant.PARTITION, "");
        map.put(KafkaEnvConstant.TOPIC, "");
        map.put(Constants.OP_TS_DSG, "");   
        map.put("json", "");
        printCreateTableSQL(hiveTableName,hbaseTableName,map);
	}
	/**
	 * 创建汇总层异常
	 */
	public void createSummaryExeption(){
		String hbaseTableName=Constants.SUMMARY_PROCESS_EXCEPTION;
		String hiveTableName=tech_prefix+"SUMMARY_PROCESS_EXCEPTION";
		Map<String, String> map = new HashMap<>();
        map.put(Constants.SYSCODE,"");
        map.put(Constants.TABLENAME, "");
        map.put("err_code", "");
        map.put("err_msg","");
        map.put("err_tableInfo", "");
        map.put("all_err_code", "");
        map.put("all_tableInfo", "");
        map.put("all_errMsg", "");
        map.put(KafkaEnvConstant.OFFSET, "");
        map.put(KafkaEnvConstant.GROUPID, "");
        map.put(KafkaEnvConstant.PARTITION, "");
        map.put(KafkaEnvConstant.TOPIC, "");
        map.put(Constants.OP_TS_DSG, ""); 
        map.put("json", "");
        printCreateTableSQL(hiveTableName,hbaseTableName,map);
	}
	/**
	 * 创建物化语句
	 */
	public void createLandingSQL(){
		/**
		 * INDEX_M
		 */
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				// TODO Auto-generated method stub
				if(config.getSourceSystem().equals("OBD")){
					return;
				}
				if(config.getSourceSystem().equals("YDLPBUSI")){
					return;
				}
				if(config.getSourceSystem().equals("CLMBUSI")){
					return;
				}
				String hiveTableName_source=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				/**
				 * create table CH_ZYY_ZHLP.tmp_rd_ods_config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase() stored as parquet as 
				 * select * from hiveTableName_source;
				 */
				PrintLogUtil.println("drop table CH_ZYY_ZHLP.tmp_rd_ods_"+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+";");
				StringBuffer indexM=new StringBuffer("");
				indexM.append("create table CH_ZYY_ZHLP.tmp_rd_ods_");
				indexM.append(config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase());
				indexM.append(" stored as parquet as ");
				indexM.append(" select * from  "+hiveTableName_source+";");
				PrintLogUtil.println(indexM.toString());
				
				String hiveTableName_index_m=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_index_m";
				StringBuffer source=new StringBuffer("");
				PrintLogUtil.println("drop table CH_ZYY_ZHLP.tmp_rd_ods_"+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_index_m"+";");
				source.append("create table CH_ZYY_ZHLP.tmp_rd_ods_");
				source.append(config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_index_m");
				source.append(" stored as parquet as ");
				source.append(" select * from  "+hiveTableName_index_m+";");
				PrintLogUtil.println(source.toString());
				
				
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				SourceTableIndexConfig[] indexs=config.getIndexTables();
				for(SourceTableIndexConfig indexConfig:indexs){
					
					String temphiveTableName=hiveTableName+"_"+indexConfig.getAlias().toLowerCase();
					StringBuffer index=new StringBuffer("");
					PrintLogUtil.println("drop table CH_ZYY_ZHLP.tmp_rd_ods_"+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_"+indexConfig.getAlias().toLowerCase()+""+";");
					index.append("create table CH_ZYY_ZHLP.tmp_rd_ods_");
					index.append(config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase()+"_"+indexConfig.getAlias().toLowerCase());
					index.append(" stored as parquet as ");
					index.append(" select * from  "+temphiveTableName+";");
					PrintLogUtil.println(index.toString());
				}
				
			}
			
		});
	}
	/**
	 * 创建source表的外关联表
	 */
	public  void createSource_hbase_truncate_preserve(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				// TODO Auto-generated method stub
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				String hbaseTableName=SourceTableNameUtil.getSourceHBaseTableName(config.getSourceSystem(), config.getTableName());
				PrintLogUtil.println("truncate_preserve "+"\""+hbaseTableName+"\"");
				
				String index_m_hbaseTableName=SourceTableNameUtil.getIndexMTableName(config.getSourceSystem(), config.getTableName());
				PrintLogUtil.println("truncate_preserve "+"\""+index_m_hbaseTableName+"\"");
			}
		});
	}
	
	/**
	 * 创建source表的外关联表
	 */
	public  void createSource_create_table(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				// TODO Auto-generated method stub
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				String hbaseTableName=SourceTableNameUtil.getSourceHBaseTableName(config.getSourceSystem(), config.getTableName());
				//PrintLogUtil.println("truncate_preserve "+"\""+hbaseTableName+"\"");
				
				PrintLogUtil.println("create "+"'"+hbaseTableName+"',{NAME =>'pi', COMPRESSION => 'SNAPPY'}");
				PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseTableName+"','pi'");
				PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseTableName+"'");
				
				String index_m_hbaseTableName=SourceTableNameUtil.getIndexMTableName(config.getSourceSystem(), config.getTableName());
				//PrintLogUtil.println("truncate_preserve "+"\""+index_m_hbaseTableName+"\"");
				
				PrintLogUtil.println("create "+"'"+index_m_hbaseTableName+"',{NAME =>'pi', COMPRESSION => 'SNAPPY'}");
				PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+index_m_hbaseTableName+"','pi'");
				PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+index_m_hbaseTableName+"'");
			}
		});
	}
	
	/**
	 * 创建index的外关联表
	 */
	public void createIndex_create_table(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				SourceTableIndexConfig[] indexs=config.getIndexTables();
				for(SourceTableIndexConfig indexConfig:indexs){
					
					String temphiveTableName=hiveTableName+"_"+indexConfig.getAlias().toLowerCase();
					String hbaseTableName=SourceTableNameUtil.getSourceIndexHBaseTableName(config.getSourceSystem(), config.getTableName()+"_"+indexConfig.getAlias());
					//PrintLogUtil.println("truncate_preserve "+"\""+hbaseTableName+"\"");
					
					
					PrintLogUtil.println("create "+"'"+hbaseTableName+"',{NAME =>'pi', COMPRESSION => 'SNAPPY'}");
					PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseTableName+"','pi'");
					PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseTableName+"'");
					
				}
			}
			
		});
	}
	
	public void createIndex_hbase_truncate_preserve(){
		GroupCache<SourceTableConfig> sourceConfigs=SourceTableConfigCache.getTableConfigCache();
		sourceConfigs.foreach(new GroupCacheIterCallback<SourceTableConfig>() {

			@Override
			public void execute(String firstKey, String secondKey,SourceTableConfig config) {
				String hiveTableName=source_prefix+config.getSourceSystem().toLowerCase()+"_"+config.getTableName().toLowerCase();
				SourceTableIndexConfig[] indexs=config.getIndexTables();
				for(SourceTableIndexConfig indexConfig:indexs){
					
					String temphiveTableName=hiveTableName+"_"+indexConfig.getAlias().toLowerCase();
					String hbaseTableName=SourceTableNameUtil.getSourceIndexHBaseTableName(config.getSourceSystem(), config.getTableName()+"_"+indexConfig.getAlias());
					PrintLogUtil.println("truncate_preserve "+"\""+hbaseTableName+"\"");
					
				}
			}
			
		});
	}

	public static void main(String[] args) {
		CreateSourceExternalTableUtil ce = new CreateSourceExternalTableUtil();
		System.setProperty("env", "local");


		ce.createIndexM();
//  	ce.createIndex();
//      ce.createSource();
		//sparkStreamingProcess
		//createMessageException();
		//createSourceException();

		//createPhysicalExeption();
		//createLandingSQL();

		//createSummaryExeption();


		//createSource_hbase_truncate_preserve();
		//createIndex_hbase_truncate_preserve();

//		createSource_create_table();
//		createIndex_create_table();
	}

}
