package com.fulan.ods.addition.max;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import scala.Tuple2;

/**
 * @author hbf
 * 1.max数据处理不再作为sourceRecord的属性, 而是处理为 maxSourceRecord, 相当于 SourceRecord
 * 2.max数据使用 new MaxSourceRecord(sourceRecord, maxTableName) 的方式
 * 3.有特殊处理的字段,放到 transferColMap中 (max和source 不同的字段)
 *
 * max构造流程
 * 1.是否需要做max处理
 * 2.过期和异常
 * 3.特殊过滤(如 03的MAX_POLICY currentflag=Y)
 * 4.生成maxSourceRecord
 * 5.max的特殊处理
 * 6.设置 scn_max
 * 7.构造 initPersitSourceRecordAndIndex (scn保持一致)
 * 8.过期和异常
 * 9.比较scn
 * 10.加入 sourceRecordList
 *
 * @version 2.0
 * 开发方案:
 *  新增scn_max字段
 *  使用scn_max作为scn进行比较数据有效性的字段,
 *  scn_max 构成 : 比较字段_scn
 *
 * @version 2.1
 * 2019年9月21日17:13:45
 * scn处理方案
 * 1.(生成max对象时)   source层数据入库时会构建在库的old_max_scn 和当前的new_max_scn进行对比 -> 将优先级字段放最前进行构造
 * 2.(source入库的时候)
 * 2.1 比较入库数据scn, 如果是max, 构造在库数据old_max_scn 和当前new_max_scn进行对比
 * 2.2 入库时使用 rowlock 进行checkandput (无问题)
 * 3.(物理表对象) 使用 max_scn 进行scn的对比 -> error 使用 String.compare
 *      解决方法:先比较长度, 若send_scn更长, 则使用 put 进行入库, 若一样长, 则使用 checkAndPut入库
 * 4.(物理表入库) 使用 scn 进行checkAndPut -> error
 *      解决方法:通过内存中物理表对象和在库数据的比较 选择 put 或者 checkAndPut(max_scn) ,
 *              选择put的时候 -> 进行checkAndPut(rowlock), 限制并发场景下多条max数据进行put操作导致错误数据
 * scn_max 构成 : ~优先级_比较字段_scn
 *
 *
 *
 * 后续max新增表注意事项:
 * 1.实现类的类名要求   Sys0003MaxDocumentprintCreateProcessHandler
 *                   Sys0003MaxDocumentprint 为max的系统名和表名拼接, 不能缩写, 注意大小写
 * 2.配置文件(spark-streaming-system-config.properties)中新增
 *   source.max.source.tablename     系统号_source的表名
 *   source.max.tablename            系统号_对应的max的表名
 *   必须一一对应
 * 3.实现类中特殊方法重写(getOldMaxScn必须重写)
 *
 * @date 17:16 2019/6/11
 *
 **/
public abstract class AbstractMaxCreationProcessHandler extends AbstractChainHandler {
	protected ScnGenerateServiceImpl scnGenerateService;
	public AbstractMaxCreationProcessHandler(){
		scnGenerateService=new ScnGenerateServiceImpl();
	}
    /**
     * Max的表名:系统号_表名
     **/
    protected String maxTableName;
    /**
     * source的表名:表名
     **/
    protected String sourceTableName;
    /**
     * 系统号
     */
    protected String sysCode;
   
    /**
     * 
     */
    protected void handler(Map<String, Object> context, Map<String, Object> result){
    	List<SourceRecord> sourceRecordList = (List<SourceRecord>) context.get("sourceRecordList");
    	List<SourceRecord> reusltList=new ArrayList<SourceRecord>();
    	for (SourceRecord requestSource : sourceRecordList) {
    		try
    		{
    			if (requestSource.isStop()||requestSource.isExpire()) {
    				continue;
    			}
    			if(!requestSource.getSourceSystem().equals(this.sysCode)){
    				continue;
    			}
    			if(!requestSource.getTableName().equals(this.sourceTableName)){
    				continue;
    			}
    			/**
    			 * 过滤请求的request是否满足条件
    			 */
    			boolean filter=this.filterHandler(requestSource);
    			if(filter==false){
    				continue;
    			}
    			/**
    			 * 创建MAX对象的SCN
    			 * 创建MAX对象
    			 */
    			Tuple2<String, String> scnInfo=this.createMaxScn(requestSource);
    			/**
    			 * 创建MAX_SOURCERECORD
    			 */
    			SourceRecord maxRecord=requestSource.createMaxSource(maxTableName, scnInfo);
    			if(maxRecord==null){
    				continue;
    			}
    			PrintLogUtil_V2.println_monitor("ODS","Create Max",maxRecord.getTableInfo()+"--source="+requestSource.getTableInfo_brief());
    			reusltList.add(maxRecord);
    		}
    		catch(Exception ex){
    			SourceErrorUtil.setSourceErrorCode_continue(
    					requestSource,
                        "initMaxSourceRecord",
                        "SOURCE-ERROR-1033",
                        new String[]{
    							requestSource.getSourceSystem(),
    							requestSource.getTableName(),
    							requestSource.getRowkey(),
    							maxTableName
                        },
                        ex,
                        "");
        		continue;
    		}
    	}
    	sourceRecordList.addAll(reusltList);
    }
   
    /**
     * 执行过滤 判断数据是否满足max的条件
     * @param
     * @return
     */
    public abstract Boolean filterHandler(SourceRecord requestSource);
   
    /** 000016000890731970000000000
     * 如果创建SCN的字段有多个请如下方式拼接
     * 请求系统的优先级_字段1(补齐25位)_字段2(补齐25位)
     * 如果有字段为空则补齐25个!
     * 保证每次拼接的SCN的字段顺序一致
     * 
     * 重要：参考MaxClmbusTEdfTaskHandler的实现
     * @param requestSource
     * @return
     */
    public abstract Tuple2<String, String> createMaxScn(SourceRecord requestSource);
    
    
	public String getMaxTableName() {
		return maxTableName;
	}
	public void setMaxTableName(String maxTableName) {
		this.maxTableName = maxTableName;
	}
	public String getSourceTableName() {
		return sourceTableName;
	}
	public void setSourceTableName(String sourceTableName) {
		this.sourceTableName = sourceTableName;
	}
	public String getSysCode() {
		return sysCode;
	}
	public void setSysCode(String sysCode) {
		this.sysCode = sysCode;
	};
    

}
