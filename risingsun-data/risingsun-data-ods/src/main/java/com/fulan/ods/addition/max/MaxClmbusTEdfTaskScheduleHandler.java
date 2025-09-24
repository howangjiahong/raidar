package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;

import java.util.Date;

/**
 * 获取指标“当天报案所有60分钟以内到达现场案件”时,任务需取最新的
 * wz
 */
public class MaxClmbusTEdfTaskScheduleHandler extends AbstractMaxCreationProcessHandler{
    public MaxClmbusTEdfTaskScheduleHandler(){
    	this.sysCode="CLMBUSI";
    	this.sourceTableName="T_EDF_TASK";
    	this.maxTableName="MAX_T_EDF_TASK_SCHEDULE";
    }
	/**
     * 过滤到 字段 taskcatalog 的值不等于 Schedule 的数据
     * @param requestSource max对应的sourceRecord
     * @return true--> taskcatalog的值等于Schedule,且为线上案件
     * wz
     */
    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        String filterColumnValue = requestSource.getColumnValue("taskcatalog");
        if (StringUtils.isEmpty(filterColumnValue)) {
            return false;
        }

        if (filterColumnValue.equals("Schedule")) {
            return true;
        }
        return false;
    }
    /** 000016000890731970000000000
     * 如果创建SCN的字段有多个请如下方式拼接
     * 请求系统的优先级_字段1(补齐25位)_字段2(补齐25位)
     * 如果有字段为空则补齐25个!
     * 保证每次拼接的SCN的字段顺序一致
     * @param requestSource
     * @return
     */
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource){
    	String createtime=requestSource.getColumnValue("createtime");
		String seqId = requestSource.getOriMessage().getSeqId();
		if(StringUtil.isEmpty(createtime)){
    		createtime=Constants.BEG_TM_DEFTVAL;
    	}
    	Tuple2<String, String> scnInfo=null;
    	if(StringUtil.isEmpty(createtime)){
    		scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
    	}
    	else{
    		Date createDate=DateUtil.dateUnified(createtime);
        	Long time=createDate.getTime();
        	scnInfo=scnGenerateService.createScn_general(time.toString(), seqId, requestSource.getOriMessage().getPriority());
    	}
    	String priority=scnInfo._1;
    	String scn=scnInfo._2;
    	return scnInfo;
    }
    

}
