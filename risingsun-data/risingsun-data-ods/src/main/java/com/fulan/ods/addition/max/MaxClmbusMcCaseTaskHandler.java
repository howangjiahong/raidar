package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;
import java.util.Date;
/**
 * “移动app任务表”需取最新的
 * wz
 */
public class MaxClmbusMcCaseTaskHandler extends AbstractMaxCreationProcessHandler{

    public MaxClmbusMcCaseTaskHandler(){
        this.sysCode="YDLPBUSI";
        this.sourceTableName="MC_CASE_TASK";
        this.maxTableName="MAX_MC_CASE_TASK";
    }
    /**
     * 过滤出字段“task_type”等于“5”的maxSourceRecord
     * @param sourceRecord max对应的sourceRecord
     * @return true--> 字段“task_type”等于“5”
     * wz
     */
    @Override
    public Boolean filterHandler(SourceRecord sourceRecord) {
        String task_type = sourceRecord.getColumnValue("task_type");
        String scene_type = sourceRecord.getColumnValue("scene_type");
        String arrive_time = sourceRecord.getColumnValue("arrive_time");
        String is_arrive = "";
        //现场查勘方式
        if("5".equals(task_type) && "2".equals(scene_type) && StringUtils.isNotEmpty(arrive_time)){
            is_arrive = "1";
        //非现场或者其他查勘方式，不需要到达时间
        }else if("5".equals(task_type) && StringUtils.isNotEmpty(scene_type) && !"2".equals(scene_type)){
            is_arrive = "1";
        }
        if("1".equals(is_arrive)){
            sourceRecord.getTransferColMap().put("is_arrive",is_arrive);
            sourceRecord.getPersistSourceRecord().getPrepareSaveColsMap().put("is_arrive",is_arrive);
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
    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource){
        String createtime=requestSource.getColumnValue("create_time");
        String scn = requestSource.getScn();
        if(StringUtil.isEmpty(createtime)){
            createtime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(createtime)){
            scnInfo=scnGenerateService.createScn_general("!!", scn, requestSource.getOriMessage().getPriority());
        }
        else{
            Date createDate= DateUtil.dateUnified(createtime);
            Long time=createDate.getTime();
            scnInfo=scnGenerateService.createScn_general(time.toString(), scn, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}
