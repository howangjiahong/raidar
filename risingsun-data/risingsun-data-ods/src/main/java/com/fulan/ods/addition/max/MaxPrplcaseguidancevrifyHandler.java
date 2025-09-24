package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * 获取指标“待办任务清单_待现场查勘任务”时,任务需取最新的
 * wz
 */
public class  MaxPrplcaseguidancevrifyHandler extends AbstractMaxCreationProcessHandler{
    public MaxPrplcaseguidancevrifyHandler(){
        this.sysCode="CLMBUSI";
        this.sourceTableName="PRPLCASEGUIDANCEVRIFY";
        this.maxTableName="MAX_PRPLCASEGUIDANCEVRIFY";
    }

    /**
     * 过滤出字段issubmitsurvey值在 (1', '2','5')范围内的数据
     * @param sourceRecord max对应的sourceRecord
     * @return true--> 字段issubmitsurvey值在 (1', '2','5')范围内
     * wz
     * yhp 2020-10-28
     * 本MAX表的意义是记录一个案件在风险审核阶段的最后状态，
     * 原先对issubmitsurvey的过滤 违背此原则，因此剔除规则
     */
    @Override
     public Boolean filterHandler(SourceRecord sourceRecord) {
      return true;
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
        String createtime=requestSource.getColumnValue("operatetimeforhis");
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);;//requestSource.getOriMessage().getSeqId();
        if(StringUtil.isEmpty(createtime)){
            createtime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(createtime)){
            scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
        }
        else{
            Date createDate= DateUtil.dateUnified(createtime);
            Long time=createDate.getTime();
            scnInfo=scnGenerateService.createScn_general(time.toString(), seqId, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}

