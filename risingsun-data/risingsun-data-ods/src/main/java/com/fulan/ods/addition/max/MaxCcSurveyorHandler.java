package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import scala.Tuple2;

/**
 * @CLASSNAME MaxCcSurveyorHandler
 * @DESCRIPTION 创建最新的CC系统员工信息表
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/27 17:16
 * @VSERSION 1.0
 **/
public class MaxCcSurveyorHandler  extends AbstractMaxCreationProcessHandler{

    public MaxCcSurveyorHandler(){
        this.sysCode="OMCC";
        this.sourceTableName="T_CCIC_SURVEYOR";
        this.maxTableName="MAX_CC_SURVEYOR";
    }

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        return true;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String lastmodifyTime=requestSource.getColumnValue("lastmodify_time");
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);
        if(StringUtil.isEmpty(lastmodifyTime)){
            lastmodifyTime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(lastmodifyTime)){
            scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
        }
        else{
            scnInfo=scnGenerateService.createScn_general(lastmodifyTime, seqId, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}
