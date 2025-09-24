package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import scala.Tuple2;
import java.util.Date;

/**
 * @CLASSNAME MaxCcAppClaimSignHandler
 * @DESCRIPTION 创建最新的CC系统APP签到数据
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/27 17:23
 * @VSERSION 1.0
 **/
public class MaxCcAppClaimSignHandler extends AbstractMaxCreationProcessHandler{
    public MaxCcAppClaimSignHandler(){
        this.sysCode="OMCC";
        this.sourceTableName="T_CCIC_APP_CLAIM_SIGN";
        this.maxTableName="MAX_CC_APP_CLAIM_SIGN";
    }

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        return true;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String operateTime=requestSource.getColumnValue("operate_time");
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);
        if(StringUtil.isEmpty(operateTime)){
            operateTime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(operateTime)){
            scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
        }
        else{
            Date createDate= DateUtil.dateUnified(operateTime);
            Long time=createDate.getTime();
            scnInfo=scnGenerateService.createScn_general(time.toString(), seqId, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}
