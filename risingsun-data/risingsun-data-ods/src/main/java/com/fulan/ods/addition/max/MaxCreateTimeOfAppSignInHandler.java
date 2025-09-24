package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import scala.Tuple2;
import java.util.Date;

/**
 * @CLASSNAME MaxCreateTimeOfAppSignInHandler
 * @DESCRIPTION APP签到最新记录
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/12 13:32
 * @VSERSION 1.0
 **/
public class MaxCreateTimeOfAppSignInHandler extends AbstractMaxCreationProcessHandler{

   public MaxCreateTimeOfAppSignInHandler(){
       this.sysCode="YDLPBUSI";
       this.sourceTableName="MC_SURVEY_USER_SIGN_LOG";
       this.maxTableName="MAX_MC_SURVEY_USER_SIGN_LOG";
   }

    @Override
    public Boolean filterHandler(SourceRecord sourceRecord) {
        return true;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String createtime=requestSource.getColumnValue("create_time");
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);//.getOriMessage().getSeqId();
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
