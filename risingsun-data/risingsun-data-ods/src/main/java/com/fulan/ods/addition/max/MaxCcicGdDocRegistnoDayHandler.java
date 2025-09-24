package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;
import java.util.Arrays;
import java.util.Date;

/**
 * @CLASSNAME MaxCcicGdDocRegistnoDayHandler
 * @DESCRIPTION ODS-中间表:报案号|类型|代办分公司代码|工单创建时间(天)
 *同一个报案号,取符合(催办或投诉或抱怨)类型条件的最新数据进行保存,实现去重,获得一个符合(催办或投诉或抱怨)类型条件的案件
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/25 11:39
 * @VSERSION 1.0
 **/
public class MaxCcicGdDocRegistnoDayHandler extends AbstractMaxCreationProcessHandler{

    public MaxCcicGdDocRegistnoDayHandler(){
        this.sysCode="OMCC";
        this.sourceTableName="T_CCIC_GD_DOC";
        this.maxTableName="MAX_CC_GD_REGISTNO_DAY";
    }

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        String callRequest = requestSource.getColumnValue("call_request");
        String[] callRequestType = {"CB","TS","BY"};
        boolean isType = Arrays.stream(callRequestType).anyMatch(str->str.equals(callRequest));
        String businessType = requestSource.getColumnValue("business_type");
        String gd_no = requestSource.getColumnValue("gd_no");
        if(isType == true && "02".equals(businessType)&& StringUtils.isNotEmpty(gd_no)){
            return true;
        }
        return false;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String scn = requestSource.getOriMessage().getOriScn();
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);
        Tuple2<String, String> scnInfo =scnGenerateService.createScn_general(scn, seqId, requestSource.getOriMessage().getPriority());
        return scnInfo;
    }
}
