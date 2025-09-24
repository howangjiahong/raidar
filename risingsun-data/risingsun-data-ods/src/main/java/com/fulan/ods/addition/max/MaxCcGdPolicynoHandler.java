package com.fulan.ods.addition.max;

import com.fulan.core.base.util.DateUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

/**
 * @CLASSNAME MaxCcGdPolicynoHandler
 * @DESCRIPTION 保单号下最新的工单数据
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/31 15:46
 * @VSERSION 1.0
 **/
public class MaxCcGdPolicynoHandler  extends AbstractMaxCreationProcessHandler{

    private List<String> call_request_list = Arrays.asList("CB","TS","BY");

    public MaxCcGdPolicynoHandler(){
        this.sysCode="OMCC";
        this.sourceTableName="T_CCIC_GD_DOC";
        this.maxTableName="MAX_CC_GD_POLICYNO";
    }

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        String call_request = requestSource.getColumnValue("call_request");
        String business_type = requestSource.getColumnValue("business_type");
        String gdNo = requestSource.getColumnValue("gd_no");
        String registNo = requestSource.getColumnValue("regist_no");

        /**
         * 工单号为空的数据不处理
         */
        if(StringUtils.isEmpty(gdNo)){
            return false;
        }
        if (call_request_list.contains(call_request)
                &&business_type.equals("02") && StringUtils.isEmpty(registNo)) {
            return true;
        }
        return false;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String gdInsertTime = requestSource.getColumnValue("gd_insert_time");
        Date insertTime= DateUtil.dateUnified(gdInsertTime);
        Long time=insertTime.getTime();
        String scn = requestSource.getOriMessage().getOriScn();
        Tuple2<String, String> scnInfo =scnGenerateService.createScn_general(time.toString(),scn, requestSource.getOriMessage().getPriority());
        return scnInfo;
    }
}
