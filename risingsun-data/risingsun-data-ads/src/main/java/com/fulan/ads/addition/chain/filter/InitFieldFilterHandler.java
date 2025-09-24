package com.fulan.ads.addition.chain.filter;

import com.fulan.kafka.addition.chain.AbstractChainHandler;
import java.util.Map;

/**
 * @INTERFACE InitFieldFilterHandler
 * @DESCRIPTION 数据过滤链路
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/27 10:31
 * @VSERSION 1.0
 **/
public class InitFieldFilterHandler  extends AbstractChainHandler {
   private ClaimDwdApprovedUnadjustedFilter claimDwdApprovedUnadjustedFilter;
   private TransforOBDTableInfoFilter transforOBDTableInfoFilter;
   private ClaimDwdRpDetailInfoFilter claimDwdRpDetailInfoFilter;
   private ClaimDwdMaxSurveyUserSignFilter claimDwdMaxSurveyUserSignFilter;
   private OmccDayNumCombinerFilter omccDayNumCombinerFilter;
   private OmccGdDtailToAppFilter omccGdDtailToAppFilter;
   private OmccRpNumCombinerFilter omccRpNumCombinerFilter;
   private ClaimDwdUndecidedLess1WFilter ClaimDwdUndecidedLess1WFilter;
   /**
     * 创建链路
     */
    public InitFieldFilterHandler(){
        claimDwdApprovedUnadjustedFilter = new ClaimDwdApprovedUnadjustedFilter();
        transforOBDTableInfoFilter = new TransforOBDTableInfoFilter();
        claimDwdRpDetailInfoFilter = new ClaimDwdRpDetailInfoFilter();
        claimDwdMaxSurveyUserSignFilter = new ClaimDwdMaxSurveyUserSignFilter();
        omccGdDtailToAppFilter = new OmccGdDtailToAppFilter();
        omccDayNumCombinerFilter = new OmccDayNumCombinerFilter();
        omccRpNumCombinerFilter = new OmccRpNumCombinerFilter();
        ClaimDwdUndecidedLess1WFilter = new ClaimDwdUndecidedLess1WFilter();
        initHandlerChain();
    }
    private void initHandlerChain(){
		this.linkWith(claimDwdApprovedUnadjustedFilter)
            .linkWith(transforOBDTableInfoFilter)
            .linkWith(claimDwdRpDetailInfoFilter)
            .linkWith(claimDwdMaxSurveyUserSignFilter)
            .linkWith(ClaimDwdUndecidedLess1WFilter)
        .linkWith(omccGdDtailToAppFilter)
        .linkWith(omccDayNumCombinerFilter)
        .linkWith(omccRpNumCombinerFilter);
    }
    @Override
    protected void handler(String topic,String tableName,String rowKey, Map<String, String> context, Map<String, Object> result) {

    }
}
