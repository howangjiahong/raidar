package com.fulan.ods.addition.chain;

import com.fulan.ods.addition.max.*;
import java.util.Map;

/**
 * 执行SourceRecord保存前的相关操作
 * @author Administrator
 *
 */
public class InitSourceRecordSaveBeforeChainHandler extends AbstractChainHandler{

	private MaxCreateTimeOfAppSignInHandler maxCreateTimeOfAppSignInHandler;
	private MaxPrplcaseguidancevrifyHandler maxPrplcaseguidancevrifyHandler;
	private MaxClmbusTEdfTaskHandler maxClmbusTEdfTaskHandler;
	private MaxTimeForObdGpsHandler maxTimeForObdGpsHandler;
	private MaxClmbusMcCaseTaskHandler maxClmbusMcCaseTaskHandler;
	private MaxClmbusTEdfTaskGroupByInBoxHandler maxClmbusTEdfTaskGroupByInBoxHandler;
	private MaxMcSurveyUserSignLogGroupByLicenseNo maxMcSurveyUserSignLogGroupByLicenseNo;
	private MaxCcAppClaimSignHandler maxCcAppClaimSignHandler;
	private MaxCcOnlineClaimSignHandler maxCcOnlineClaimSignHandler;
    private MaxCcicGdDocRegistnoDayHandler maxCcicGdDocRegistnoDayHandler;
    private MaxTEdfTaskByEndTimeHandler maxTEdfTaskByEndTimeHandler;
	private MaxCcGdRegistnoHandler maxCcGdRegistnoHandler;
	private MaxCcGdPolicynoHandler maxCcGdPolicynoHandler;
    public InitSourceRecordSaveBeforeChainHandler(){
		maxCreateTimeOfAppSignInHandler = new MaxCreateTimeOfAppSignInHandler();
		maxPrplcaseguidancevrifyHandler = new MaxPrplcaseguidancevrifyHandler();
		maxClmbusTEdfTaskHandler=new MaxClmbusTEdfTaskHandler();
		maxTimeForObdGpsHandler = new MaxTimeForObdGpsHandler();
		maxClmbusMcCaseTaskHandler=new MaxClmbusMcCaseTaskHandler();
		maxClmbusTEdfTaskGroupByInBoxHandler = new MaxClmbusTEdfTaskGroupByInBoxHandler();
		maxMcSurveyUserSignLogGroupByLicenseNo = new MaxMcSurveyUserSignLogGroupByLicenseNo();
		maxCcAppClaimSignHandler = new MaxCcAppClaimSignHandler();
		maxCcOnlineClaimSignHandler = new MaxCcOnlineClaimSignHandler();
		maxCcicGdDocRegistnoDayHandler = new MaxCcicGdDocRegistnoDayHandler();
		maxTEdfTaskByEndTimeHandler = new MaxTEdfTaskByEndTimeHandler();
		maxCcGdRegistnoHandler = new MaxCcGdRegistnoHandler();
		maxCcGdPolicynoHandler = new MaxCcGdPolicynoHandler();
		initHandlerChain();
	}
	private void initHandlerChain() {
			this.linkWith(maxCreateTimeOfAppSignInHandler)
				.linkWith(maxPrplcaseguidancevrifyHandler)
				.linkWith(maxClmbusTEdfTaskHandler)
				.linkWith(maxTimeForObdGpsHandler)
				.linkWith(maxClmbusMcCaseTaskHandler)
				.linkWith(maxClmbusTEdfTaskGroupByInBoxHandler)
				.linkWith(maxMcSurveyUserSignLogGroupByLicenseNo)
				.linkWith(maxCcAppClaimSignHandler)
			    .linkWith(maxCcOnlineClaimSignHandler)
				.linkWith(maxCcicGdDocRegistnoDayHandler)
			    .linkWith(maxTEdfTaskByEndTimeHandler)
				.linkWith(maxCcGdRegistnoHandler)
				.linkWith(maxCcGdPolicynoHandler);
	}
	/**
	 * 此类主要为了创建链路，handler不执行具体的方法s
	 */
	@Override
	protected void handler(Map<String, Object> context,
						   Map<String, Object> result) {
		return;
	}
}
