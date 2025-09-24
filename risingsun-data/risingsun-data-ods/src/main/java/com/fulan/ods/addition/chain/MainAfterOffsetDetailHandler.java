package com.fulan.ods.addition.chain;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
/**
 * 主流程处理成功后，删除offset detail的数据
 * @author Administrator
 *
 */
public class MainAfterOffsetDetailHandler extends AbstractChainHandler{
	private IOffsetService offsetService;
	private static final long serialVersionUID = -7825294506022290762L;
	public MainAfterOffsetDetailHandler(){
		offsetService = new OffsetServiceHBaseImpl();
	}
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		List<OriginalMessage> messageList=(List<OriginalMessage>) context.get("messageList");
		List<String> deleteDetailList = new ArrayList<>();
		messageList.forEach(originalMessage -> {
            String topic = originalMessage.getTopic();
            String groupid = originalMessage.getGroupId();
            String offset = originalMessage.getOffset();
            String partition = originalMessage.getPartitionId();

            String rowkey = Md5Utils.md5(topic).substring(0, 6)+Constants.ROWKEY_DEMILITER
                    + offset + Constants.ROWKEY_DEMILITER
                    + partition + Constants.ROWKEY_DEMILITER
                    + topic;
            deleteDetailList.add(rowkey);
        });
        offsetService.batchDeleteOffsetDetailInfo(deleteDetailList);
	}

}
