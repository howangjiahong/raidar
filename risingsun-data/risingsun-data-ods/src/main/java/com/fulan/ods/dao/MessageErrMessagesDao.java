package com.fulan.ods.dao;

import com.fulan.hbase.dao.IBaseDao;
import com.fulan.ods.model.OriginalMessage;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/19 11:22
 * @Description:
 * @Version: 1.0
 */
public interface MessageErrMessagesDao {
    public void saveErrMessage(OriginalMessage messageErrMessage);
    public void batchSaveErrMessage(List<OriginalMessage> originalMessageList);
}
